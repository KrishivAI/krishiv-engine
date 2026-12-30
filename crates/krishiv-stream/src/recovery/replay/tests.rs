// SPDX-License-Identifier: Apache-2.0
//! The replay chain: the design's two examples, fall-backs, and every refusal.

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochContext, ProfileKind, SourceId, SplitId, WatermarkView};

use super::*;

fn split(name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(0),
        split: SplitId::new(name),
    }
}

fn off(at: u8) -> SourceOffset {
    SourceOffset::new(1, &[at])
}

/// Files of a continuous query: `(epoch, prev_epoch, has a cut)`.
fn files(restored: Option<u64>, epochs: &[(u64, Option<u64>, bool)]) -> ReplayFiles {
    let mut files = ReplayFiles {
        restored: restored.map(EpochId),
        ..ReplayFiles::default()
    };
    for &(epoch, prev, cut) in epochs {
        let epoch = EpochId(epoch);
        let stored = StoredRecord {
            header: RecordHeader::new(0, prev.map(EpochId)),
            record: EpochRecord {
                context: EpochContext {
                    epoch,
                    batch_timestamp_us: 0,
                    watermark: WatermarkView::both(0),
                },
                sources: Vec::new(),
                end_offsets: None,
                start_offsets: BTreeMap::new(),
                static_versions: BTreeMap::new(),
                checkpoint: true,
                conf: BTreeMap::new(),
                profile: ProfileKind::Continuous,
                replay: None,
            },
        };
        let _new = files.records.insert(epoch, Ok(stored));
        files.newest_name = files.newest_name.max(Some(epoch));
        if cut {
            let cut = EpochCut {
                epoch,
                positions: BTreeMap::new(),
                ended: BTreeSet::new(),
            };
            let _new = files.cuts.insert(epoch, Ok(cut));
        }
    }
    files
}

/// Gives the record of `epoch` a start offset.
fn starts(files: &mut ReplayFiles, epoch: u64, name: &str, at: u8) {
    if let Some(Ok(stored)) = files.records.get_mut(&EpochId(epoch)) {
        let _new = stored.record.start_offsets.insert(split(name), off(at));
    }
}

fn plan(files: &ReplayFiles) -> Replay {
    plan_replay(files).unwrap_or_else(|e| panic!("{e}"))
}

fn ids(epochs: &[u64]) -> Vec<EpochId> {
    epochs.iter().copied().map(EpochId).collect()
}

#[test]
fn a_new_query_replays_nothing() {
    let replay = plan(&files(None, &[]));
    assert_eq!(replay.chain, []);
    assert_eq!(replay.first_new, EpochId::FIRST);
    assert_eq!(replay.follows, None);
    assert_eq!(replay.conf, ConfSource::Session);
}

#[test]
fn a_record_without_a_cut_is_skipped_and_its_start_offset_is_taken_over() {
    let mut first = files(Some(7), &[(8, Some(7), true), (9, Some(8), false)]);
    starts(&mut first, 8, "p2", 2);
    starts(&mut first, 9, "p2", 9);
    starts(&mut first, 9, "p3", 3);
    let replay = plan(&first);
    assert_eq!(replay.chain, ids(&[8]));
    assert_eq!(replay.skipped, ids(&[9]));
    assert_eq!(replay.first_new, EpochId(10));
    assert_eq!(replay.follows, Some(EpochId(8)));
    assert_eq!(
        replay.start_offsets,
        BTreeMap::from([(split("p3"), off(3))])
    );
    assert_eq!(replay.conf, ConfSource::Record(EpochId(8)));

    // The run crashed before checkpoint 10, or 10 was damaged later: both follow 10, 8, 7.
    let mut next = files(
        Some(7),
        &[(8, Some(7), true), (9, Some(8), false), (10, Some(8), true)],
    );
    for required in [None, Some(EpochId(10))] {
        next.required = required;
        let replay = plan(&next);
        assert_eq!(replay.chain, ids(&[8, 10]));
        assert_eq!(replay.skipped, ids(&[9]));
        assert_eq!(replay.first_new, EpochId(11));
    }
}

#[test]
fn a_branch_that_left_before_the_checkpoint_is_skipped() {
    let mut two = files(Some(12), &[(13, Some(12), false), (14, Some(11), true)]);
    let replay = plan(&two);
    assert_eq!(replay.chain, []);
    assert_eq!(replay.skipped, ids(&[13, 14]));
    assert_eq!(replay.first_new, EpochId(15));
    assert_eq!(replay.follows, Some(EpochId(12)));
    assert_eq!(replay.conf, ConfSource::Checkpoint(EpochId(12)));

    // A marker on the other branch is a committed epoch this start would lose.
    two.markers = BTreeSet::from([EpochId(14)]);
    assert_eq!(plan_replay(&two), Err(ReplayError::NotOnChain(EpochId(14))));
}

#[test]
fn a_record_that_starts_the_query_is_another_branch_once_a_checkpoint_exists() {
    let replay = plan(&files(Some(3), &[(4, None, true)]));
    assert_eq!(replay.chain, []);
    assert_eq!(replay.follows, Some(EpochId(3)));
}

#[test]
fn the_markers_choose_the_branch() {
    // 9 and 10 both follow 8; 9 was committed.
    let mut two = files(
        Some(7),
        &[(8, Some(7), true), (9, Some(8), true), (10, Some(8), true)],
    );
    assert_eq!(plan(&two).chain, ids(&[8, 10]));
    two.markers = BTreeSet::from([EpochId(7), EpochId(9)]);
    starts(&mut two, 10, "p", 4);
    let replay = plan(&two);
    assert_eq!(replay.chain, ids(&[8, 9]));
    assert_eq!(replay.first_new, EpochId(11));
    assert_eq!(replay.start_offsets, BTreeMap::from([(split("p"), off(4))]));
    // Both committed: neither chain holds the other.
    two.markers = BTreeSet::from([EpochId(9), EpochId(10)]);
    assert_eq!(plan_replay(&two), Err(ReplayError::NotOnChain(EpochId(10))));
}

#[test]
fn after_an_operators_fence_two_branches_need_a_marker() {
    // 9 and 10 both follow 8.
    let mut two = files(
        Some(7),
        &[(8, Some(7), true), (9, Some(8), true), (10, Some(8), true)],
    );
    two.operator_fence = true;
    let refused = Err(ReplayError::TwoBranches {
        chosen: EpochId(10),
        other: EpochId(9),
    });
    assert_eq!(plan_replay(&two), refused);
    // A marker both chains hold decides nothing.
    two.markers = BTreeSet::from([EpochId(8)]);
    assert_eq!(plan_replay(&two), refused);
    two.markers = BTreeSet::from([EpochId(9)]);
    assert_eq!(plan(&two).chain, ids(&[8, 9]));
    // An epoch without its cut has no fixed input and is no candidate.
    let mut open = files(
        Some(7),
        &[(8, Some(7), true), (9, Some(8), true), (10, Some(8), false)],
    );
    open.operator_fence = true;
    assert_eq!(plan(&open).chain, ids(&[8, 9]));
}

#[test]
fn a_fall_back_needs_the_epoch_of_the_newest_checkpoint() {
    let mut fall_back = files(Some(7), &[(8, Some(7), true), (9, Some(8), false)]);
    fall_back.required = Some(EpochId(9));
    assert_eq!(
        plan_replay(&fall_back),
        Err(ReplayError::NotOnChain(EpochId(9)))
    );
    fall_back.required = Some(EpochId(8));
    assert_eq!(plan(&fall_back).chain, ids(&[8]));
}

#[test]
fn without_a_checkpoint_the_chain_ends_at_the_first_record() {
    let mut none = files(None, &[(0, None, false), (1, Some(0), false)]);
    starts(&mut none, 0, "p", 1);
    starts(&mut none, 1, "p", 2);
    let replay = plan(&none);
    assert_eq!(replay.chain, []);
    assert_eq!(replay.first_new, EpochId(2));
    assert_eq!(replay.follows, None);
    assert_eq!(replay.conf, ConfSource::Record(EpochId(1)));
    // The lowest epoch asked first.
    assert_eq!(replay.start_offsets, BTreeMap::from([(split("p"), off(1))]));

    let cut = files(None, &[(0, None, true), (1, Some(0), true)]);
    assert_eq!(plan(&cut).chain, ids(&[0, 1]));
}

#[test]
fn a_record_with_its_end_offsets_needs_no_cut() {
    let mut batched = files(Some(1), &[(2, Some(1), false)]);
    if let Some(Ok(stored)) = batched.records.get_mut(&EpochId(2)) {
        stored.record.end_offsets = Some(BTreeMap::new());
    }
    assert_eq!(plan(&batched).chain, ids(&[2]));
}

#[test]
fn positions_of_the_checkpoint_and_the_chain_win_over_skipped_starts() {
    let mut some = files(Some(7), &[(8, Some(7), true), (9, Some(8), false)]);
    for name in ["checkpoint", "cut", "ended", "new"] {
        starts(&mut some, 9, name, 9);
    }
    some.positioned = BTreeSet::from([split("checkpoint")]);
    if let Some(Ok(cut)) = some.cuts.get_mut(&EpochId(8)) {
        let _new = cut.positions.insert(split("cut"), off(1));
        let _new = cut.ended.insert(split("ended"));
    }
    assert_eq!(
        plan(&some).start_offsets,
        BTreeMap::from([(split("new"), off(9))])
    );
}

#[test]
fn a_hole_or_a_damaged_file_above_the_checkpoint_refuses_the_start() {
    let hole = files(Some(7), &[(9, Some(8), true)]);
    assert_eq!(
        plan_replay(&hole),
        Err(ReplayError::MissingRecord {
            path: record_path(EpochId(8)),
            needed_by: EpochId(9),
        })
    );
    let no_cut = files(Some(7), &[(8, Some(7), false), (9, Some(8), true)]);
    assert_eq!(
        plan_replay(&no_cut),
        Err(ReplayError::MissingCut {
            path: cut_path(EpochId(8)),
            needed_by: EpochId(9),
        })
    );
    let bad = || CheckpointFileError::Checksum("file");
    let unreadable = |path: String| {
        Err(ReplayError::Unreadable {
            path,
            source: bad(),
        })
    };
    let mut record = files(Some(7), &[(8, Some(7), true), (9, Some(8), false)]);
    let _old = record.records.insert(EpochId(9), Err(bad()));
    assert_eq!(plan_replay(&record), unreadable(record_path(EpochId(9))));
    let mut cut = files(Some(7), &[(8, Some(7), true)]);
    let _old = cut.cuts.insert(EpochId(8), Err(bad()));
    assert_eq!(plan_replay(&cut), unreadable(cut_path(EpochId(8))));

    // At or below the checkpoint nothing is looked at.
    let mut below = files(Some(7), &[]);
    let _old = below.records.insert(EpochId(7), Err(bad()));
    let _old = below.cuts.insert(EpochId(6), Err(bad()));
    assert_eq!(plan(&below).chain, []);
}

#[test]
fn a_name_that_was_never_read_still_moves_the_first_new_epoch() {
    let mut named = files(Some(7), &[]);
    named.newest_name = Some(EpochId(20));
    assert_eq!(plan(&named).first_new, EpochId(21));
    named.newest_name = Some(EpochId(u64::MAX));
    assert_eq!(plan_replay(&named), Err(ReplayError::Exhausted));
}

/// Sets the eviction watermark and the checkpoint flag of the record of `epoch`.
fn mark(files: &mut ReplayFiles, epoch: u64, watermark_us: i64, checkpoint: bool) {
    if let Some(Ok(stored)) = files.records.get_mut(&EpochId(epoch)) {
        stored.record.context.watermark = WatermarkView::both(watermark_us);
        stored.record.checkpoint = checkpoint;
    }
}

#[test]
fn the_watermark_comes_from_the_chain_and_never_from_a_skipped_record() {
    let mut found = files(Some(5), &[(6, Some(5), true), (7, Some(6), false)]);
    mark(&mut found, 6, 3_000, true);
    mark(&mut found, 7, 9_000_000, true);
    let replay = plan(&found);
    assert_eq!(replay.chain, ids(&[6]));
    assert_eq!(replay.watermark_seed(&found, Some(2)), 3_000);
    assert_eq!(replay.watermark_seed(&found, Some(4)), 4_000);
    assert_eq!(replay.watermark_seed(&found, None), 3_000);

    let empty = plan(&files(Some(5), &[]));
    let none = files(Some(5), &[]);
    assert_eq!(empty.watermark_seed(&none, Some(4)), 4_000);
    assert_eq!(empty.watermark_seed(&none, Some(i64::MIN)), i64::MIN);
    assert_eq!(empty.watermark_seed(&none, None), i64::MIN);
}

#[test]
fn the_next_checkpoint_after_a_fall_back_is_above_every_earlier_one() {
    let mut found = files(
        Some(2),
        &[
            (3, Some(2), true),
            (4, Some(3), true),
            (5, Some(4), true),
            (6, Some(5), true),
        ],
    );
    mark(&mut found, 5, 0, false);
    let replay = plan(&found);
    assert_eq!(replay.next_checkpoint(&found, EpochId(3)), EpochId(4));
    assert_eq!(replay.next_checkpoint(&found, EpochId(4)), EpochId(6));
    assert_eq!(replay.next_checkpoint(&found, EpochId(6)), replay.first_new);
}

#[test]
fn a_refusal_keeps_the_class_of_a_newer_file() {
    let class = |source| {
        KrishivError::from(ReplayError::Unreadable {
            path: "epochs/7.json".to_owned(),
            source,
        })
        .error_class()
    };
    let newer = CheckpointFileError::Version {
        kind: "epoch",
        found: 9,
        min: 1,
        max: 1,
    };
    assert_eq!(
        class(newer),
        ErrorClass::InvalidLogVersionMaxSupportedVersion
    );
    assert_eq!(
        class(CheckpointFileError::Checksum("epoch")),
        ErrorClass::CannotLoadStateStoreUncategorized
    );
}
