// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use krishiv_types::stream::EpochId;

use super::*;
use crate::key::encode_key;
use crate::native::types::{KeyEnd, LAST_PART};
use crate::snapshot::KeyGroup;

fn stamp(epoch: u64) -> Stamp {
    Stamp {
        epoch: EpochId(epoch),
        part: LAST_PART,
    }
}

fn file(epoch: u64, groups: Range<u32>, min: u8, max: u8) -> Arc<FileEntry> {
    let slot = StateSlot(1);
    let key = |g, k| encode_key(KeyGroup::new(g).unwrap(), slot, &[k]);
    let mut high = [0xff; 8];
    high[0] = max;
    Arc::new(FileEntry {
        name: Arc::from(format!("{epoch}")),
        size: 1,
        footer_crc: 0,
        at: stamp(epoch),
        level: 0,
        first: key(groups.start, min),
        last: KeyEnd {
            bytes: key(groups.end - 1, max),
            open: false,
        },
        rows: 2,
        cuts: 0,
        slots: Arc::from([SlotBounds {
            from: slot,
            to: slot,
            min: [min, 0, 0, 0, 0, 0, 0, 0],
            max: high,
        }]),
        version: 0,
        features: 0,
        largest_block: 1,
        valid: Valid::All,
        cuts_applied: None,
        cut_bytes: 0,
    })
}

fn cut(epoch: u64, groups: Range<u32>, to: Option<&[u8]>) -> Cut {
    Cut {
        slot: StateSlot(1),
        groups,
        from: Bytes::new(),
        to: to.map(Bytes::copy_from_slice),
        at: CutStamp::Fixed(stamp(epoch)),
    }
}

#[test]
fn a_file_leaves_only_when_newer_cuts_cover_every_group_and_key() {
    let f = file(3, 2..6, b'a', b'c');
    let covers = [cut(4, 0..4, Some(b"d")), cut(5, 4..9, Some(b"d"))];
    assert!(hidden(&f, &covers));
    assert!(!hidden(&f, &covers[..1]), "groups 4 and 5 are not cut");
    assert!(!hidden(&f, &[cut(4, 0..9, Some(b"c"))]), "key c stays");
    assert!(!hidden(&f, &[cut(3, 0..9, None)]), "a cut of its own age");
    assert!(!hidden(&f, &[]));

    let mut part = FileEntry::clone(&f);
    part.valid = Valid::Slots(Arc::from([(StateSlot(1), std::iter::once(2..4).collect())]));
    assert!(hidden(&part, &covers[..1]), "the other groups do not count");
    part.valid = Valid::Slots(Arc::from([(StateSlot(2), std::iter::once(0..9).collect())]));
    assert!(hidden(&part, &[]), "no row counts");
    part.cuts = 1;
    assert!(!hidden(&part, &covers), "its own cuts are still needed");
}

#[test]
fn a_cut_stays_while_an_older_file_may_have_rows_under_it() {
    let files = [file(3, 2..6, b'c', b'f')];
    let kept = |c: Cut| !needed(vec![c], &files).is_empty();
    assert!(kept(cut(4, 5..9, Some(b"d"))));
    assert!(!kept(cut(4, 6..9, Some(b"d"))), "other key groups");
    assert!(!kept(cut(4, 0..9, Some(b"c"))), "below the first key");
    assert!(!kept(cut(3, 0..9, None)), "no older file");
    assert!(needed(vec![cut(4, 0..9, None)], &[]).is_empty());
}

#[test]
fn a_file_needs_no_cut_that_its_merge_has_applied() {
    let merged = |applied: Option<u64>| {
        Arc::new(FileEntry {
            cuts_applied: applied.map(EpochId),
            ..FileEntry::clone(&file(3, 2..6, b'c', b'f'))
        })
    };
    let kept = |files: &[Arc<FileEntry>]| !needed(vec![cut(5, 0..9, None)], files).is_empty();
    assert!(kept(&[merged(Some(4))]), "a cut newer than the merge");
    assert!(!kept(&[merged(Some(5))]));
    assert!(!kept(&[merged(Some(6))]));
    assert!(
        kept(&[merged(Some(5)), merged(None)]),
        "the other file needs it"
    );
    assert!(
        !kept(&[merged(Some(5)), file(5, 2..6, b'c', b'f')]),
        "not older"
    );

    // Epoch 0 is an epoch: a spill of it has had none of its cuts applied, a merge of it all.
    let first = |applied: Option<u64>| {
        let file = FileEntry {
            at: Stamp {
                epoch: EpochId(0),
                part: 0,
            },
            cuts_applied: applied.map(EpochId),
            ..FileEntry::clone(&file(0, 2..6, b'c', b'f'))
        };
        !needed(vec![cut(0, 0..9, None)], &[Arc::new(file)]).is_empty()
    };
    assert!(first(None));
    assert!(!first(Some(0)));
}

#[test]
fn a_newer_cut_from_the_start_replaces_the_older_ones_it_covers() {
    let files = [file(1, 0..9, b'a', b'z')];
    let newest = cut(5, 0..9, Some(b"m"));
    let wider = cut(3, 0..9, Some(b"p"));
    let left = needed(
        vec![
            cut(4, 0..9, Some(b"k")),
            cut(4, 0..3, Some(b"m")),
            newest.clone(),
            wider.clone(),
        ],
        &files,
    );
    assert_eq!(left.len(), 2);
    assert!(left.contains(&newest) && left.contains(&wider));
}

#[test]
fn a_newer_cut_replaces_an_older_one_that_starts_later() {
    let files = [file(1, 0..9, b'a', b'z')];
    let from = |epoch, from: &'static [u8], to| Cut {
        from: Bytes::from_static(from),
        ..cut(epoch, 0..9, to)
    };
    let newest = from(5, b"c", Some(b"m"));
    let earlier = from(4, b"b", Some(b"m"));
    let longer = from(4, b"d", Some(b"n"));
    let left = needed(
        vec![
            from(4, b"d", Some(b"m")),
            earlier.clone(),
            longer.clone(),
            newest.clone(),
        ],
        &files,
    );
    assert_eq!(left.len(), 3);
    assert!([newest, earlier, longer].iter().all(|c| left.contains(c)));
}

#[test]
fn long_and_too_many_cuts_go_into_a_block_the_oldest_first() {
    let mut cuts: Vec<Cut> = (0..MAX_CUTS + 10)
        .map(|i| {
            let user = u32::try_from(i).unwrap().to_be_bytes();
            cut(10 + i as u64, 0..9, Some(&user))
        })
        .collect();
    cuts.push(cut(1_000_000, 0..9, Some(&[b'x'; MAX_BOUND_BYTES + 1])));
    let (manifest, block) = split_for_manifest(cuts);
    assert_eq!((manifest.len(), block.len()), (MAX_CUTS, 11));
    let oldest = manifest.iter().map(age).min().unwrap();
    assert_eq!(oldest, stamp(20));
    assert!(
        block
            .iter()
            .all(|c| age(c) < oldest || age(c) == stamp(1_000_000))
    );
}
