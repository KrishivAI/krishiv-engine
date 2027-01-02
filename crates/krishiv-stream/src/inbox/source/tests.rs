// SPDX-License-Identifier: Apache-2.0
//! Tests of the inbox source: cuts, limits, gaps, cleaning and lanes without a receiver.

use object_store::ObjectStoreExt;

use super::super::testkit::{Offsets, Rig, assert_data_loss, cut, read, rows, schema};
use super::*;

fn offsets(at: &[(u32, u64)]) -> Offsets {
    at.iter().map(|(l, o)| (split_of(*l), encode(*o))).collect()
}

/// Writes one segment per entry.
async fn write(source: &InboxSource, lane: u32, segments: &[&[i64]]) {
    let mut writer = source.writer(lane, None).await.unwrap();
    for ids in segments {
        let batches = if ids.is_empty() { vec![] } else { rows(ids) };
        writer.append(&batches).await.unwrap();
    }
}

/// A source over lanes with these segments behind the empty first one. The lanes stay alive.
async fn open(rig: &mut Rig, lanes: &[&[&[i64]]]) -> (InboxSource, Vec<InboxLane>) {
    let (source, alive) = rig.open(&Offsets::new()).await.unwrap();
    for (lane, segments) in (0..).zip(lanes) {
        write(&source, lane, segments).await;
    }
    (source, alive)
}

async fn cut_at(source: &InboxSource, from: &[(u32, u64)], limit: &ReadLimit) -> Offsets {
    cut(source, &offsets(from), limit).await.unwrap().1
}

#[tokio::test]
async fn an_epoch_reads_the_same_rows_again() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[&[1, 2], &[3]]]).await;
    let (start, end) = cut(&source, &Offsets::new(), &ReadLimit::All)
        .await
        .unwrap();
    assert_eq!((&start, &end), (&offsets(&[(0, 0)]), &offsets(&[(0, 3)])));
    assert_eq!(read(&source, &start, &end).await.unwrap(), [1, 2, 3]);
    write(&source, 0, &[&[4]]).await;
    // A restart plans the same record from its offsets.
    let (again, _alive) = rig.open(&start).await.unwrap();
    assert_eq!(read(&again, &start, &end).await.unwrap(), [1, 2, 3]);
    assert_eq!(
        cut_at(&again, &[(0, 3)], &ReadLimit::All).await,
        offsets(&[(0, 4)])
    );
}

#[tokio::test]
async fn empty_segments_at_the_end_cause_one_epoch_after_rows() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[]]).await;
    assert_eq!(
        cut_at(&source, &[], &ReadLimit::All).await,
        offsets(&[(0, 0)])
    );
    write(&source, 0, &[&[], &[1], &[], &[]]).await;
    assert_eq!(
        cut_at(&source, &[], &ReadLimit::All).await,
        offsets(&[(0, 3)])
    );
    // The rows in segment 2 still exist, so one more epoch lets them go.
    for from in [3, 4] {
        assert_eq!(
            cut_at(&source, &[(0, from)], &ReadLimit::All).await,
            offsets(&[(0, 4)])
        );
    }
}

/// With `previous` the hook gets the offsets one manifest behind, with `fail` the newest ones.
#[tokio::test]
async fn an_idle_query_gives_up_the_last_rows() {
    for behind in [0, 1] {
        let mut rig = Rig::new();
        let (source, _alive) = open(&mut rig, &[&[&[1]]]).await;
        let mut manifests = vec![offsets(&[(0, 0)])];
        let mut epochs = 0;
        for round in 0..6 {
            if round == 2 {
                // The lane is idle and rolls.
                let mut writer = source.writer(0, None).await.unwrap();
                assert!(writer.roll().await.unwrap());
                let committed = source.state.committed(0);
                writer.delete_below(committed).await.unwrap();
            }
            let start = manifests.last().unwrap().clone();
            let (_, end) = cut(&source, &start, &ReadLimit::All).await.unwrap();
            if end != start {
                epochs += 1;
                manifests.push(end);
                let held = &manifests[manifests.len() - 1 - behind];
                source.committed(held).await.unwrap();
            }
        }
        assert_eq!(rig.files(0).await, [2], "{behind}");
        assert_eq!(epochs, 1 + behind, "{behind}");
    }
}

#[tokio::test]
async fn a_restart_keeps_what_an_older_manifest_needs() {
    let mut rig = Rig::new();
    let (source, alive) = open(&mut rig, &[&[&[1]]]).await;
    drop((source, alive));
    let newest = offsets(&[(0, 2)]);
    let (source, _alive) = rig.open(&newest).await.unwrap();
    // What was read does not hold the receivers back, and no commit allows to delete it.
    assert_eq!(source.state.backlog(), 0);
    assert_eq!(source.state.committed(0), 0);
    let older = offsets(&[(0, 0)]);
    assert_eq!(read(&source, &older, &newest).await.unwrap(), [1]);
}

#[tokio::test]
async fn limits_hold_and_starve_no_lane() {
    let mut rig = Rig::new();
    rig.receivers = 2;
    let lanes: [&[&[i64]]; 2] = [&[&[1, 2], &[3], &[4]], &[&[5]]];
    let (source, _alive) = open(&mut rig, &lanes).await;
    let from = [(0, 1), (1, 1)];
    let all = ReadLimit::All;
    assert_eq!(
        cut_at(&source, &from, &all).await,
        offsets(&[(0, 4), (1, 2)])
    );
    let first = offsets(&[(0, 2), (1, 2)]);
    for limit in [
        ReadLimit::MaxRows(1),
        ReadLimit::MaxFiles(2),
        ReadLimit::MaxBytes(1),
    ] {
        assert_eq!(cut_at(&source, &from, &limit).await, first, "{limit:?}");
    }
    let second = offsets(&[(0, 3), (1, 2)]);
    let both = ReadLimit::Composite(vec![ReadLimit::MaxRows(4), ReadLimit::MaxFiles(9)]);
    for limit in [ReadLimit::MaxRows(4), ReadLimit::MaxFiles(3), both] {
        assert_eq!(cut_at(&source, &from, &limit).await, second, "{limit:?}");
    }
    // `All` wins over every other limit beside it.
    let over = ReadLimit::Composite(vec![ReadLimit::MaxRows(1), ReadLimit::All]);
    assert_eq!(
        cut_at(&source, &from, &over).await,
        offsets(&[(0, 4), (1, 2)])
    );
}

#[tokio::test]
async fn a_missing_segment_is_data_loss() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[&[1], &[2], &[3]]]).await;
    rig.store.inner.delete(&Rig::path(0, 2)).await.unwrap();
    for from in [0, 1, 2] {
        let e = cut(&source, &offsets(&[(0, from)]), &ReadLimit::All).await;
        assert_data_loss(&e.unwrap_err(), "is missing");
    }
    // Planned earlier, and gone when it is read.
    let e = read(&source, &offsets(&[(0, 1)]), &offsets(&[(0, 4)])).await;
    assert_data_loss(&e.unwrap_err(), "is missing");
    // The whole end of the lane is gone.
    let e = cut(&source, &offsets(&[(0, 9)]), &ReadLimit::All).await;
    assert_data_loss(&e.unwrap_err(), "is missing");
}

#[tokio::test]
async fn a_manifest_lane_that_is_gone_is_data_loss() {
    let mut rig = Rig::new();
    let opened = rig.open(&offsets(&[(0, 0), (3, 2)])).await;
    let Err(e) = opened else {
        panic!("the lane of the manifest is gone");
    };
    assert_data_loss(&e, "is missing");
}

#[tokio::test]
async fn empty_segments_do_not_fill_the_backlog() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[&[]]]).await;
    assert_eq!(source.state.backlog(), 0);
}

#[tokio::test]
async fn a_damaged_segment_is_data_loss() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[&[1]]]).await;
    let path = Rig::path(0, 1);
    let got = rig.store.inner.get(&path).await.unwrap();
    let mut bytes = got.bytes().await.unwrap().to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    rig.store.inner.put(&path, bytes.into()).await.unwrap();
    let e = read(&source, &offsets(&[(0, 0)]), &offsets(&[(0, 2)])).await;
    assert_data_loss(&e.unwrap_err(), "is damaged");
}

#[tokio::test]
async fn a_commit_deletes_what_was_read_except_the_last_segment() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[&[&[1], &[2], &[3]]]).await;
    assert!(source.committed_is_destructive() && source.replayable());
    assert!(source.refuses_bounded_triggers());
    // The source lists the segments.
    cut_at(&source, &[], &ReadLimit::All).await;
    let full = source.state.backlog();
    source.committed(&offsets(&[(0, 2)])).await.unwrap();
    assert_eq!(rig.files(0).await, [2, 3]);
    assert!(source.state.backlog() < full);
    source.committed(&offsets(&[(0, 4)])).await.unwrap();
    assert_eq!(rig.files(0).await, [3]);
    assert_eq!(source.state.backlog(), 0);
    // Again, as after a restart before the next manifest.
    source.committed(&offsets(&[(0, 4)])).await.unwrap();
    assert_eq!(rig.files(0).await, [3]);
}

#[tokio::test]
async fn a_lane_without_a_receiver_is_read_to_its_end() {
    let mut rig = Rig::new();
    rig.receivers = 2;
    let (source, alive) = open(&mut rig, &[&[&[1]], &[&[2], &[3]]]).await;
    drop((source, alive));
    rig.receivers = 1;
    let (source, alive) = rig.open(&offsets(&[(0, 2), (1, 2)])).await.unwrap();
    assert_eq!(alive.len(), 1);
    let from = offsets(&[(0, 2), (1, 2)]);
    let (start, end) = cut(&source, &from, &ReadLimit::All).await.unwrap();
    assert_eq!(end, offsets(&[(0, 2), (1, 3)]));
    assert_eq!(read(&source, &start, &end).await.unwrap(), [3]);
    // Its rows go at once: the start wrote an empty segment that keeps the lane.
    source.committed(&end).await.unwrap();
    assert_eq!(rig.files(1).await, [3]);
    source.committed(&end).await.unwrap();
    assert_eq!(rig.files(1).await, [3]);
    assert_eq!(cut(&source, &end, &ReadLimit::All).await.unwrap().1, end);
}

#[tokio::test]
async fn wrong_input_is_an_error() {
    /// The call failed for the reason `wanted`.
    #[track_caller]
    fn refused<T>(result: Result<T>, wanted: &str) {
        let text = result.err().expect("a refusal").to_string();
        assert!(text.contains(wanted), "`{wanted}` is not in: {text}");
    }
    let mut rig = Rig::new();
    rig.receivers = 0;
    refused(
        rig.open(&Offsets::new()).await,
        "an inbox source needs at least one receiver",
    );
    rig.receivers = 1;
    let (source, _alive) = open(&mut rig, &[&[]]).await;
    assert_eq!(source.schema(), schema());
    let (split, zero) = (split_of(0), encode(0));
    let unknown = source.initial_offset(SplitId::new("x"), true).await;
    refused(unknown, "`x` is not an inbox lane");
    let unbounded = source.read_units(split.clone(), zero.clone(), None).await;
    refused(unbounded, "an inbox source has no unbounded read");
    let newer = SourceOffset::new(OFFSET_VERSION + 1, &0_u64.to_le_bytes());
    let newer = source.read_units(split.clone(), newer, Some(zero)).await;
    refused(newer, "not an inbox offset");
    refused(
        source.combine_positions(split, &[]),
        "an inbox source does not run in the continuous profile",
    );
}

/// Every unit is a written segment, so there is none for a run without an end.
#[tokio::test]
async fn a_continuous_query_is_refused() {
    let mut rig = Rig::new();
    let (source, _alive) = open(&mut rig, &[]).await;
    let refused = source.check_continuous().unwrap_err();
    assert_eq!(refused.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
}
