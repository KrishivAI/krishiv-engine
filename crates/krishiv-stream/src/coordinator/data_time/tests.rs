// SPDX-License-Identifier: Apache-2.0
//! The data time over heads, epochs and commits (`design/P4-FEB-2-data-time.md` §6).

use super::*;

const A: SourceId = SourceId(0);
const B: SourceId = SourceId(1);

fn split(source: SourceId, name: &str) -> SourceSplit {
    SourceSplit {
        source,
        split: krishiv_types::stream::SplitId::new(name),
    }
}

fn at(n: u64) -> SourceOffset {
    SourceOffset::new(1, &n.to_be_bytes())
}

fn offsets(entries: &[(SourceId, &str, u64)]) -> Offsets {
    entries
        .iter()
        .map(|(source, name, n)| (split(*source, name), at(*n)))
        .collect()
}

/// Big-endian numbers compare as their bytes do.
fn ordered(_: &SourceSplit, at: &SourceOffset, to: &SourceOffset) -> bool {
    at.bytes >= to.bytes
}

fn time(sources: &[SourceId]) -> DataTime {
    DataTime::new(sources.iter().copied(), None)
}

fn none() -> BTreeSet<SourceSplit> {
    BTreeSet::new()
}

#[test]
fn a_stream_behind_its_source_keeps_the_older_head() {
    let mut t = time(&[A]);
    // The source shows 30 rows at t=100; the epochs read 10 each.
    assert!(!t.observe(A, offsets(&[(A, "s", 30)]), 100, &ordered));
    for (epoch, end) in [(0, 10), (1, 20)] {
        // Later heads are further away.
        t.observe(
            A,
            offsets(&[(A, "s", 30 + end)]),
            100 + end.cast_signed(),
            &ordered,
        );
        t.note(EpochId(epoch), offsets(&[(A, "s", end)]), none());
        assert!(!t.commit(EpochId(epoch), &ordered));
        assert_eq!(t.current(), None, "epoch {epoch}");
    }
    t.note(EpochId(2), offsets(&[(A, "s", 30)]), none());
    assert_eq!(t.once_committed(EpochId(2), &ordered), Some(100));
    assert_eq!(t.current(), None, "aligned is not committed");
    assert!(t.commit(EpochId(2), &ordered));
    assert_eq!(t.current(), Some(100));
    // 45 passes the head of 40 but not the one of 50.
    t.note(EpochId(3), offsets(&[(A, "s", 45)]), none());
    assert!(t.commit(EpochId(3), &ordered));
    assert_eq!(t.current(), Some(110));
}

#[test]
fn an_idle_stream_moves_each_time_it_asks() {
    let mut t = time(&[A]);
    let head = offsets(&[(A, "s", 5)]);
    t.observe(A, head.clone(), 10, &ordered);
    t.note(EpochId(0), head.clone(), none());
    t.commit(EpochId(0), &ordered);
    for at_us in [20, 30] {
        assert!(t.observe(A, head.clone(), at_us, &ordered));
        assert_eq!(t.current(), Some(at_us));
    }
    // A clock that goes back does not take the data time with it.
    assert!(!t.observe(A, head, 25, &ordered));
    assert_eq!(t.current(), Some(30));
}

#[test]
fn a_source_asked_again_before_the_commit_counts_from_the_later_time() {
    let mut t = time(&[A]);
    let head = offsets(&[(A, "s", 5)]);
    t.observe(A, head.clone(), 10, &ordered);
    t.note(EpochId(0), head.clone(), none());
    assert!(!t.observe(A, head, 20, &ordered), "not committed yet");
    t.commit(EpochId(0), &ordered);
    assert_eq!(t.current(), Some(20));
}

#[test]
fn the_oldest_source_decides() {
    let mut t = time(&[A, B]);
    t.observe(A, offsets(&[(A, "s", 1)]), 10, &ordered);
    t.observe(B, offsets(&[(B, "s", 9)]), 12, &ordered);
    t.note(EpochId(0), offsets(&[(A, "s", 1), (B, "s", 4)]), none());
    assert!(!t.commit(EpochId(0), &ordered));
    assert_eq!(t.current(), None, "B has not reached a head");
    t.observe(A, offsets(&[(A, "s", 1)]), 40, &ordered);
    t.note(EpochId(1), offsets(&[(A, "s", 1), (B, "s", 9)]), none());
    t.commit(EpochId(1), &ordered);
    assert_eq!(t.current(), Some(12));
}

#[test]
fn every_split_of_a_head_must_be_reached_and_an_ended_one_is() {
    let mut t = time(&[A]);
    t.observe(A, offsets(&[(A, "x", 5), (A, "y", 5)]), 10, &ordered);
    t.note(EpochId(0), offsets(&[(A, "x", 5), (A, "y", 4)]), none());
    assert!(!t.commit(EpochId(0), &ordered));
    // A later head still lists y; y then ends at 4 and leaves the offsets.
    t.observe(A, offsets(&[(A, "x", 9), (A, "y", 5)]), 20, &ordered);
    t.note(EpochId(1), offsets(&[(A, "x", 6)]), [split(A, "y")].into());
    assert!(t.commit(EpochId(1), &ordered));
    assert_eq!(t.current(), Some(10));
    t.note(EpochId(2), offsets(&[(A, "x", 9)]), none());
    assert!(t.commit(EpochId(2), &ordered));
    assert_eq!(t.current(), Some(20));
}

#[test]
fn a_group_of_epochs_commits_at_once() {
    let mut t = time(&[A]);
    for n in 1..=3 {
        t.observe(A, offsets(&[(A, "s", n)]), n.cast_signed() * 10, &ordered);
        t.note(EpochId(n), offsets(&[(A, "s", n)]), none());
    }
    // A manifest of epoch 2 holds what is committed when a restart commits epoch 2.
    assert_eq!(t.once_committed(EpochId(2), &ordered), Some(20));
    assert!(t.commit(EpochId(2), &ordered));
    assert_eq!(t.current(), Some(20), "epoch 3 is still open");
    assert!(t.commit(EpochId(3), &ordered));
    assert_eq!(t.current(), Some(30));
}

#[test]
fn a_restored_time_stays_until_a_newer_head_is_reached() {
    let mut t = DataTime::new([A], Some(50));
    assert_eq!(t.current(), Some(50));
    t.observe(A, offsets(&[(A, "s", 7)]), 60, &ordered);
    assert_eq!(t.once_committed(EpochId(0), &ordered), Some(50));
    t.note(EpochId(0), offsets(&[(A, "s", 7)]), none());
    assert_eq!(t.once_committed(EpochId(0), &ordered), Some(60));
    assert!(t.commit(EpochId(0), &ordered));
    assert_eq!(t.current(), Some(60));
}

#[test]
fn the_heads_of_a_stream_far_behind_stay_bounded_and_safe() {
    let mut t = time(&[A]);
    for n in 1..=1_000u64 {
        t.observe(A, offsets(&[(A, "s", n)]), n.cast_signed(), &ordered);
    }
    assert_eq!(t.sources[&A].pending.len(), MAX_HEADS);
    // Whatever was dropped, the time is never newer than what was committed.
    for end in [1, 137, 500, 999, 1_000u64] {
        t.note(EpochId(end), offsets(&[(A, "s", end)]), none());
        t.commit(EpochId(end), &ordered);
        let now = t.current().unwrap();
        assert!(now <= end.cast_signed(), "{now} after {end}");
    }
    assert_eq!(t.current(), Some(1_000), "the newest head stays");
}

#[test]
fn a_query_without_sources_has_no_data_time() {
    let mut t = time(&[]);
    assert!(!t.observe(A, offsets(&[]), 10, &ordered));
    assert!(!t.commit(EpochId(0), &ordered));
    assert_eq!(t.current(), None);
}
