// SPDX-License-Identifier: Apache-2.0
//! Byte goldens and ordering of the join state layout. The bytes are on disk: a failing golden needs a new version,
//! never a new expectation.

use super::*;
use crate::state_layout::StatePlace;

const SLOT: StateSlot = StateSlot(772);

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).expect("a key group")
}

fn row(event_us: i64, epoch: u64, counter: u32) -> RowKey<'static> {
    RowKey {
        group: group(258),
        slot: SLOT,
        bucket_end_us: 1_000,
        join_key: b"k",
        event_us,
        epoch,
        counter,
    }
}

#[test]
fn row_key_bytes() {
    let key = row(-1, 3, 4).encode();
    let mut want = vec![1, 2, 3, 4, 0x80, 0, 0, 0, 0, 0, 0x03, 0xe8, b'k'];
    want.extend([0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    want.extend([0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 4]);
    assert_eq!(key, want);
    assert_eq!(RowKey::decode(&key), Some(row(-1, 3, 4)));
    assert_eq!(key.len(), ROW_PREFIX_LEN + 1 + ROW_SUFFIX_LEN);
    assert_eq!(RowKey::decode(&key[..ROW_PREFIX_LEN + 5]), None);
    want.push(1);
    assert_eq!(marker_key(&key), want);
}

#[test]
fn meta_bytes() {
    assert_eq!(
        JoinMeta::key(group(258), SLOT, JoinSide::Left),
        vec![1, 2, 3, 4, 0]
    );
    assert_eq!(
        JoinMeta::key(group(258), SLOT, JoinSide::Right),
        vec![1, 2, 3, 4, 1]
    );
    let meta = JoinMeta {
        buckets: Buckets::Width(1_000),
        evicted_us: -2,
        matched: MatchedRows::Marked,
        gone: Vec::new(),
    };
    let mut want = vec![1, 0, 0, 0, 0, 0, 0, 0x03, 0xe8];
    want.extend([
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe, 1, 0, 0, 0, 0,
    ]);
    assert_eq!(meta.encode(), want);
    assert_eq!(JoinMeta::decode(&want), Some(meta));
    let window = JoinMeta {
        buckets: Buckets::WindowEnd,
        evicted_us: 7,
        matched: MatchedRows::Dropped,
        gone: Vec::new(),
    };
    assert_eq!(JoinMeta::decode(&window.encode()), Some(window.clone()));
    let unmarked = JoinMeta {
        matched: MatchedRows::Unmarked,
        ..window
    };
    assert_eq!(JoinMeta::decode(&unmarked.encode()), Some(unmarked));
    assert_eq!(JoinMeta::decode(&want[..17]), None);
    let restarted = JoinMeta {
        gone: vec![
            Gone {
                before_epoch: 3,
                up_to_us: 9,
            },
            Gone {
                before_epoch: 258,
                up_to_us: -1,
            },
        ],
        ..JoinMeta::decode(&want).expect("a record")
    };
    let mut long = want.clone();
    long[21] = 2;
    long.extend([0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 9]);
    long.extend([0, 0, 0, 0, 0, 0, 1, 2]);
    long.extend([0xff; 8]);
    assert_eq!(restarted.encode(), long);
    assert_eq!(JoinMeta::decode(&long), Some(restarted));
    assert_eq!(JoinMeta::decode(&long[..long.len() - 1]), None);
    assert_eq!(JoinMeta::decode(&long[..long.len() - 8]), None);
    assert_eq!(JoinMeta::decode(&long[..long.len() - 16]), None);
    long.push(0);
    assert_eq!(JoinMeta::decode(&long), None);
    want[0] = 2;
    assert_eq!(JoinMeta::decode(&want), None);
    assert_eq!(JoinMeta::decode(&[]), None);
    assert_eq!(JoinMeta::decode(&[1, 0]), None);
}

#[test]
fn a_bucket_ends_at_or_after_its_times() {
    let b = Buckets::Width(10);
    for (time, end) in [(-10, -10), (-9, 0), (0, 0), (1, 10), (10, 10), (11, 20)] {
        assert_eq!(b.end_of(time), end, "{time}");
    }
    assert_eq!(b.end_of(i64::MAX), NULL_TIME - 1);
    assert_eq!(b.end_of(i64::MIN), -9_223_372_036_854_775_800);
    assert_eq!(Buckets::WindowEnd.end_of(42), 42);
    assert_eq!(b.ends_of(-3, 11).collect::<Vec<_>>(), [0, 10, 20]);
    assert_eq!(b.ends_of(5, 5).collect::<Vec<_>>(), [10]);
    // The last bucket there is ends before a whole step is done.
    let near = i64::MAX - 12;
    assert_eq!(
        b.ends_of(near, i64::MAX - 1).collect::<Vec<_>>(),
        [i64::MAX - 7, NULL_TIME - 1]
    );
    assert_eq!(Buckets::WindowEnd.ends_of(5, 5).collect::<Vec<_>>(), [5]);
    assert_eq!(Buckets::for_interval(20_000_000), Buckets::Width(5_000_000));
    assert_eq!(Buckets::for_interval(0), Buckets::Width(1_000_000));
}

#[test]
fn a_probe_scan_holds_the_rows_of_its_times_and_their_markers() {
    let (from, to) = probe_scan(group(258), SLOT, 1_000, b"k", 5, 9);
    let inside = |key: &Bytes| *key >= from && *key < to;
    for event in [5, 9] {
        let key = row(event, u64::MAX, u32::MAX).encode();
        assert!(inside(&key) && inside(&marker_key(&key)), "{event}");
    }
    assert!(inside(&row(5, 0, 0).encode()));
    assert!(!inside(&marker_key(&row(4, u64::MAX, u32::MAX).encode())));
    assert!(!inside(&row(10, 0, 0).encode()));
}

#[test]
fn expired_buckets_stop_before_the_boundary_and_null_times() {
    let place = StatePlace {
        slot: SLOT,
        value_schema: krishiv_state::ValueSchemaId::default(),
    };
    let (from, to) = place.expired(group(258), 1_000);
    let key = row(990, 1, 1);
    let inside = |key: RowKey<'_>| {
        let key = marker_key(&key.encode());
        key >= from && key < to
    };
    assert!(inside(key));
    assert!(!inside(RowKey {
        bucket_end_us: 1_001,
        ..key
    }));
    let (_, all) = place.expired(group(258), i64::MAX);
    let null = RowKey {
        bucket_end_us: NULL_TIME,
        event_us: NULL_TIME,
        ..key
    };
    assert!(null.encode() >= all);
}

#[test]
fn a_key_first_record_reads_back_and_is_no_other_record() {
    for matched in [
        MatchedRows::Unmarked,
        MatchedRows::Marked,
        MatchedRows::Dropped,
    ] {
        for expiry_us in [None, Some(0), Some(-5), Some(i64::MAX)] {
            let meta = KeyFirstMeta { expiry_us, matched };
            let value = meta.encode();
            assert_eq!(KeyFirstMeta::decode(&value), Some(meta));
            assert_eq!(JoinMeta::decode(&value), None);
            let mut long = value.to_vec();
            long.push(0);
            assert_eq!(KeyFirstMeta::decode(&long), None);
            assert_eq!(KeyFirstMeta::decode(&value[..value.len() - 1]), None);
        }
    }
    // An offset without its flag, and a flag that is neither.
    assert_eq!(
        KeyFirstMeta::decode(&[2, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0]),
        None
    );
    assert_eq!(
        KeyFirstMeta::decode(&[2, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
        None
    );
}

#[test]
fn restarts_with_wider_intervals_keep_what_was_evicted() {
    let row = |epoch, event_us| RowKey {
        group: group(1),
        slot: SLOT,
        bucket_end_us: 1_000,
        join_key: &[],
        event_us,
        epoch,
        counter: 0,
    };
    let mut meta = JoinMeta {
        buckets: Buckets::Width(1_000),
        evicted_us: i64::MIN,
        matched: MatchedRows::Unmarked,
        gone: Vec::new(),
    };
    assert!(!meta.restart(1, i64::MIN));
    assert!(meta.gone.is_empty());
    assert!(meta.evict(500));
    // The bound of the first run stands for its rows, and the second has its own.
    assert!(meta.restart(5, 300));
    assert!(meta.is_gone(&row(4, 500)) && !meta.is_gone(&row(4, 501)));
    assert!(!meta.is_gone(&row(5, 400)) && !meta.is_gone(&row(4, NULL_TIME)));
    assert!(!meta.evict(300) && meta.evict(350));
    assert!(meta.restart(9, 100));
    assert_eq!((meta.evicted_us, meta.gone.len()), (100, 2));
    assert!(meta.is_gone(&row(4, 500)) && meta.is_gone(&row(8, 350)));
    assert!(!meta.is_gone(&row(8, 400)) && !meta.is_gone(&row(9, 200)));
    // A restart that keeps the interval changes no record, and a bound that caught up needs no note.
    assert!(meta.evict(400));
    assert_eq!(meta.gone.len(), 1);
    assert!(!meta.restart(12, 450));
    assert_eq!((meta.evicted_us, meta.gone.len()), (400, 2));
    assert!(meta.evict(500));
    assert!(meta.gone.is_empty());
}
