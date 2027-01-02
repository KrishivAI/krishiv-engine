// SPDX-License-Identifier: Apache-2.0

use krishiv_types::stream::EpochId;
use proptest::prelude::*;

use super::*;
use crate::key::{StateSlot, encode_key, slot_start};
use crate::native::types::LAST_PART;
use crate::snapshot::KeyGroup;

const AT: Stamp = Stamp {
    epoch: EpochId(7),
    part: LAST_PART,
};

fn key(group: u32, slot: u16, user: &[u8]) -> Bytes {
    encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), user)
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

#[test]
fn a_range_delete_drops_older_rows_and_spares_newer_ones() {
    let mut buffer = OpenBuffer::default();
    buffer.write(key(1, 1, b"a"), Some(b("old")));
    buffer.write(key(1, 1, b"c"), Some(b("other")));
    buffer.delete_range(&key(1, 1, b"a"), &key(1, 1, b"b"));
    buffer.write(key(1, 1, b"aa"), Some(b("new")));
    let run = buffer.take();
    assert_eq!(run.find(&key(1, 1, b"a")), Found::Deleted);
    assert_eq!(run.find(&key(1, 1, b"aa")), Found::Value(b("new")));
    assert_eq!(run.find(&key(1, 1, b"b")), Found::Nothing);
    assert_eq!(run.find(&key(1, 1, b"c")), Found::Value(b("other")));
    assert!(buffer.is_empty() && buffer.bytes() == 0);
}

#[test]
fn one_window_closed_in_every_key_group_is_one_cut() {
    let mut buffer = OpenBuffer::default();
    for group in (0..4_096).rev() {
        let group = KeyGroup::new(group).unwrap();
        let slot = StateSlot(3);
        buffer.delete_range(&slot_start(group, slot), &encode_key(group, slot, b"w2"));
    }
    let cut = Cut {
        slot: StateSlot(3),
        groups: 0..4_096,
        from: Bytes::new(),
        to: Some(b("w2")),
        at: CutStamp::Fixed(AT),
    };
    assert_eq!(buffer.take().cuts(AT), [cut]);
}

#[test]
fn the_last_slot_and_a_whole_slot_have_no_upper_bound() {
    let group = KeyGroup::new(4_095).unwrap();
    for slot in [StateSlot(3), StateSlot(u16::MAX)] {
        let mut buffer = OpenBuffer::default();
        buffer.delete_range(&slot_start(group, slot), &slot_end(group, slot));
        // Ranges of two slots touch, but stay apart.
        if slot.0 == 3 {
            buffer.delete_range(
                &slot_start(group, StateSlot(4)),
                &encode_key(group, StateSlot(4), b"x"),
            );
        }
        let cuts = buffer.take().cuts(AT);
        assert_eq!((cuts[0].slot, &cuts[0].to), (slot, &None));
        assert_eq!(cuts.len(), usize::from(slot.0 == 3) + 1);
    }
}

#[test]
fn a_whole_slot_takes_in_its_older_ranges_beside_the_next_slot() {
    let group = KeyGroup::new(1).unwrap();
    let mut buffer = OpenBuffer::default();
    buffer.delete_range(&slot_start(group, StateSlot(4)), &key(1, 4, b"x"));
    buffer.delete_range(&key(1, 3, b"a"), &key(1, 3, b"b"));
    buffer.delete_range(
        &slot_start(group, StateSlot(3)),
        &slot_end(group, StateSlot(3)),
    );
    assert_eq!(buffer.take().ranges.len(), 2);
}

#[test]
fn an_empty_or_reversed_range_deletes_nothing() {
    let mut buffer = OpenBuffer::default();
    buffer.write(key(1, 1, b"a"), Some(b("v")));
    buffer.write(key(1, 2, b"a"), Some(b("v")));
    let slot = |n| slot_start(KeyGroup::new(1).unwrap(), StateSlot(n));
    buffer.delete_range(&slot(2), &slot(1));
    buffer.delete_range(&key(1, 1, b"b"), &key(1, 1, b"a"));
    buffer.delete_range(&key(1, 1, b"a"), &key(1, 1, b"a"));
    let run = buffer.take();
    assert_eq!((run.rows.len(), run.cuts(AT).len()), (2, 0));
}

#[test]
fn the_end_of_a_range_is_never_longer_than_a_key() {
    let user = MAX_KEY_BYTES - KEY_HEAD_BYTES;
    // The end is `x`, 0xFF as far as a key goes, and 20 MiB more. The longest key below it goes, `y` stays.
    let mut long = vec![u8::MAX; 20 << 20];
    long[0] = b'x';
    let mut last = vec![u8::MAX; user];
    last[0] = b'x';
    let mut buffer = OpenBuffer::default();
    for k in [&b"a"[..], &last, b"y"] {
        buffer.write(key(1, 1, k), Some(b("v")));
    }
    buffer.delete_range(&key(1, 1, b"a"), &key(1, 1, &long));
    let run = buffer.take();
    assert_eq!(run.rows, [(key(1, 1, b"y"), Some(b("v")))]);
    assert_eq!(run.cuts(AT)[0].to, Some(b("y")));

    // The last byte that a key can have counts, those after it do not.
    let mut long = vec![b'k'; user + 1];
    long[user] = 0;
    let mut buffer = OpenBuffer::default();
    buffer.write(key(1, 1, &long[..user]), Some(b("below")));
    let mut above = long[..user].to_vec();
    above[user - 1] += 1;
    buffer.write(key(1, 1, &above), Some(b("above")));
    buffer.delete_range(&key(1, 1, b"a"), &key(1, 1, &long));
    let run = buffer.take();
    assert_eq!(run.rows, [(key(1, 1, &above), Some(b("above")))]);
    assert_eq!(run.cuts(AT)[0].to, Some(Bytes::from(above)));

    // Nothing but 0xFF: to the end of the slot, also of the last one.
    for slot in [1, u16::MAX] {
        let mut buffer = OpenBuffer::default();
        buffer.delete_range(&key(1, slot, b"a"), &key(1, slot, &vec![u8::MAX; user + 1]));
        assert_eq!(buffer.take().cuts(AT)[0].to, None);
    }
}

#[test]
fn cuts_join_only_with_equal_bounds_and_age() {
    let cut = |groups, to: &'static str, part| Cut {
        slot: StateSlot(1),
        groups,
        from: Bytes::new(),
        to: Some(b(to)),
        at: CutStamp::Fixed(Stamp {
            epoch: EpochId(1),
            part,
        }),
    };
    let joined = join(vec![
        cut(4..8, "b", 1),
        cut(0..4, "b", 1),
        cut(9..12, "b", 1),
        cut(8..9, "b", 2),
        cut(8..9, "c", 1),
    ]);
    assert_eq!(joined.len(), 4);
    assert!(joined.contains(&cut(0..8, "b", 1)) && joined.contains(&cut(9..12, "b", 1)));
}

#[derive(Debug, Clone)]
enum Op {
    Put(u8, u8),
    Delete(u8),
    Range(u8, u8),
    /// To an end behind the slot that is shorter than the head of a key.
    ToShortEnd(u8),
    /// Cuts the buffer into runs, as a commit does.
    Take,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..40_u8, any::<u8>()).prop_map(|(k, v)| Op::Put(k, v)),
        1 => (0..40_u8).prop_map(Op::Delete),
        2 => (0..40_u8, 0..12_u8).prop_map(|(k, n)| Op::Range(k, k + n)),
        1 => (0..40_u8).prop_map(Op::ToShortEnd),
        1 => Just(Op::Take),
    ]
}

proptest! {
    /// Runs, one by one and merged, answer like a plain map, and the byte count never drifts.
    #[test]
    fn runs_answer_like_a_map(ops in proptest::collection::vec(op(), 1..80)) {
        // `None`: deleted here; absent: never touched.
        let mut model: BTreeMap<u8, Option<Bytes>> = BTreeMap::new();
        let mut buffer = OpenBuffer::default();
        let mut runs = Vec::new();
        // The slot whose end, `[0, 2, 1, 0]`, lies behind the short one.
        let k = |k: u8| key(2, 255, &[k]);
        for op in ops {
            match op {
                Op::Put(at, v) => {
                    buffer.write(k(at), Some(Bytes::copy_from_slice(&[v])));
                    model.insert(at, Some(Bytes::copy_from_slice(&[v])));
                }
                Op::Delete(at) => {
                    buffer.write(k(at), None);
                    model.insert(at, None);
                }
                Op::Range(from, to) => {
                    buffer.delete_range(&k(from), &k(to));
                    for at in from..to {
                        model.insert(at, None);
                    }
                }
                Op::ToShortEnd(from) => {
                    buffer.delete_range(&k(from), &[0, 2, 1]);
                    for at in from..60 {
                        model.insert(at, None);
                    }
                }
                Op::Take => runs.insert(0, Arc::new(buffer.take())),
            }
        }
        runs.insert(0, Arc::new(buffer.take()));
        let merged = merge_runs(&runs);
        for run in runs.iter().chain([&merged]) {
            let bytes: usize = run.rows.iter().map(|(k, v)| row_bytes(k, v.as_ref())).sum::<usize>()
                + run.ranges.iter().map(|(a, b)| range_bytes(a, b)).sum::<usize>();
            prop_assert_eq!(run.bytes, bytes);
            prop_assert!(run.rows.windows(2).all(|w| w[0].0 < w[1].0));
            prop_assert!(run.ranges.windows(2).all(|w| w[0].1 < w[1].0));
        }
        let cuts = merged.cuts(AT);
        for at in 0..60 {
            let want = match model.get(&at) {
                None => Found::Nothing,
                Some(None) => Found::Deleted,
                Some(Some(v)) => Found::Value(v.clone()),
            };
            let one_by_one = runs
                .iter()
                .map(|r| r.find(&k(at)))
                .find(|f| *f != Found::Nothing)
                .unwrap_or(Found::Nothing);
            prop_assert_eq!(&one_by_one, &want);
            prop_assert_eq!(merged.find(&k(at)), want);
            prop_assert_eq!(cuts.iter().any(|c| c.covers(&k(at))), merged.hides(&k(at)));
        }
    }
}

#[test]
fn the_start_of_a_range_is_never_longer_than_a_key() {
    let user = MAX_KEY_BYTES - KEY_HEAD_BYTES;
    // It starts one byte after the longest key `k...k`, which stays; the next key goes.
    let mut long = vec![b'k'; user + 1];
    long[user] = 0;
    let mut above = long[..user].to_vec();
    above[user - 1] += 1;
    let mut buffer = OpenBuffer::default();
    for k in [&long[..user], &above] {
        buffer.write(key(1, 1, k), Some(b("v")));
    }
    buffer.delete_range(&key(1, 1, &long), &key(1, 1, b"z"));
    let run = buffer.take();
    assert_eq!(run.rows, [(key(1, 1, &long[..user]), Some(b("v")))]);
    assert!((run.ranges.iter()).all(|(from, to)| from.len().max(to.len()) <= MAX_KEY_BYTES));

    // No key lies in these two: between two bounds that are too long, and after the last key of the slot.
    let mut longer = long.clone();
    longer.push(0);
    let last = vec![u8::MAX; user + 1];
    buffer.delete_range(&key(1, 1, &long), &key(1, 1, &longer));
    buffer.delete_range(
        &key(1, 1, &last),
        &slot_start(KeyGroup::new(1).unwrap(), StateSlot(2)),
    );
    assert!(buffer.is_empty() && buffer.bytes() == 0);
}
