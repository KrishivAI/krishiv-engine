// SPDX-License-Identifier: Apache-2.0
//! Tests of the `Memory` backend.

use std::sync::Arc;

use futures::executor::block_on;
use futures::stream::TryStreamExt as _;
use krishiv_common::error::ErrorClass;
use krishiv_types::stream::QueryId;

use super::*;
use crate::key::{self, KEY_HEAD_BYTES, MAX_KEY_BYTES, StateSlot};
use crate::snapshot::{KeyGroup, StateOperatorId};

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

/// The slots every handle is opened with.
fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn encode_key(group: KeyGroup, user: &[u8]) -> Bytes {
    key::encode_key(group, S, user)
}

fn encode_window_key(group: KeyGroup, end: i64, user: &[u8]) -> Bytes {
    key::encode_window_key(group, S, end, user)
}

fn window_bound(group: KeyGroup, end: i64) -> Bytes {
    key::window_bound(group, S, end)
}

fn group_start(group: KeyGroup) -> Bytes {
    key::slot_start(group, S)
}

fn group_end(group: KeyGroup) -> Bytes {
    key::slot_end(group, S)
}

fn ns(operator: u32) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(operator),
    }
}

fn g(n: u32) -> KeyGroup {
    KeyGroup::new(n).unwrap_or_else(|| unreachable!("valid key group"))
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn open(
    be: &MemoryBackend,
    n: &StateNamespace,
    groups: Range<u32>,
    from: Option<&StateSnapshot>,
) -> Box<dyn StateHandle> {
    block_on(be.open(
        n,
        1,
        groups,
        &slots(),
        from.map(std::slice::from_ref).and_then(Restore::for_tests),
    ))
    .unwrap_or_else(|e| panic!("open: {e}"))
}

fn get(h: &dyn StateHandle, key: &Bytes, at: u64) -> Option<Bytes> {
    let keys = [KeyRef(key)];
    let mut v = block_on(h.multi_get(&keys, EpochId(at))).unwrap_or_else(|e| panic!("get: {e}"));
    v.pop().flatten()
}

fn commit(h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    block_on(h.commit_epoch(EpochId(epoch))).unwrap_or_else(|e| panic!("commit: {e}"))
}

fn scan(h: &dyn StateHandle, from: &[u8], to: &[u8], at: u64) -> Vec<(Bytes, Bytes)> {
    block_on(
        h.scan_range(KeyRef(from), KeyRef(to), EpochId(at))
            .try_collect(),
    )
    .unwrap_or_else(|e| panic!("scan: {e}"))
}

#[test]
fn writes_are_visible_only_after_commit() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..16, None);
    let k = encode_key(g(3), b"k");
    h.put(k.clone(), b("v1"));
    assert!(h.buffered_bytes() > 0);
    assert_eq!(get(&*h, &k, 1), None, "uncommitted write is invisible");
    block_on(h.flush()).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(h.buffered_bytes(), 0);
    assert_eq!(get(&*h, &k, 1), None, "flushed write is still invisible");
    let snap = commit(&mut *h, 1);
    assert!(snap.checksum_ok());
    assert_eq!(&*snap.backend, MEMORY_BACKEND);
    assert_eq!(get(&*h, &k, 1), Some(b("v1")));
    h.put(k.clone(), b("v2"));
    commit(&mut *h, 2);
    assert_eq!(
        get(&*h, &k, 1),
        Some(b("v1")),
        "a read at an epoch sees that epoch"
    );
    assert_eq!(get(&*h, &k, 2), Some(b("v2")));
    assert_eq!(get(&*h, &k, 99), Some(b("v2")));
    h.delete(k.clone());
    commit(&mut *h, 3);
    assert_eq!(get(&*h, &k, 3), None);
    assert_eq!(get(&*h, &k, 2), Some(b("v2")));
}

#[test]
fn later_op_in_an_epoch_wins() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..16, None);
    let k = encode_key(g(1), b"k");
    h.put(k.clone(), b("a"));
    h.delete(k.clone());
    h.put(k.clone(), b("b"));
    let lo = group_start(g(1));
    let hi = group_end(g(1));
    h.delete_range(KeyRef(&lo), KeyRef(&hi));
    h.put(k.clone(), b("c"));
    // A delete after a put of one epoch removes it, a range delete too.
    let deleted = encode_key(g(3), b"d");
    h.put(deleted.clone(), b("x"));
    h.delete(deleted.clone());
    let ranged = encode_key(g(4), b"r");
    h.put(ranged.clone(), b("y"));
    let (lo4, hi4) = (group_start(g(4)), group_end(g(4)));
    h.delete_range(KeyRef(&lo4), KeyRef(&hi4));
    commit(&mut *h, 1);
    assert_eq!(get(&*h, &k, 1), Some(b("c")));
    assert_eq!(get(&*h, &deleted, 1), None);
    assert_eq!(get(&*h, &ranged, 1), None);
    // Committed earlier, deleted and put again in one epoch: the put wins;
    // deleted after the put: gone.
    h.put(deleted.clone(), b("x2"));
    commit(&mut *h, 2);
    h.delete(deleted.clone());
    h.put(deleted.clone(), b("x3"));
    h.put(ranged.clone(), b("y3"));
    h.delete_range(KeyRef(&lo4), KeyRef(&hi4));
    commit(&mut *h, 3);
    assert_eq!(get(&*h, &deleted, 3), Some(b("x3")));
    assert_eq!(get(&*h, &ranged, 3), None);
    assert_eq!(get(&*h, &deleted, 2), Some(b("x2")));
}

#[test]
fn delete_range_evicts_windows_below_the_watermark() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..16, None);
    let grp = g(5);
    let keys = [
        encode_window_key(grp, -10, b"a"),
        encode_window_key(grp, 0, b"b"),
        encode_window_key(grp, 10, b"c"),
        encode_window_key(g(6), -10, b"other group"),
    ];
    for k in &keys {
        h.put(k.clone(), b("v"));
    }
    commit(&mut *h, 1);
    let lo = group_start(grp);
    let hi = window_bound(grp, 5);
    h.delete_range(KeyRef(&lo), KeyRef(&hi));
    assert_eq!(
        scan(&*h, &lo, &window_bound(grp, i64::MAX), 1).len(),
        3,
        "eviction is buffered"
    );
    commit(&mut *h, 2);
    let left = scan(&*h, &lo, &window_bound(grp, i64::MAX), 2);
    assert_eq!(left, vec![(keys[2].clone(), b("v"))]);
    assert_eq!(
        get(&*h, &keys[3], 2),
        Some(b("v")),
        "other groups untouched"
    );
    assert_eq!(
        scan(&*h, &lo, &window_bound(grp, i64::MAX), 1).len(),
        3,
        "epoch 1 still sees them"
    );
    assert!(scan(&*h, &hi, &lo, 2).is_empty(), "reversed range is empty");
}

#[test]
fn restore_returns_to_the_snapshot() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let k = encode_key(g(2), b"k");
    let mut h = open(&be, &n, 0..8, None);
    h.put(k.clone(), b("v1"));
    let snap1 = commit(&mut *h, 1);
    h.put(k.clone(), b("v2"));
    commit(&mut *h, 2);
    drop(h);
    // Epoch 2 never reached a manifest: restore from epoch 1.
    let h = open(&be, &n, 0..8, Some(&snap1));
    assert_eq!(get(&*h, &k, 99), Some(b("v1")));
    // Rescale: a sub-range restores from the wider snapshot.
    let h2 = open(&be, &n, 2..3, Some(&snap1));
    assert_eq!(get(&*h2, &k, 1), Some(b("v1")));
    // Opening empty forgets the range.
    let h3 = open(&be, &n, 0..8, None);
    assert_eq!(get(&*h3, &k, 99), None);
}

#[test]
fn restore_refuses_a_foreign_snapshot() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..8, None);
    let snap = commit(&mut *h, 1);
    let refused = |s: &StateSnapshot, groups: Range<u32>, ns: &StateNamespace| {
        block_on(be.open(
            ns,
            1,
            groups,
            &slots(),
            Restore::for_tests(std::slice::from_ref(s)),
        ))
        .is_err()
    };
    assert!(refused(&snap, 0..9, &n), "range wider than the snapshot");
    assert!(refused(&snap, 0..8, &ns(4)), "other namespace");
    let mut bad = snap.clone();
    bad.handle = Arc::from(&b"tampered-handle!"[..]);
    assert!(refused(&bad, 0..8, &n), "checksum");
    let mut flipped = snap.clone();
    flipped.format_version = MEMORY_FORMAT_VERSION + 1;
    assert!(refused(&flipped, 0..8, &n), "version outside the checksum");
    let other = StateSnapshot::new(
        n.clone(),
        0..8,
        snap.epoch,
        "slatedb",
        snap.format_version,
        &snap.handle,
    );
    assert!(refused(&other, 0..8, &n), "backend");
    let newer = StateSnapshot::new(
        n.clone(),
        0..8,
        snap.epoch,
        MEMORY_BACKEND,
        MEMORY_FORMAT_VERSION + 1,
        &snap.handle,
    );
    assert!(refused(&newer, 0..8, &n), "format version");
    let short = StateSnapshot::new(
        n.clone(),
        0..8,
        snap.epoch,
        MEMORY_BACKEND,
        MEMORY_FORMAT_VERSION,
        b"short",
    );
    assert!(refused(&short, 0..8, &n), "malformed handle");
    let moved = StateSnapshot::new(
        n.clone(),
        0..8,
        EpochId(2),
        MEMORY_BACKEND,
        MEMORY_FORMAT_VERSION,
        &snap.handle,
    );
    assert!(
        refused(&moved, 0..8, &n),
        "an epoch the handle was not written at"
    );
    let (start, end) = (4, 3);
    assert!(
        block_on(be.open(&n, 1, start..end, &slots(), None)).is_err(),
        "reversed range"
    );
    assert!(
        block_on(be.open(&n, 1, 0..KEY_GROUPS + 1, &slots(), None)).is_err(),
        "range past KEY_GROUPS"
    );
}

#[test]
fn keys_outside_the_range_and_stale_epochs_fail() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..4, None);
    let outside = encode_key(g(4), b"k");
    let keys = [KeyRef(&outside)];
    assert!(block_on(h.multi_get(&keys, EpochId(1))).is_err());
    h.put(outside.clone(), b("v"));
    assert!(
        block_on(h.commit_epoch(EpochId(1))).is_err(),
        "write outside the range"
    );
    assert!(
        block_on(h.commit_epoch(EpochId(1))).is_err(),
        "a retried commit still fails"
    );
    assert_eq!(get(&*h, &encode_key(g(1), b"k"), 1), None);
    let mut h = open(&be, &n, 0..4, None);
    h.put(encode_key(g(1), b"k"), b("v"));
    commit(&mut *h, 2);
    assert!(
        block_on(h.commit_epoch(EpochId(2))).is_err(),
        "epoch not after the last"
    );
    let bad_key = [KeyRef(&[0x01][..])];
    assert!(
        block_on(h.multi_get(&bad_key, EpochId(2))).is_err(),
        "short key"
    );
}

#[test]
fn ranges_of_one_namespace_are_independent() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut a = open(&be, &n, 0..2, None);
    let mut c = open(&be, &n, 2..4, None);
    let ka = encode_key(g(1), b"k");
    let kc = encode_key(g(3), b"k");
    a.put(ka.clone(), b("a"));
    c.put(kc.clone(), b("c"));
    commit(&mut *a, 1);
    commit(&mut *c, 1);
    let all = scan(&*a, &group_start(g(0)), &group_start(g(4)), 1);
    assert_eq!(all, vec![(ka, b("a"))], "a scan stays in its range");
    drop(a);
    // Reopening range 0..2 empty leaves 2..4 alone.
    let _a = open(&be, &n, 0..2, None);
    assert_eq!(get(&*c, &kc, 1), Some(b("c")));
}

#[test]
fn a_key_over_max_key_bytes_fails_flush_and_every_commit() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut h = open(&be, &n, 0..4, None);
    // The whole encoded key counts: the key group and the slot plus the user key.
    let at_limit = encode_key(g(1), &vec![b'a'; MAX_KEY_BYTES - KEY_HEAD_BYTES]);
    assert_eq!(at_limit.len(), MAX_KEY_BYTES);
    h.put(at_limit.clone(), b("v"));
    commit(&mut *h, 1);
    assert_eq!(get(&*h, &at_limit, 1), Some(b("v")));

    let over = encode_key(g(1), &vec![b'a'; MAX_KEY_BYTES - KEY_HEAD_BYTES + 1]);
    assert_eq!(over.len(), MAX_KEY_BYTES + 1);
    h.delete(over);
    h.put(encode_key(g(2), b"k"), b("w"));
    let class =
        |r: Result<(), krishiv_common::error::KrishivError>| r.err().map(|e| e.error_class());
    assert_eq!(
        class(block_on(h.flush())),
        Some(ErrorClass::KrishivStateKeyTooLarge)
    );
    for attempt in ["commit", "retried commit"] {
        assert_eq!(
            class(block_on(h.commit_epoch(EpochId(2))).map(drop)),
            Some(ErrorClass::KrishivStateKeyTooLarge),
            "{attempt}"
        );
    }
    // Nothing of the refused epoch is visible; epoch 1 is intact.
    assert_eq!(get(&*h, &encode_key(g(2), b"k"), 2), None);
    assert_eq!(get(&*h, &at_limit, 2), Some(b("v")));
}

#[test]
fn a_namespace_leaves_the_live_list_when_its_last_handle_drops() {
    let be = MemoryBackend::new();
    let live = |be: &MemoryBackend| lock(&be.store).unwrap_or_else(|e| panic!("{e}")).live.len();
    let a = open(&be, &ns(1), 0..4, None);
    let b1 = open(&be, &ns(2), 0..4, None);
    let b2 = open(&be, &ns(2), 4..8, None);
    assert_eq!(live(&be), 2);
    drop(b1);
    assert_eq!(live(&be), 2, "b still has a handle");
    drop(b2);
    assert_eq!(live(&be), 1);
    drop(a);
    assert_eq!(live(&be), 0);
}

#[test]
fn a_newer_open_of_overlapping_groups_fences_the_older_handle() {
    let be = MemoryBackend::new();
    let n = ns(3);
    let mut old = open(&be, &n, 0..16, None);
    let k = encode_key(g(1), b"k");
    old.put(k.clone(), b("v"));
    let snap = commit(&mut *old, 1);
    old.put(k.clone(), b("v2"));
    commit(&mut *old, 2);
    // Another namespace's and a disjoint range's opens leave it live.
    let _other = open(&be, &ns(4), 0..16, None);
    let _disjoint = open(&be, &n, 16..32, None);
    assert_eq!(get(&*old, &k, 2), Some(b("v2")));
    // A restore of epoch 1 over 8..24 overlaps: the old handle is fenced.
    let restored = open(&be, &n, 8..24, None);
    let mut new = open(&be, &n, 0..16, Some(&snap));
    let err = block_on(old.multi_get(&[KeyRef(&k)], EpochId(2))).unwrap_err();
    assert!(err.to_string().contains("fenced"), "{err}");
    let err = block_on(
        old.scan_range(KeyRef(&k), KeyRef(&group_start(g(2))), EpochId(2))
            .try_collect::<Vec<_>>(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("fenced"), "{err}");
    old.put(k.clone(), b("zombie"));
    let err = block_on(old.commit_epoch(EpochId(3))).unwrap_err();
    assert!(err.to_string().contains("fenced"), "{err}");
    drop(old);
    // The new handle sees epoch 1; the fenced one wrote nothing.
    assert_eq!(get(&*new, &k, 3), Some(b("v")));
    new.put(k.clone(), b("v3"));
    commit(&mut *new, 2);
    assert_eq!(get(&*new, &k, 2), Some(b("v3")));
    drop(restored);
}

#[test]
fn a_range_delete_outside_one_slot_of_one_group_fails_the_commit() {
    let be = MemoryBackend::new();
    let n = ns(3);
    // The end of the slot is a valid exclusive bound; an empty range touches nothing.
    let mut h = open(&be, &n, 2..4, None);
    h.delete_range(KeyRef(&group_start(g(3))), KeyRef(&group_end(g(3))));
    h.delete_range(KeyRef(&group_end(g(1))), KeyRef(&group_start(g(1))));
    commit(&mut *h, 1);
    // A start below the groups, an end past the slot, the next group's slot, or another slot fails every later
    // commit.
    let other = StateSlot(S.0 + 1);
    for (lo, hi) in [
        (group_start(g(1)), group_end(g(1))),
        (group_start(g(3)), key::encode_key(g(3), other, b"x")),
        (group_start(g(2)), group_start(g(3))),
        (key::slot_start(g(3), other), key::slot_end(g(3), other)),
    ] {
        let mut h = open(&be, &n, 2..4, None);
        h.delete_range(KeyRef(&lo), KeyRef(&hi));
        let err = block_on(h.commit_epoch(EpochId(1))).unwrap_err();
        assert!(err.to_string().contains("range delete"), "{err}");
        let again = block_on(h.commit_epoch(EpochId(2))).unwrap_err();
        assert!(again.to_string().contains("range delete"), "{again}");
    }
    // The last slot of the last group of all: its end is no key group, its 2-byte start bound.
    let (group, last) = (g(KEY_GROUPS - 1), StateSlot(u16::MAX));
    let mut h = block_on(be.open(
        &n,
        1,
        KEY_GROUPS - 1..KEY_GROUPS,
        &StateSlots::new([last], []),
        None,
    ))
    .unwrap();
    let end = key::slot_end(group, last);
    assert_eq!(end.len(), 2);
    h.put(key::encode_key(group, last, b"k"), b("v"));
    h.delete_range(KeyRef(&key::slot_start(group, last)), KeyRef(&end));
    commit(&mut *h, 1);
    assert_eq!(get(&*h, &key::encode_key(group, last, b"k"), 1), None);
}

#[test]
fn a_write_to_a_slot_that_is_not_open_fails_the_commit() {
    let be = MemoryBackend::new();
    for slot in [StateSlot(8), StateSlot(9)] {
        // Slot 9 is retired: not to be written either.
        let slots = StateSlots::new([S], [StateSlot(9)]);
        let mut h = block_on(be.open(&ns(3), 1, 0..4, &slots, None)).unwrap();
        h.put(key::encode_key(g(1), slot, b"k"), b("v"));
        assert!(block_on(h.commit_epoch(EpochId(1))).is_err(), "{slot}");
    }
    let twice = StateSlots::new([S], [S]);
    assert!(block_on(be.open(&ns(3), 1, 0..4, &twice, None)).is_err());
}
