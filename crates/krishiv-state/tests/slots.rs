// SPDX-License-Identifier: Apache-2.0
//! The states of one operator share a handle, each in its own slot: every case runs over `Memory`, `Native` and, with
//! `slatedb`, `SlateDb`.

#![cfg(feature = "test-store")]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, Restore, StateBackend, StateHandle, StateNamespace,
    StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;

/// Two neighbouring slots, so that the end of one is the start of the other.
const A: StateSlot = StateSlot(7);
const B: StateSlot = StateSlot(8);

/// The first and the last user keys of a slot, and one between.
const USER_KEYS: [&[u8]; 4] = [b"", b"\0", b"k", &[0xff; 32]];

fn g(n: u32) -> KeyGroup {
    KeyGroup::new(n).unwrap_or_else(|| unreachable!("valid key group"))
}

fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
    let mut all: Vec<(&'static str, Arc<dyn StateBackend>)> =
        vec![("memory", Arc::new(MemoryBackend::new()))];
    all.push(("native", Arc::new(native())));
    all.extend(slatedb());
    all
}

fn native() -> NativeBackend {
    let store = StateStore::for_tests(Arc::new(InMemory::new()));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let files = Arc::new(PlainFiles::new(store, Path::from("q1")));
    NativeBackend::new(files, pool, NativeOptions::default())
        .unwrap_or_else(|e| panic!("native: {e}"))
}

#[cfg(not(feature = "slatedb"))]
fn slatedb() -> Option<(&'static str, Arc<dyn StateBackend>)> {
    None
}

#[cfg(feature = "slatedb")]
fn slatedb() -> Option<(&'static str, Arc<dyn StateBackend>)> {
    let slate = krishiv_state::SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &krishiv_state::SlateDbOptions::default(),
    );
    Some(("slatedb", Arc::new(slate)))
}

async fn open(
    be: &dyn StateBackend,
    generation: u32,
    groups: Range<u32>,
    slots: &StateSlots,
    from: &[StateSnapshot],
) -> Box<dyn StateHandle> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    };
    be.open(&ns, generation, groups, slots, Restore::for_tests(from))
        .await
        .unwrap_or_else(|e| panic!("open: {e}"))
}

async fn commit(h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("commit: {e}"))
}

async fn seal(be: &dyn StateBackend, epoch: u64, snaps: Vec<StateSnapshot>) -> Vec<StateSnapshot> {
    be.seal(EpochId(epoch), snaps)
        .await
        .unwrap_or_else(|e| panic!("seal: {e}"))
}

/// The rows of `slot` in `groups`.
async fn rows(
    h: &dyn StateHandle,
    slot: StateSlot,
    groups: Range<u32>,
    at: u64,
) -> Vec<(Bytes, Bytes)> {
    let mut out = Vec::new();
    for group in groups {
        let (from, to) = (slot_start(g(group), slot), slot_end(g(group), slot));
        let part: Vec<_> = h
            .scan_range(KeyRef(&from), KeyRef(&to), EpochId(at))
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("scan: {e}"));
        out.extend(part);
    }
    out
}

/// What `fill` writes into `slot`.
fn expected(slot: StateSlot, groups: Range<u32>) -> Vec<(Bytes, Bytes)> {
    groups
        .flat_map(|group| USER_KEYS.map(|k| (encode_key(g(group), slot, k), value(slot, group))))
        .collect()
}

fn value(slot: StateSlot, group: u32) -> Bytes {
    Bytes::from(format!("{slot}/{group}"))
}

/// The same user keys in slots `A` and `B` of every key group.
fn fill(h: &mut dyn StateHandle, groups: Range<u32>) {
    for slot in [A, B] {
        for (k, v) in expected(slot, groups.clone()) {
            h.put(k, v);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn equal_keys_of_two_slots_stay_apart() {
    let both = StateSlots::new([A, B], []);
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..2, &both, &[]).await;
        fill(&mut *h, 0..2);
        commit(&mut *h, 1).await;
        for slot in [A, B] {
            let want = expected(slot, 0..2);
            let keys: Vec<_> = want.iter().map(|(k, _)| KeyRef(k)).collect();
            let got = h
                .multi_get(&keys, EpochId(1))
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            let values: Vec<_> = want.iter().map(|(_, v)| Some(v.clone())).collect();
            assert_eq!(got, values, "{name}: multi_get of slot {slot}");
            assert_eq!(rows(&*h, slot, 0..2, 1).await, want, "{name}: slot {slot}");
        }
        // The whole of `A` in one key group, its last key too; nothing of `B`, of the other group or of the end.
        h.delete_range(KeyRef(&slot_start(g(0), A)), KeyRef(&slot_end(g(0), A)));
        commit(&mut *h, 2).await;
        assert_eq!(rows(&*h, A, 0..2, 2).await, expected(A, 1..2), "{name}");
        assert_eq!(rows(&*h, B, 0..2, 2).await, expected(B, 0..2), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescale_moves_every_slot() {
    let both = StateSlots::new([A, B], []);
    let split = |parts: u32| (0..parts).map(move |i| i * 16 / parts..(i + 1) * 16 / parts);
    for (name, be) in backends() {
        for (generation, (from, to)) in [(1, (3, 8)), (3, (8, 3))] {
            let mut snaps = Vec::new();
            for r in split(from) {
                let mut h = open(&*be, generation, r.clone(), &both, &[]).await;
                fill(&mut *h, r);
                snaps.push(commit(&mut *h, 1).await);
            }
            let snaps = seal(&*be, 1, snaps).await;
            for r in split(to) {
                let h = open(&*be, generation + 1, r.clone(), &both, &snaps).await;
                for slot in [A, B] {
                    let got = rows(&*h, slot, r.clone(), 1).await;
                    assert_eq!(
                        got,
                        expected(slot, r.clone()),
                        "{name}: {from} to {to}, {r:?}"
                    );
                }
            }
        }
    }
}

/// A state that left the plan: its rows go at the first commit, a crash before it loses nothing,
/// and a state that joined the plan starts empty in a slot of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_slot_is_emptied_and_a_new_one_starts_empty() {
    const NEW: StateSlot = StateSlot(9);
    let both = StateSlots::new([A, B], []);
    let changed = StateSlots::new([B, NEW], [A]);
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..4, &both, &[]).await;
        fill(&mut *h, 0..4);
        let given = commit(&mut *h, 1).await;
        let first = seal(&*be, 1, vec![given]).await.remove(0);
        drop(h);

        // Stopped between the flush of the deletes and the commit.
        let mut h = open(&*be, 2, 0..4, &changed, std::slice::from_ref(&first)).await;
        assert_eq!(rows(&*h, NEW, 0..4, 1).await, [], "{name}: a new state");
        h.flush().await.unwrap_or_else(|e| panic!("{name}: {e}"));
        drop(h);
        let h = open(&*be, 3, 0..4, &both, std::slice::from_ref(&first)).await;
        assert_eq!(rows(&*h, A, 0..4, 1).await, expected(A, 0..4), "{name}");
        drop(h);

        let mut h = open(&*be, 4, 0..4, &changed, std::slice::from_ref(&first)).await;
        let k = encode_key(g(1), NEW, b"k");
        h.put(k.clone(), Bytes::from_static(b"new"));
        let given = commit(&mut *h, 2).await;
        let second = seal(&*be, 2, vec![given]).await;
        drop(h);
        let h = open(&*be, 5, 0..4, &changed, &second).await;
        assert_eq!(rows(&*h, A, 0..4, 2).await, [], "{name}: retired");
        assert_eq!(rows(&*h, B, 0..4, 2).await, expected(B, 0..4), "{name}");
        let new = vec![(k, Bytes::from_static(b"new"))];
        assert_eq!(rows(&*h, NEW, 0..4, 2).await, new, "{name}");
    }
}

/// More retired rows than an instance may hold unflushed (32 Ki by default): deleted in parts.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_retired_slot_is_emptied_in_one_commit() {
    const ROWS: u32 = 40_000;
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..2, &StateSlots::new([A, B], []), &[]).await;
        for i in 0..ROWS {
            h.put(
                encode_key(g(i % 2), A, &i.to_be_bytes()),
                Bytes::from_static(b"v"),
            );
        }
        h.put(encode_key(g(0), B, b"k"), Bytes::from_static(b"kept"));
        let given = commit(&mut *h, 1).await;
        let first = seal(&*be, 1, vec![given]).await.remove(0);
        drop(h);
        let mut h = open(&*be, 2, 0..2, &StateSlots::new([B], [A]), &[first]).await;
        assert_eq!(rows(&*h, A, 0..2, 1).await.len(), ROWS as usize, "{name}");
        commit(&mut *h, 2).await;
        assert_eq!(rows(&*h, A, 0..2, 2).await, [], "{name}");
        assert_eq!(rows(&*h, B, 0..2, 2).await.len(), 1, "{name}");
    }
}

/// There is a range per key group and retired slot: none is held between the open and the deletes, so a
/// restore cannot fill the write buffer before the first row.
#[tokio::test(flavor = "multi_thread")]
async fn retired_slots_take_no_write_buffer() {
    const NEW: StateSlot = StateSlot(200);
    let old: Vec<StateSlot> = (0..100).map(StateSlot).collect();
    let groups = 0..KEY_GROUPS;
    let last = g(KEY_GROUPS - 1);
    for (name, be) in backends() {
        let slots = StateSlots::new(old.clone(), []);
        let mut h = open(&*be, 1, groups.clone(), &slots, &[]).await;
        let k = encode_key(last, old[99], b"k");
        h.put(k.clone(), Bytes::from_static(b"v"));
        let given = commit(&mut *h, 1).await;
        let first = seal(&*be, 1, vec![given]).await.remove(0);
        drop(h);

        let slots = StateSlots::new([NEW], old[98..].to_vec());
        let h = open(
            &*be,
            2,
            groups.clone(),
            &slots,
            std::slice::from_ref(&first),
        )
        .await;
        // The shared store buffers the deletes at the open and spills them.
        let held_back = name != "native";
        if held_back {
            assert_eq!(h.buffered_bytes(), 0, "{name}");
        }
        drop(h);

        // Only a few groups, so that the deletes scan little.
        let few = KEY_GROUPS - 4..KEY_GROUPS;
        let slots = StateSlots::new([NEW], old.clone());
        let mut h = open(&*be, 3, few.clone(), &slots, &[first]).await;
        if held_back {
            assert_eq!(h.buffered_bytes(), 0, "{name}");
        }
        h.flush().await.unwrap_or_else(|e| panic!("{name}: {e}"));
        let given = commit(&mut *h, 2).await;
        seal(&*be, 2, vec![given]).await;
        assert_eq!(rows(&*h, old[99], few, 2).await, [], "{name}");
    }
}

/// A lookup may name keys of several slots and key groups at once, in any order and some twice. A range delete in one
/// slot hides its own rows only.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_over_slots_in_any_order_gets_every_row() {
    let both = StateSlots::new([A, B], []);
    let row = |epoch: u8, slot: StateSlot, group: u32, k: u8| {
        Bytes::from(format!("{epoch}/{slot}/{group}/{k}"))
    };
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..8, &both, &[]).await;
        // Each epoch has keys of its own in every slot and group, so its files overlap those of the others.
        for epoch in 1..=3_u8 {
            for (slot, group) in [A, B].into_iter().flat_map(|s| (0..8).map(move |g| (s, g))) {
                for k in (0..30).filter(|k| k % 3 == epoch - 1) {
                    h.put(encode_key(g(group), slot, &[k]), row(epoch, slot, group, k));
                }
            }
            let given = commit(&mut *h, u64::from(epoch)).await;
            seal(&*be, u64::from(epoch), vec![given]).await;
        }
        for group in [0, 3, 7] {
            let (from, to) = (
                encode_key(g(group), A, &[10]),
                encode_key(g(group), A, &[20]),
            );
            h.delete_range(KeyRef(&from), KeyRef(&to));
        }
        let given = commit(&mut *h, 4).await;
        seal(&*be, 4, vec![given]).await;

        // By user key, then slot `B` before `A`, then the group from the last; the first ones again at the end.
        let mut asked: Vec<(StateSlot, u32, u8)> = (0..32)
            .flat_map(|k| {
                [B, A]
                    .into_iter()
                    .flat_map(move |s| (0..8).rev().map(move |g| (s, g, k)))
            })
            .collect();
        asked.extend_from_within(..20);
        for _ in 0..2 {
            let keys: Vec<Bytes> = asked
                .iter()
                .map(|(slot, group, k)| encode_key(g(*group), *slot, &[*k]))
                .collect();
            let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
            let found = h.multi_get(&refs, EpochId(4)).await;
            let found = found.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(found.len(), asked.len(), "{name}");
            for ((slot, group, k), found) in asked.iter().zip(found) {
                let deleted = *slot == A && [0, 3, 7].contains(group) && (10..20).contains(k);
                let want = (*k < 30 && !deleted).then(|| row(k % 3 + 1, *slot, *group, *k));
                assert_eq!(found, want, "{name}: slot {slot}, group {group}, key {k}");
            }
            asked.reverse();
        }
    }
}

/// All states of a query may share their files. None of them sees a row of another.
#[tokio::test(flavor = "multi_thread")]
async fn a_state_finds_no_row_of_another_operator() {
    for (name, be) in backends() {
        let mut handles = Vec::new();
        let mut given = Vec::new();
        for (operator, slot) in [(1, A), (2, B)] {
            let ns = StateNamespace {
                query: QueryId(1),
                operator: StateOperatorId(operator),
            };
            let mut h = (be.open(&ns, 1, 0..2, &StateSlots::new([slot], []), None))
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            h.put(encode_key(g(0), slot, b"k"), value(slot, 0));
            given.push(commit(&mut *h, 1).await);
            handles.push(h);
        }
        for sealed in [false, true] {
            if sealed {
                seal(&*be, 1, std::mem::take(&mut given)).await;
            }
            for (h, own) in handles.iter().zip([A, B]) {
                let keys = [A, B].map(|slot| encode_key(g(0), slot, b"k"));
                let got = h
                    .multi_get(&[KeyRef(&keys[0]), KeyRef(&keys[1])], EpochId(1))
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                let want = [A, B].map(|slot| (slot == own).then(|| value(slot, 0)));
                assert_eq!(got, want, "{name}, sealed: {sealed}");
            }
        }
    }
}
