// SPDX-License-Identifier: Apache-2.0
//! Reading a snapshot without opening it ([`SnapshotSource`]), over both backends, and what it leaves alone in a store.

#![cfg(all(feature = "slatedb", feature = "test-store"))]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, MemoryBackend, Restore, SlateDbBackend, SlateDbOptions, SnapshotSource, StateBackend,
    StateHandle, StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore,
    VerifyError,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

const A: StateSlot = StateSlot(1);
const B: StateSlot = StateSlot(5);
const C: StateSlot = StateSlot(u16::MAX);

trait Both: StateBackend + SnapshotSource {}
impl<T: StateBackend + SnapshotSource> Both for T {}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(7),
    }
}

fn slate(store: &Arc<InMemory>) -> SlateDbBackend {
    let store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    let options = SlateDbOptions::default();
    SlateDbBackend::new(StateStore::for_tests(store), Path::from("q"), &options)
}

fn backends() -> Vec<(&'static str, Arc<dyn Both>)> {
    vec![
        ("memory", Arc::new(MemoryBackend::new())),
        ("slatedb", Arc::new(slate(&Arc::new(InMemory::new())))),
    ]
}

fn k(group: u32, slot: StateSlot, user: &str) -> Bytes {
    let group = KeyGroup::new(group).unwrap_or_else(|| panic!("group"));
    encode_key(group, slot, user.as_bytes())
}

async fn open(
    be: &(impl StateBackend + ?Sized),
    generation: u32,
    groups: Range<u32>,
    from: &[StateSnapshot],
) -> Box<dyn StateHandle> {
    let slots = StateSlots::new([A, B, C], []);
    be.open(&ns(), generation, groups, &slots, Restore::for_tests(from))
        .await
        .unwrap_or_else(|e| panic!("open: {e}"))
}

async fn commit(h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    let done = h.commit_epoch(EpochId(epoch)).await;
    done.unwrap_or_else(|e| panic!("commit: {e}"))
}

async fn read(
    be: &(impl SnapshotSource + ?Sized),
    s: &StateSnapshot,
    groups: Range<u32>,
    slot: StateSlot,
) -> Vec<(Bytes, Bytes)> {
    let rows = be.rows(s, groups, slot).try_collect().await;
    rows.unwrap_or_else(|e| panic!("read: {e:?}"))
}

/// Every object of the store with its bytes.
async fn objects(store: &InMemory) -> BTreeMap<String, Bytes> {
    let mut out = BTreeMap::new();
    let list: Vec<_> = (store.list(None).try_collect().await).unwrap_or_else(|e| panic!("{e}"));
    for o in list {
        let get = store.get(&o.location).await;
        let bytes = get.unwrap_or_else(|e| panic!("{e}")).bytes().await;
        out.insert(
            o.location.to_string(),
            bytes.unwrap_or_else(|e| panic!("{e}")),
        );
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_gives_one_slot_of_the_asked_groups_as_the_snapshot_left_it() {
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..16, &[]).await;
        let mut wanted: BTreeMap<StateSlot, Vec<(Bytes, Bytes)>> = BTreeMap::new();
        // Group 4 has no row of `B`, group 6 only rows of `B`, and 15 is the last group of the handle.
        for group in [0, 3, 4, 6, 15] {
            for slot in [A, B, C] {
                if (group == 4 && slot == B) || (group == 6 && slot != B) {
                    continue;
                }
                for user in ["", "x", "y"] {
                    let row = (k(group, slot, user), Bytes::from(format!("{group}{user}")));
                    h.put(row.0.clone(), row.1.clone());
                    wanted.entry(slot).or_default().push(row);
                }
            }
        }
        let first = commit(&mut *h, 1).await;
        h.delete(k(3, B, "x"));
        h.put(k(7, B, "new"), Bytes::from_static(b"v"));
        let second = commit(&mut *h, 2).await;
        for (slot, rows) in &wanted {
            assert_eq!(
                &read(&*be, &first, 0..16, *slot).await,
                rows,
                "{name} {slot}"
            );
        }
        let some: Vec<_> = (wanted[&B].iter())
            .filter(|(key, _)| (3..7).contains(&key[1]))
            .cloned()
            .collect();
        assert_eq!(read(&*be, &first, 3..7, B).await, some, "{name}");
        // Groups outside the snapshot, and no group at all.
        assert!(read(&*be, &first, 16..32, B).await.is_empty(), "{name}");
        assert!(read(&*be, &first, 5..5, B).await.is_empty(), "{name}");
        let now = read(&*be, &second, 0..16, B).await;
        assert!(now.iter().all(|(key, _)| *key != k(3, B, "x")), "{name}");
        assert!(now.iter().any(|(key, _)| *key == k(7, B, "new")), "{name}");
        // The writer was not fenced.
        h.put(k(1, A, "later"), Bytes::from_static(b"v"));
        commit(&mut *h, 3).await;
        assert_eq!(
            read(&*be, &first, 0..16, B).await,
            wanted[&B],
            "{name}: again"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_after_a_restore_follows_the_files_of_the_older_instance() {
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..16, &[]).await;
        for group in 0..16 {
            h.put(k(group, B, "old"), Bytes::from_static(b"1"));
        }
        let old = commit(&mut *h, 1).await;
        h.close().await;
        let mut low = open(&*be, 2, 0..8, std::slice::from_ref(&old)).await;
        low.put(k(2, B, "new"), Bytes::from_static(b"2"));
        let low = commit(&mut *low, 2).await;
        let rows = read(&*be, &low, 0..16, B).await;
        assert_eq!(rows.len(), 9, "{name}: eight old rows and a new one");
        assert!(rows.iter().all(|(key, _)| key[1] < 8), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_changes_no_object_of_the_store() {
    let store = Arc::new(InMemory::new());
    let writer = slate(&store);
    let mut h = open(&writer, 1, 0..16, &[]).await;
    for n in 0..5_000 {
        h.put(
            k(n % 16, B, &format!("{n:05}")),
            Bytes::from(vec![b'v'; 100]),
        );
    }
    let s = commit(&mut *h, 1).await;
    h.close().await;
    let before = objects(&store).await;
    let reader = slate(&store);
    assert_eq!(read(&reader, &s, 0..16, B).await.len(), 5_000);
    // A read that is dropped half way.
    let mut rows = reader.rows(&s, 0..16, B);
    assert!(rows.next().await.is_some_and(|row| row.is_ok()));
    drop(rows);
    assert_eq!(objects(&store).await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_that_is_gone_or_damaged_is_an_error() {
    let store = Arc::new(InMemory::new());
    let be = slate(&store);
    let mut h = open(&be, 1, 0..16, &[]).await;
    h.put(k(1, B, "a"), Bytes::from_static(b"1"));
    let s = commit(&mut *h, 1).await;
    h.put(k(1, B, "b"), Bytes::from_static(b"1"));
    commit(&mut *h, 2).await;
    h.put(k(1, B, "c"), Bytes::from_static(b"1"));
    let last = commit(&mut *h, 3).await;
    h.release(EpochId(2)).await;
    h.close().await;
    let first_error = |s: &StateSnapshot| {
        let mut rows = slate(&store).rows(s, 0..16, B);
        async move {
            match rows.next().await {
                Some(Err(e)) => e,
                other => panic!("not an error: {other:?}"),
            }
        }
    };
    let gone = first_error(&s).await;
    assert!(matches!(gone, VerifyError::Missing { .. }), "{gone:?}");
    let mut bad = last.clone();
    bad.epoch = EpochId(9);
    let damaged = first_error(&bad).await;
    assert!(
        matches!(damaged, VerifyError::Damaged { .. }),
        "{damaged:?}"
    );
    // The files go while the snapshot is still named.
    for (name, _) in objects(&store).await {
        if name.ends_with(".sst") {
            let deleted = store.delete(&Path::from(name)).await;
            deleted.unwrap_or_else(|e| panic!("{e}"));
        }
    }
    let lost = first_error(&last).await;
    assert!(matches!(lost, VerifyError::Missing { .. }), "{lost:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_of_a_newer_build_is_refused_and_not_called_damage() {
    for (name, be) in backends() {
        let mut h = open(&*be, 1, 0..16, &[]).await;
        h.put(k(1, B, "a"), Bytes::from_static(b"1"));
        let s = commit(&mut *h, 1).await;
        let version = s.format_version + 1;
        let (ns, groups) = (s.namespace.clone(), s.groups.clone());
        let newer = StateSnapshot::new(ns, groups, s.epoch, &s.backend, version, &s.handle);
        match be.rows(&newer, 0..16, B).next().await {
            Some(Err(VerifyError::Store(e))) => {
                assert!(e.to_string().contains(&version.to_string()), "{name}: {e}");
            }
            other => panic!("{name}: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_is_not_disturbed_by_the_writer() {
    let store = Arc::new(InMemory::new());
    let writer = slate(&store);
    let mut h = open(&writer, 1, 0..16, &[]).await;
    let row = |n: u32| {
        (
            k(n % 16, B, &format!("{n:05}")),
            Bytes::from(vec![b'v'; 200]),
        )
    };
    for (key, value) in (0..5_000).map(row) {
        h.put(key, value);
    }
    let s = commit(&mut *h, 1).await;
    let reader = slate(&store);
    let mut rows = reader.rows(&s, 0..16, B);
    let mut found = 0;
    // Each epoch deletes rows the read has yet to reach, and adds a file for the writer to merge.
    for epoch in 2..14 {
        for (key, _) in (0..5_000).filter(|n| n % 13 == epoch % 13).map(row) {
            h.delete(key);
        }
        commit(&mut *h, u64::from(epoch)).await;
        for _ in 0..100 {
            let row = rows.next().await;
            assert!(matches!(row, Some(Ok(_))), "epoch {epoch}: {row:?}");
            found += 1;
        }
    }
    let rest: Vec<_> = (rows.try_collect().await).unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(found + rest.len(), 5_000);
}
