// SPDX-License-Identifier: Apache-2.0
//! A `multi_get` finds every committed row whatever the order of its keys, and a key asked for twice both times. The
//! operators order their keys by name, while a state key begins with its key group.

#![cfg(feature = "test-store")]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;

use bytes::Bytes;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, Restore, StateBackend, StateNamespace, StateOperatorId,
    StateSlot, StateSlots,
};
use krishiv_types::stream::{EpochId, QueryId};

const SLOT: StateSlot = StateSlot(0);

fn key(group: u32, name: &[u8]) -> Bytes {
    let group = KeyGroup::new(group).unwrap_or_else(|| unreachable!("valid key group"));
    encode_key(group, SLOT, name)
}

#[cfg(feature = "native")]
fn native() -> Arc<dyn StateBackend> {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    use krishiv_state::StateStore;
    use krishiv_state::native::plain::PlainFiles;
    use krishiv_state::native::{NativeBackend, NativeOptions};
    let store = StateStore::for_tests(Arc::new(object_store::memory::InMemory::new()));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let files = Arc::new(PlainFiles::new(store, object_store::path::Path::from("q1")));
    let backend = NativeBackend::new(files, pool, NativeOptions::default());
    Arc::new(backend.unwrap_or_else(|e| panic!("native: {e}")))
}

#[cfg(feature = "slatedb")]
fn slatedb() -> Arc<dyn StateBackend> {
    Arc::new(krishiv_state::SlateDbBackend::new(
        krishiv_state::StateStore::for_tests(Arc::new(object_store::memory::InMemory::new())),
        object_store::path::Path::from("q1"),
        &krishiv_state::SlateDbOptions::default(),
    ))
}

/// Commits rows in the key groups 10, 20 and so on up to 90 and reads them in several orders, with keys between, before
/// and after them that have no row.
async fn finds_every_row(backend: Arc<dyn StateBackend>) {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    };
    let slots = StateSlots::new([SLOT], []);
    let mut handle = (backend.open(&ns, 1, 0..KEY_GROUPS, &slots, Restore::for_tests(&[])))
        .await
        .unwrap_or_else(|e| panic!("open: {e}"));
    let value = |group: u32| Bytes::from(group.to_string());
    for group in (10..=90).step_by(10) {
        handle.put(key(group, b"k"), value(group));
    }
    let snapshot = (handle.commit_epoch(EpochId(1)).await).unwrap_or_else(|e| panic!("{e}"));
    (backend.seal(EpochId(1), vec![snapshot]).await).unwrap_or_else(|e| panic!("seal: {e}"));

    let up: Vec<u32> = (1..=100).collect();
    let down: Vec<u32> = up.iter().rev().copied().collect();
    // One new group behind all rows, then an old one: what a batch with a new name gives.
    for groups in [up, down, vec![100, 10], vec![50, 10, 90, 50, 5, 20]] {
        let keys: Vec<Bytes> = groups.iter().map(|g| key(*g, b"k")).collect();
        let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
        let found = (handle.multi_get(&refs, EpochId(1)).await).unwrap_or_else(|e| panic!("{e}"));
        let want: Vec<Option<Bytes>> = (groups.iter())
            .map(|g| (g % 10 == 0 && *g <= 90).then(|| value(*g)))
            .collect();
        assert_eq!(found, want, "key groups {groups:?}");
    }
}

#[tokio::test]
async fn memory_finds_rows_in_any_order() {
    finds_every_row(Arc::new(MemoryBackend::new())).await;
}

#[cfg(feature = "native")]
#[tokio::test]
async fn native_finds_rows_in_any_order() {
    finds_every_row(native()).await;
}

#[cfg(feature = "slatedb")]
#[tokio::test(flavor = "multi_thread")]
async fn slatedb_finds_rows_in_any_order() {
    finds_every_row(slatedb()).await;
}
