// SPDX-License-Identifier: Apache-2.0
//! Tests of [`recorded_store`] over logs that a run wrote.

use krishiv_state::StateSnapshot;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_root::CheckpointRoot;
use crate::log_entry::{EntryBody, EntryHeader, StartBody};
use crate::manifest::tests::sample;

const W: crate::checkpoint_file::WriterId = crate::checkpoint_file::WriterId([7; 16]);

/// A manifest at `epoch` whose snapshots are of `stores`, in turn; no state without any.
fn manifest(epoch: u64, stores: &[&str]) -> Manifest {
    let mut m = sample();
    m.epoch = krishiv_types::stream::EpochId(epoch);
    m.generation = 0;
    if stores.is_empty() {
        m.state.clear();
    }
    for (s, store) in m.state.values_mut().flatten().zip(stores.iter().cycle()) {
        *s = StateSnapshot::new(
            s.namespace.clone(),
            s.groups.clone(),
            s.epoch,
            store,
            1,
            b"h",
        );
    }
    m
}

/// A log of generation 0 with `manifests` at the slots from 1, and its store.
async fn ran(manifests: Vec<Manifest>) -> (Arc<InMemory>, CheckpointLog) {
    let store = Arc::new(InMemory::new());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let log = CheckpointLog::new(root, W);
    let mut last = EntryHeader::start(None, None, 0);
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: crate::checkpoint_level::CHECKPOINT_LEVEL,
    });
    assert!(log.create_entry(0, &last, &body).await.unwrap());
    for (slot, m) in (1..).zip(manifests) {
        last = EntryHeader::checkpoint(&last, None, 0, m.epoch);
        let body = EntryBody::Checkpoint(Box::new(m));
        assert!(log.create_entry(slot, &last, &body).await.unwrap());
    }
    (store, log)
}

/// Writes over the entry at `slot` so that it no longer reads.
async fn damage(store: &InMemory, slot: u64) {
    let path = Path::from(format!("q/{}", entry_path(slot)));
    store
        .put(&path, PutPayload::from_static(b"x"))
        .await
        .unwrap();
}

fn found(store: &str, slot: u64) -> Option<RecordedStore> {
    Some(RecordedStore {
        store: store.into(),
        checkpoint: entry_path(slot),
    })
}

#[tokio::test]
async fn a_location_without_a_checkpoint_has_no_store() {
    let empty = CheckpointLog::new(
        CheckpointRoot::new(Arc::new(InMemory::new()) as _, Path::from("q")),
        W,
    );
    assert_eq!(recorded_store(&empty).await.unwrap(), None);
    // A first run that died before its first checkpoint.
    let (_, log) = ran(vec![]).await;
    assert_eq!(recorded_store(&log).await.unwrap(), None);
}

#[tokio::test]
async fn the_newest_checkpoint_says_the_store_and_nothing_is_written() {
    let (_, log) = ran(vec![manifest(1, &["slatedb"]), manifest(2, &["native"])]).await;
    let before = log.slots(None).await.unwrap();
    assert_eq!(recorded_store(&log).await.unwrap(), found("native", 2));
    assert_eq!(log.slots(None).await.unwrap(), before);
    assert_eq!(log.newest_generation().await.unwrap(), None);
}

/// Otherwise damage of the newest checkpoint would let the setting change the store.
#[tokio::test]
async fn a_checkpoint_that_does_not_read_leaves_the_answer_to_the_one_below() {
    let (store, log) = ran(vec![manifest(1, &["native"]), manifest(2, &["native"])]).await;
    damage(&store, 2).await;
    assert_eq!(recorded_store(&log).await.unwrap(), found("native", 1));
    damage(&store, 1).await;
    assert_eq!(recorded_store(&log).await.unwrap(), None);
}

#[tokio::test]
async fn a_checkpoint_of_a_query_without_state_has_no_store() {
    let (_, log) = ran(vec![manifest(1, &[])]).await;
    assert_eq!(recorded_store(&log).await.unwrap(), None);
}

#[test]
fn a_name_counts_only_when_its_snapshot_is_whole() {
    let mut m = manifest(1, &["native"]);
    let damaged = |s: &mut StateSnapshot| s.backend = "slatedb".into();
    if let Some(first) = m.state.values_mut().flatten().next() {
        damaged(first);
    }
    assert_eq!(named(&m, "c").unwrap(), Named::Store("native".into()));
    m.state.values_mut().flatten().for_each(damaged);
    assert_eq!(named(&m, "c").unwrap(), Named::Damaged);
}

#[test]
fn two_stores_in_one_checkpoint_are_an_error() {
    let m = manifest(1, &["slatedb", "native"]);
    let e = named(&m, "log/1.json").err().map(|e| e.to_string());
    let e = e.unwrap_or_default();
    assert!(
        e.contains("log/1.json") && e.contains("two state stores"),
        "{e}"
    );
}
