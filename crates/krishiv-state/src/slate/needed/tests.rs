// SPDX-License-Identifier: Apache-2.0
//! Tests of the needed set: a chain of clones, and an ancestor whose manifests are lost.

use std::sync::Arc;

use bytes::Bytes;
use futures::stream::TryStreamExt as _;
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::super::handle_bytes::SlateHandle;
use super::super::{SlateDbOptions, StateStore};
use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::key::{StateSlot, encode_key};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId, StateSnapshot};
use crate::verify::VerifyDepth;

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

/// Three instances, each a clone of the one before, with the snapshot that each of them took. There is one file for
/// each of them, too few for a compaction.
struct Chain {
    store: Arc<InMemory>,
    backend: SlateDbBackend,
    paths: Vec<Path>,
    snapshots: Vec<StateSnapshot>,
    handles: Vec<Box<dyn StateHandle>>,
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

impl Chain {
    async fn new() -> Self {
        let store = Arc::new(InMemory::new());
        let backend = SlateDbBackend::new(
            StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>),
            Path::from("q1"),
            &SlateDbOptions::default(),
        );
        let ns = ns();
        let group = KeyGroup::new(1).unwrap_or_else(|| unreachable!());
        let mut chain = Self {
            store,
            backend,
            paths: Vec::new(),
            snapshots: Vec::new(),
            handles: Vec::new(),
        };
        for n in 1..4_u32 {
            let from = chain.snapshots.last().map_or(&[][..], std::slice::from_ref);
            let mut h = chain
                .backend
                .open(
                    &ns,
                    n,
                    0..16,
                    &StateSlots::new([S], []),
                    Restore::for_tests(from),
                )
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            let key = encode_key(group, S, format!("k{n}").as_bytes());
            h.put(key, Bytes::from_static(b"v"));
            let snapshot = h
                .commit_epoch(EpochId(u64::from(n)))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            let handle =
                SlateHandle::decode(&snapshot.handle).unwrap_or_else(|| panic!("no handle"));
            let path = chain.backend.full(&Path::from(handle.path.as_str()));
            chain.paths.push(path);
            chain.snapshots.push(snapshot);
            chain.handles.push(h);
        }
        chain
    }

    /// What the newest manifest of instance `n` needs.
    async fn needed_by(&self, n: usize) -> Needed {
        let manifest = self
            .backend
            .read_manifest(&self.paths[n], None)
            .await
            .unwrap_or_else(|e| panic!("{e:?}"));
        let mut needed = Needed::default();
        needed
            .add(&self.paths[n], &manifest)
            .unwrap_or_else(|e| panic!("{e}"));
        needed
    }

    fn pins<'a>(&self, needed: &'a Needed, n: usize) -> &'a [Pin] {
        needed
            .pins(&self.paths[n])
            .unwrap_or_else(|| panic!("instance {n} is not needed"))
    }

    async fn check(&self, needed: &Needed, n: usize) -> Result<(), String> {
        let pins = self.pins(needed, n);
        self.backend.check_pins(&self.paths[n], pins).await
    }

    /// A fourth instance, cloned from `snapshot`.
    async fn restore(
        &self,
        snapshot: &StateSnapshot,
    ) -> crate::backend::Result<Box<dyn StateHandle>> {
        let from = Restore::for_tests(std::slice::from_ref(snapshot));
        let slots = StateSlots::new([S], []);
        self.backend.open(&ns(), 4, 0..16, &slots, from).await
    }

    /// Every object of the store.
    async fn objects(&self) -> Vec<Path> {
        let listed = self.store.list(None).map_ok(|object| object.location);
        let mut found: Vec<Path> = listed.try_collect().await.unwrap_or_else(|e| panic!("{e}"));
        found.sort();
        found
    }

    /// The manifest files of instance `n`, oldest first.
    async fn manifests(&self, n: usize) -> Vec<Path> {
        let dir = self.paths[n].clone().join("manifest");
        let mut found: Vec<Path> = self
            .store
            .list(Some(&dir))
            .map_ok(|object| object.location)
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        found.retain(|path| path.as_ref().ends_with(".manifest"));
        found.sort();
        found
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_manifest_names_the_whole_chain() {
    let chain = Chain::new().await;
    let needed = chain.needed_by(2).await;
    assert_eq!(chain.pins(&needed, 2), []);
    for n in [0, 1] {
        let pins = chain.pins(&needed, n);
        assert_eq!(pins.len(), 1, "instance {n}");
        assert_eq!(pins[0].reader, chain.paths[2].to_string());
        assert_eq!(chain.check(&needed, n).await, Ok(()), "instance {n}");
    }
    // The first instance needs none of the later ones.
    let needed = chain.needed_by(0).await;
    assert!(needed.pins(&chain.paths[1]).is_none());
    assert!(needed.pins(&chain.paths[2]).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn two_manifests_of_one_instance_expect_one_pin() {
    let chain = Chain::new().await;
    let mut needed = chain.needed_by(2).await;
    let before = chain.pins(&needed, 0).to_vec();
    let again = chain
        .backend
        .read_manifest(&chain.paths[2], None)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(needed.add(&chain.paths[2], &again), Ok(()));
    assert_eq!(chain.pins(&needed, 0), before);
    // Its parent has a pin of its own in the first instance.
    let parent = chain
        .backend
        .read_manifest(&chain.paths[1], None)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(needed.add(&chain.paths[1], &parent), Ok(()));
    assert_eq!(chain.pins(&needed, 0).len(), 2);
    assert_eq!(chain.check(&needed, 0).await, Ok(()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_that_is_gone_is_found() {
    let chain = Chain::new().await;
    let needed = chain.needed_by(2).await;
    let id = chain.pins(&needed, 0)[0].id;
    chain
        .backend
        .admin(chain.paths[0].clone())
        .delete_checkpoint(id)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let found = chain.check(&needed, 0).await;
    assert!(found.is_err_and(|e| e.contains("is missing")));
    assert_eq!(chain.check(&needed, 1).await, Ok(()));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ancestor_without_its_newest_manifests_stays_needed_and_fails_the_check() {
    let chain = Chain::new().await;
    let needed = chain.needed_by(2).await;
    // From the newest down: first the one that holds the pin, at the end the last one.
    for manifest in chain.manifests(0).await.iter().rev() {
        chain
            .store
            .delete(manifest)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(chain.check(&needed, 0).await.is_err(), "without {manifest}");
        assert!(needed.pins(&chain.paths[0]).is_some());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_that_keeps_a_manifest_without_the_files_is_found() {
    let chain = Chain::new().await;
    let mut needed = chain.needed_by(2).await;
    // The pin in the first instance, with a file that belongs to the second.
    let foreign = chain.pins(&needed, 1)[0].files.clone();
    let pins = needed
        .instances
        .get_mut(chain.paths[0].as_ref())
        .unwrap_or_else(|| panic!("not needed"));
    pins[0].files.extend(foreign);
    let found = chain.check(&needed, 0).await;
    assert!(found.is_err_and(|e| e.contains("does not name file")));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_pin_in_an_ancestor_a_restore_is_refused_and_writes_nothing() {
    for ancestor in [0, 1] {
        let chain = Chain::new().await;
        let needed = chain.needed_by(2).await;
        let id = chain.pins(&needed, ancestor)[0].id;
        let last = &chain.snapshots[2];
        for depth in [VerifyDepth::Structure, VerifyDepth::Full] {
            assert!(chain.backend.verify(last, depth).await.is_ok());
        }
        chain
            .backend
            .admin(chain.paths[ancestor].clone())
            .delete_checkpoint(id)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        for depth in [VerifyDepth::Structure, VerifyDepth::Full] {
            let found = chain.backend.verify(last, depth).await;
            assert!(
                matches!(&found, Err(VerifyError::Missing { file }) if file.contains(&id.to_string())),
                "{found:?}"
            );
        }
        let before = chain.objects().await;
        let opened = chain.restore(last).await;
        let e = opened
            .err()
            .unwrap_or_else(|| panic!("opened without the pin in {ancestor}"));
        assert!(e.to_string().contains(&id.to_string()), "{e}");
        assert_eq!(chain.objects().await, before);
        // The instance before does not need that pin: a start can fall back to it.
        let older = &chain.snapshots[1];
        assert!(chain.backend.verify(older, VerifyDepth::Full).await.is_ok());
        assert!(chain.restore(older).await.is_ok());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_manifest_of_another_instance_is_told_by_its_pins() {
    let chain = Chain::new().await;
    // A second clone of the first instance, which nothing needs.
    let sibling = chain
        .restore(&chain.snapshots[0])
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    drop(sibling);
    let (_, unneeded) = chain
        .backend
        .instances()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .into_iter()
        .find(|(generation, _)| *generation == 4)
        .unwrap_or_else(|| panic!("no second clone"));
    let newest = async |path: &Path| {
        let read = chain.backend.read_manifest(path, None).await;
        read.unwrap_or_else(|e| panic!("{e:?}"))
    };
    let needed = chain.needed_by(1).await;
    let own = newest(&chain.backend.full(&unneeded)).await;
    assert_eq!(own.external_dbs().len(), 1);
    assert_eq!(needed.foreign_pin(&own), None);
    let of_the_needed_one = newest(&chain.paths[1]).await;
    assert_eq!(
        needed.foreign_pin(&of_the_needed_one),
        Some(chain.pins(&needed, 0)[0].id)
    );
}
