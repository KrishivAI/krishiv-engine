// SPDX-License-Identifier: Apache-2.0

use futures::TryStreamExt as _;
use krishiv_types::stream::EpochId;

use super::*;
use crate::backend::{StateBackend as _, StateHandle};
use crate::key::KeyRef;
use crate::native::NativeBackend;
use crate::native::files::StateFiles;
use crate::native::seal::tests::{force_spill, get, k, open, setup, v};

async fn names(files: &Arc<dyn StateFiles>) -> BTreeSet<Arc<str>> {
    let listed: Vec<_> = files.list("state").try_collect().await.unwrap();
    listed.into_iter().map(|f| f.name).collect()
}

async fn seal(backend: &NativeBackend, handles: &mut [Box<dyn StateHandle>], epoch: u64) {
    let mut given = Vec::new();
    for h in handles {
        given.push(h.commit_epoch(EpochId(epoch)).await.unwrap());
    }
    backend.seal(EpochId(epoch), given).await.unwrap();
}

/// Releases and waits for the deletes.
async fn release_and_wait(
    backend: &NativeBackend,
    handles: &mut [Box<dyn StateHandle>],
    through: u64,
) {
    for h in handles {
        h.release(EpochId(through)).await;
    }
    delete_doomed(&backend.shared().unwrap()).await;
}

/// The files that the kept manifests and the last sealed state name.
fn needed(backend: &NativeBackend) -> BTreeSet<Arc<str>> {
    let shared = backend.shared().unwrap();
    let inner = lock(&shared.inner);
    let mut needed: BTreeSet<_> = inner
        .base
        .files
        .iter()
        .map(|f| Arc::clone(&f.name))
        .collect();
    for kept in &inner.manifests {
        needed.insert(shared.dir.manifest(kept.epoch));
        needed.extend(kept.files.iter().map(|f| Arc::clone(&f.name)));
    }
    needed
}

#[tokio::test]
async fn released_manifests_go_and_the_last_four_epochs_stay_readable() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    for epoch in 1..=8 {
        // Every epoch deletes what the one before wrote, so that files leave the state.
        let range = (k(0, "a"), k(0, "b"));
        handles[0].delete_range(KeyRef(&range.0), KeyRef(&range.1));
        handles[0].put(k(0, "a"), v(&epoch.to_string()));
        seal(&backend, &mut handles, epoch).await;
        if epoch > 1 {
            release_and_wait(&backend, &mut handles, epoch - 1).await;
        }
        let there = names(&files).await;
        assert!(needed(&backend).is_subset(&there), "epoch {epoch}");
        for old in epoch.saturating_sub(3).max(1)..=epoch {
            let read = get(&*handles[0], &k(0, "a"), old).await;
            assert_eq!(read, Some(v(&old.to_string())), "{old} at {epoch}");
        }
    }
    let manifests = |names: &BTreeSet<Arc<str>>| {
        (names.iter())
            .filter(|n| StoreDir::parse(n, "m").is_some())
            .count()
    };
    let there = names(&files).await;
    assert_eq!(manifests(&there), 1, "{there:?}");
    // One file for each readable epoch at most: the older ones are deleted.
    assert!(there.len() <= 5, "{there:?}");
}

#[tokio::test]
async fn the_handle_furthest_behind_decides() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await, open(&backend, 4..8).await];
    for epoch in 1..=4 {
        handles[0].put(k(0, "a"), v(&epoch.to_string()));
        seal(&backend, &mut handles, epoch).await;
    }
    let before = names(&files).await;
    release_and_wait(&backend, &mut handles[..1], 3).await;
    assert_eq!(names(&files).await, before);
    release_and_wait(&backend, &mut handles[1..], 1).await;
    let gone: Vec<_> = before.difference(&names(&files).await).cloned().collect();
    assert_eq!(gone, [backend.shared().unwrap().dir.manifest(EpochId(1))]);
    // A closed handle holds nothing back. A release that says less than the last one changes nothing.
    let [first, second] = handles;
    drop(second);
    let mut handles = [first];
    release_and_wait(&backend, &mut handles, 2).await;
    assert_eq!(names(&files).await.len() + 1, before.len());
    release_and_wait(&backend, &mut handles, 4).await;
    assert_eq!(names(&files).await.len() + 3, before.len());
}

#[tokio::test]
async fn the_background_task_deletes_too() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    for epoch in 1..=3 {
        handles[0].put(k(0, "a"), v("1"));
        seal(&backend, &mut handles, epoch).await;
    }
    let before = names(&files).await.len();
    handles[0].release(EpochId(2)).await;
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(names(&files).await.len(), before - 2);
}

#[tokio::test]
async fn a_spill_that_no_manifest_took_is_deleted() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    seal(&backend, &mut handles, 1).await;
    handles[0].put(k(0, "a"), v("1"));
    force_spill(&backend).await;
    let spilled: Vec<_> = (names(&files).await.into_iter())
        .filter(|n| StoreDir::parse(n, "f").is_some())
        .collect();
    assert_eq!(spilled.len(), 1);
    // Open and unsealed: in use.
    release_and_wait(&backend, &mut handles, 1).await;
    assert!(names(&files).await.contains(&spilled[0]));
    // Deleted again before the seal, so the manifest does not take it.
    handles[0].delete_range(KeyRef(&k(0, "a")), KeyRef(&k(0, "b")));
    for epoch in 2..=6 {
        seal(&backend, &mut handles, epoch).await;
        release_and_wait(&backend, &mut handles, epoch - 1).await;
    }
    assert!(!names(&files).await.contains(&spilled[0]));

    // One that a manifest took stays, although nobody holds the spill any more.
    handles[0].put(k(0, "a"), v("2"));
    force_spill(&backend).await;
    for epoch in 7..=12 {
        seal(&backend, &mut handles, epoch).await;
        release_and_wait(&backend, &mut handles, epoch - 1).await;
    }
    assert_eq!(get(&*handles[0], &k(0, "a"), 12).await, Some(v("2")));
}
