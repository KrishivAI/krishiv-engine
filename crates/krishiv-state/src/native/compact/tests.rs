// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use bytes::Bytes;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::EpochId;

use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::key::KeyRef;
use crate::native::release::delete_doomed;
use crate::native::seal::tests::{SLOTS, all, count, get, k, key, ns, open, process, setup, v};
use crate::native::{NativeBackend, NativeOptions};
use crate::snapshot::{Restore, StateSnapshot};

async fn seal(backend: &NativeBackend, h: &mut dyn StateHandle, epoch: u64) -> Vec<StateSnapshot> {
    let given = h.commit_epoch(EpochId(epoch)).await.unwrap();
    backend.seal(EpochId(epoch), vec![given]).await.unwrap()
}

async fn restore(
    backend: &NativeBackend,
    epoch: u64,
    snapshots: &[StateSnapshot],
) -> Box<dyn StateHandle> {
    let from = Restore {
        epoch: EpochId(epoch),
        snapshots,
    };
    let slots = StateSlots::new(SLOTS, []);
    (backend.open(&ns(1), 2, 0..4, &slots, Some(from)).await).unwrap()
}

/// Waits until no merge runs.
async fn finished(shared: &Arc<Shared>) {
    let mut changed = shared.subscribe();
    while lock(&shared.inner).merges.running() > 0 {
        changed.changed().await.unwrap();
    }
}

/// Epochs 1 to 8, each with a row of its own and the row `same`. The last seal has picked a merge of all of them.
async fn eight(backend: &NativeBackend) -> (Box<dyn StateHandle>, Arc<Shared>) {
    let mut h = open(backend, 0..4).await;
    for epoch in 1..=8 {
        h.put(k(0, &format!("k{epoch}")), v("old"));
        h.put(k(1, "same"), v(&epoch.to_string()));
        seal(backend, &mut *h, epoch).await;
    }
    let shared = backend.shared().unwrap();
    assert_eq!(lock(&shared.inner).merges.running(), 1);
    (h, shared)
}

fn levels(shared: &Shared) -> Vec<u8> {
    let inner = lock(&shared.inner);
    inner.base.files.iter().map(|f| f.level).collect()
}

#[tokio::test]
async fn many_epochs_stay_few_files_with_the_right_rows() {
    let (backend, files) = setup();
    let mut h = open(&backend, 0..4).await;
    let mut model = BTreeMap::<Bytes, Bytes>::new();
    let mut last = Vec::new();
    let mut seed = 7_u64;
    let mut random = |n: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) % n
    };
    for epoch in 1..=200 {
        for i in 0..20 {
            let group = u32::try_from(random(4)).unwrap();
            let slot = SLOTS[usize::try_from(random(2)).unwrap()];
            let at = key(group, slot, &format!("{:03}", random(300)));
            match random(8) {
                0 | 1 => {
                    h.delete(at.clone());
                    model.remove(&at);
                }
                2 => {
                    let to = key(group, slot, &format!("{:03}", random(300)));
                    if at < to {
                        h.delete_range(KeyRef(&at), KeyRef(&to));
                        model.retain(|k, _| *k < at || *k >= to);
                    }
                }
                _ => {
                    let value = v(&format!("{epoch}-{i}"));
                    h.put(at.clone(), value.clone());
                    model.insert(at, value);
                }
            }
        }
        last = seal(&backend, &mut *h, epoch).await;
        h.release(EpochId(epoch - 1)).await;
        // Files in memory answer at once, so a seal hardly lets a merge run. After every other seal the merge ends
        // first, as it does where epochs take time; the rest overlap the seals after them.
        if random(2) == 0 {
            finished(&backend.shared().unwrap()).await;
        }
        if epoch % 5 == 0 {
            let want: Vec<_> = model.clone().into_iter().collect();
            assert_eq!(all(&*h, 0..4, epoch).await, want, "epoch {epoch}");
        }
    }
    let shared = backend.shared().unwrap();
    finished(&shared).await;
    let levels = levels(&shared);
    assert!(levels.len() < 40, "{levels:?}");
    assert!(levels.iter().any(|l| *l > 1), "{levels:?}");
    // What merges replaced is deleted: a few manifests, their files, and what the last merge wrote are left.
    delete_doomed(&shared).await;
    assert!(count(&files).await < 60, "{}", count(&files).await);
    drop(h);
    let h = restore(&process(&files), 200, &last).await;
    let want: Vec<_> = model.into_iter().collect();
    assert_eq!(all(&*h, 0..4, 200).await, want);
}

#[tokio::test]
async fn rows_deleted_during_a_merge_stay_deleted() {
    let (backend, files) = setup();
    // The merge is picked, with the cuts of its version, and waits.
    let slots = RUNNING.acquire_many(2).await.unwrap();
    let (mut h, shared) = eight(&backend).await;
    // Hides seven of the eight rows, and all of `same`.
    h.delete_range(KeyRef(&k(0, "k1")), KeyRef(&k(0, "k8")));
    h.delete_range(KeyRef(&k(1, "a")), KeyRef(&k(1, "z")));
    seal(&backend, &mut *h, 9).await;
    let inputs = levels(&shared);
    assert_eq!(
        inputs, [0; 8],
        "the inputs stay, also those that are hidden"
    );
    drop(slots);
    finished(&shared).await;
    let want = [(k(0, "k8"), v("old"))];
    assert_eq!(all(&*h, 0..4, 9).await, want);

    h.put(k(2, "new"), v("10"));
    let last = seal(&backend, &mut *h, 10).await;
    assert_eq!(levels(&shared), [0, 1], "the output is in");
    let want = [(k(0, "k8"), v("old")), (k(2, "new"), v("10"))];
    assert_eq!(all(&*h, 0..4, 10).await, want);
    assert_eq!(get(&*h, &k(1, "same"), 8).await, Some(v("8")));
    drop(h);
    let h = restore(&process(&files), 10, &last).await;
    assert_eq!(all(&*h, 0..4, 10).await, want);
}

#[tokio::test]
async fn a_merge_that_fails_is_given_up_and_tried_again_after_the_next_seal() {
    let (_, files) = setup();
    // Nothing is cached, so the merge reads the storage.
    let options = NativeOptions {
        cache_bytes: 0,
        ..NativeOptions::default()
    };
    let pool = TreePool::new(&MemoryConfig::default());
    let backend = NativeBackend::new(Arc::clone(&files), pool, options).unwrap();
    let slots = RUNNING.acquire_many(2).await.unwrap();
    let (mut h, shared) = eight(&backend).await;
    let input = Arc::clone(&lock(&shared.inner).base.files[3].name);
    let size = files.size(&input).await.unwrap();
    let bytes = files.read(&input, 0..size).await.unwrap();
    files.delete(&input).await.unwrap();
    drop(slots);
    finished(&shared).await;
    assert!(lock(&shared.inner).merges.failed.is_some());
    files.create(&input, vec![bytes]).await.unwrap();

    h.put(k(2, "new"), v("9"));
    seal(&backend, &mut *h, 9).await;
    finished(&shared).await;
    h.put(k(2, "new"), v("10"));
    seal(&backend, &mut *h, 10).await;
    let after = levels(&shared);
    assert!(after.contains(&1) && after.len() < 9, "{after:?}");
    assert_eq!(all(&*h, 0..4, 10).await.len(), 10);
    delete_doomed(&shared).await;
    let kept: usize = lock(&shared.doomed).len();
    assert_eq!(kept, 0, "the files of the failed tries are gone");
}

#[tokio::test]
async fn an_output_is_thrown_away_if_more_of_an_input_counts_by_then() {
    let (backend, _) = setup();
    let (_h, shared) = eight(&backend).await;
    finished(&shared).await;
    let mut inner = lock(&shared.inner);
    let mut version = Version::clone(&inner.base);
    version.files[2] = Arc::new(FileEntry {
        valid: crate::native::types::Valid::Slots(Arc::from([])),
        ..FileEntry::clone(&version.files[2])
    });
    let before: Vec<_> = version.files.iter().map(|f| Arc::clone(&f.name)).collect();
    let taken = inner.merges.take(&mut version);
    drop(inner);
    let after: Vec<_> = version.files.iter().map(|f| Arc::clone(&f.name)).collect();
    assert_eq!(before, after);
    taken.keep(&after.iter().collect());
    assert!(!lock(&shared.doomed).is_empty(), "the output is given up");
}

#[tokio::test]
async fn a_seal_waits_while_level_0_is_full() {
    let (backend, _) = setup();
    let slots = RUNNING.acquire_many(2).await.unwrap();
    let (mut h, shared) = eight(&backend).await;
    for epoch in 9..=65 {
        h.put(k(0, &format!("k{epoch}")), v("old"));
        seal(&backend, &mut *h, epoch).await;
    }
    assert_eq!(levels(&shared).len(), 65);
    h.put(k(0, "k66"), v("old"));
    let given = h.commit_epoch(EpochId(66)).await.unwrap();
    let mut sealing = backend.seal(EpochId(66), vec![given]);
    for _ in 0..20 {
        assert!(futures::poll!(&mut sealing).is_pending());
        tokio::task::yield_now().await;
    }
    drop(slots);
    sealing.await.unwrap();
    assert!(levels(&shared).len() < 65);
    assert_eq!(all(&*h, 0..4, 66).await.len(), 67);
}

#[tokio::test]
async fn the_end_of_all_handles_ends_the_merges() {
    let (backend, _) = setup();
    let _slots = RUNNING.acquire_many(2).await.unwrap();
    let (h, shared) = eight(&backend).await;
    drop(h);
    assert_eq!(lock(&shared.inner).merges.running(), 0);
}

/// The merge that the seal waits for ends with the last handle, so the seal has to start it again.
#[tokio::test]
async fn a_waiting_seal_goes_on_after_the_end_of_all_handles() {
    let (backend, files) = setup();
    let slots = RUNNING.acquire_many(2).await.unwrap();
    let (mut h, shared) = eight(&backend).await;
    for epoch in 9..=65 {
        h.put(k(0, &format!("k{epoch}")), v("old"));
        seal(&backend, &mut *h, epoch).await;
    }
    h.put(k(0, "k66"), v("old"));
    let given = h.commit_epoch(EpochId(66)).await.unwrap();
    let mut sealing = backend.seal(EpochId(66), vec![given]);
    for _ in 0..20 {
        assert!(futures::poll!(&mut sealing).is_pending());
        tokio::task::yield_now().await;
    }
    drop(h);
    drop(slots);
    let sealed = tokio::time::timeout(std::time::Duration::from_secs(60), sealing).await;
    let sealed = sealed.expect("the seal waits for nobody").unwrap();
    assert_eq!(
        lock(&shared.inner).merges.running(),
        0,
        "nobody would use it"
    );

    let h = restore(&process(&files), 66, &sealed).await;
    assert_eq!(all(&*h, 0..4, 66).await.len(), 67);
}
