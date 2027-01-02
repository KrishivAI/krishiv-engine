// SPDX-License-Identifier: Apache-2.0

use std::time::SystemTime;

use krishiv_types::stream::EpochId;

use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::native::NativeBackend;
use crate::native::seal::tests::{SLOTS, get, k, ns, open, process, setup, v};
use crate::snapshot::Restore;

async fn names(files: &Arc<dyn StateFiles>) -> BTreeSet<Arc<str>> {
    let listed: Vec<_> = files.list("state").try_collect().await.unwrap();
    listed.into_iter().map(|f| f.name).collect()
}

async fn seal(backend: &NativeBackend, h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    let given = h.commit_epoch(EpochId(epoch)).await.unwrap();
    (backend.seal(EpochId(epoch), vec![given]).await)
        .unwrap()
        .remove(0)
}

async fn restore(
    backend: &NativeBackend,
    generation: u32,
    from: &StateSnapshot,
) -> Box<dyn StateHandle> {
    let restore = Restore {
        epoch: from.epoch,
        snapshots: std::slice::from_ref(from),
    };
    let slots = StateSlots::new(SLOTS, []);
    (backend
        .open(&ns(1), generation, 0..4, &slots, Some(restore))
        .await)
        .unwrap()
}

#[tokio::test]
async fn it_deletes_what_only_older_generations_knew() {
    let (first, files) = setup();
    let mut h = open(&first, 0..4).await;
    h.put(k(0, "a"), v("1"));
    seal(&first, &mut *h, 1).await;
    h.put(k(0, "b"), v("2"));
    let kept = seal(&first, &mut *h, 2).await;
    h.put(k(0, "c"), v("3"));
    seal(&first, &mut *h, 3).await;
    files
        .create("state/shared/note", vec!["x".into()])
        .await
        .unwrap();
    files
        .create("state/7/other", vec!["x".into()])
        .await
        .unwrap();

    let next = process(&files);
    let mut h = restore(&next, 2, &kept).await;
    let last = seal(&next, &mut *h, 3).await;
    // Both retained: two manifests of the first generation and the file of epoch 3 go.
    let report = next.sweep(2, &[kept.clone(), last.clone()]).await.unwrap();
    assert_eq!(
        (report.files_deleted, report.files_pinned, report.failed),
        (3, 0, 0)
    );
    assert_eq!(names(&files).await.len(), 2 + 2 + 2);
    // Only the newest: its files of the first generation stay, and so does everything that is not the store's.
    let report = next.sweep(2, std::slice::from_ref(&last)).await.unwrap();
    assert_eq!((report.files_deleted, report.failed), (1, 0));
    assert_eq!(names(&files).await.len(), 1 + 2 + 2);
    assert_eq!(get(&*h, &k(0, "a"), 2).await, Some(v("1")));
    assert_eq!(get(&*h, &k(0, "c"), 3).await, None);
    let third = process(&files);
    let h = restore(&third, 3, &last).await;
    assert_eq!(get(&*h, &k(0, "b"), 3).await, Some(v("2")));
}

#[tokio::test]
async fn a_retained_manifest_that_is_gone_stops_it() {
    let (first, files) = setup();
    let mut h = open(&first, 0..4).await;
    h.put(k(0, "a"), v("1"));
    let one = seal(&first, &mut *h, 1).await;
    h.put(k(0, "a"), v("2"));
    let two = seal(&first, &mut *h, 2).await;
    let Target::Sealed(at) = handle::target(&one).unwrap() else {
        panic!("{one:?}")
    };
    files.delete(&at.name).await.unwrap();
    let before = names(&files).await;
    let next = process(&files);
    assert!(next.sweep(2, &[one, two]).await.is_err());
    assert_eq!(names(&files).await, before);
}

/// Retention of one checkpoint: the last four epochs stay readable for the operators, over a restart too.
#[tokio::test]
async fn files_that_a_reader_needs_stay() {
    let (first, files) = setup();
    let mut h = open(&first, 0..4).await;
    h.put(k(0, "a"), v("1"));
    let from = seal(&first, &mut *h, 1).await;
    drop((h, first));
    let next = process(&files);
    let mut h = restore(&next, 2, &from).await;
    let mut last = from;
    for epoch in 2..=6 {
        let (a, b) = (k(0, "a"), k(0, "b"));
        h.delete_range(crate::key::KeyRef(&a), crate::key::KeyRef(&b));
        h.put(a.clone(), v(&epoch.to_string()));
        last = seal(&next, &mut *h, epoch).await;
        h.release(EpochId(epoch - 1)).await;
        next.sweep(2, std::slice::from_ref(&last)).await.unwrap();
        for old in epoch.saturating_sub(3).max(1)..=epoch {
            let read = get(&*h, &a, old).await;
            assert_eq!(read, Some(v(&old.to_string())), "{old} at {epoch}");
        }
    }
    let report = next.sweep(2, std::slice::from_ref(&last)).await.unwrap();
    assert_eq!(report.files_pinned, 0);
    let old = |n: &Arc<str>| StoreDir::parse(n, "f").is_some_and(|(d, _)| d.generation == 1);
    assert!(!names(&files).await.iter().any(old));
}

#[test]
fn only_old_staging_files_of_older_generations_go() {
    let uuid = "00000000-0000-0000-0000-000000000001";
    let now = SystemTime::now();
    let old = now - 2 * STAGING_AGE;
    let go = |generation: u32, changed| {
        let name = format!("{SHARED_DIR}/g{generation}-{uuid}/f/7#1");
        staging_doomed(3, &name, changed)
    };
    assert!(go(2, old));
    assert!(!go(2, now));
    assert!(!go(3, old));
    assert!(!staging_doomed(3, "state/7/g1-x/f/7#1", old));
}
