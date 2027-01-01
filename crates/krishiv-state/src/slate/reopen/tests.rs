// SPDX-License-Identifier: Apache-2.0
//! Going on in place: when a restore reuses the instance, when it clones instead, and what a close says.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use krishiv_types::stream::QueryId;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::super::{SlateDbOptions, StateStore};
use super::*;
use crate::backend::{StateBackend as _, StateHandle};
use crate::key::{KeyRef, StateSlot, encode_key};
use crate::snapshot::{KeyGroup, Restore, StateOperatorId};

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

fn key(group: u32, k: &str) -> Bytes {
    encode_key(
        KeyGroup::new(group).unwrap_or_else(|| unreachable!()),
        S,
        k.as_bytes(),
    )
}

fn over(store: &Arc<dyn ObjectStore>, root: &str) -> SlateDbBackend {
    SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(store)),
        Path::from(root),
        &SlateDbOptions::default(),
    )
}

fn backend() -> SlateDbBackend {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    over(&store, "q1")
}

async fn open(
    b: &SlateDbBackend,
    generation: u32,
    groups: Range<u32>,
    from: Option<Restore<'_>>,
) -> Box<dyn StateHandle> {
    b.open(&ns(), generation, groups, &slots(), from)
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// Opens all 16 groups in place at `from`.
async fn go_on(b: &SlateDbBackend, generation: u32, from: &StateSnapshot) -> Box<dyn StateHandle> {
    let from = std::slice::from_ref(from);
    open(b, generation, 0..16, Restore::in_place_for_tests(from)).await
}

async fn commit(h: &mut Box<dyn StateHandle>, epoch: u64, k: &str) -> StateSnapshot {
    h.put(key(1, k), Bytes::from(k.to_owned()));
    idle(h, epoch).await
}

/// A commit without a write.
async fn idle(h: &mut Box<dyn StateHandle>, epoch: u64) -> StateSnapshot {
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// Which of `keys` the handle has at `epoch`.
async fn has(h: &dyn StateHandle, epoch: u64, keys: &[&str]) -> Vec<bool> {
    let keys: Vec<_> = keys.iter().map(|k| key(1, k)).collect();
    let refs: Vec<_> = keys.iter().map(|k| KeyRef(k)).collect();
    h.multi_get(&refs, EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .iter()
        .map(Option::is_some)
        .collect()
}

fn handle_of(snapshot: &StateSnapshot) -> SlateHandle {
    SlateHandle::decode(&snapshot.handle).unwrap_or_else(|| panic!("{snapshot:?}"))
}

/// The generations in the names of all instances, sorted.
async fn generations(b: &SlateDbBackend) -> Vec<u32> {
    let mut all: Vec<_> = b
        .instances()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .into_iter()
        .map(|(g, _)| g)
        .collect();
    all.sort_unstable();
    all
}

#[tokio::test(flavor = "multi_thread")]
async fn restarts_after_a_clean_close_stay_in_one_instance() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let first = commit(&mut h, 1, "a").await;
    let mut last = first.clone();
    for generation in 2..=5_u32 {
        assert_eq!(h.close().await.as_ref(), Some(&last));
        h = go_on(&b, generation, &last).await;
        let epoch = u64::from(generation);
        assert_eq!(has(&*h, epoch - 1, &["a"]).await, [true]);
        last = commit(&mut h, epoch, &format!("k{generation}")).await;
        assert_eq!(handle_of(&last).path, handle_of(&first).path);
        assert_eq!(handle_of(&last).depth, 0, "no clone, no ancestor");
    }
    let all = ["a", "k2", "k3", "k4", "k5"];
    assert_eq!(has(&*h, 5, &all).await, [true; 5]);
    assert_eq!(generations(&b).await, [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reopened_clone_keeps_its_depth() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    drop(h.close().await);
    let from = std::slice::from_ref(&s1);
    let mut h = open(&b, 2, 0..16, Restore::for_tests(from)).await;
    let s2 = commit(&mut h, 2, "b").await;
    assert_eq!(handle_of(&s2).depth, 1);
    drop(h.close().await);
    let mut h = go_on(&b, 3, &s2).await;
    let s3 = commit(&mut h, 3, "c").await;
    assert_eq!(handle_of(&s3).path, handle_of(&s2).path);
    assert_eq!(handle_of(&s3).depth, 1, "the same ancestor, not one more");
    assert_eq!(has(&*h, 3, &["a", "b", "c"]).await, [true; 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn release_also_deletes_the_checkpoints_of_the_runs_before() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    for epoch in 1..=3 {
        commit(&mut h, epoch, "a").await;
    }
    let last = h.close().await.unwrap_or_else(|| panic!("a clean close"));
    let mut h = go_on(&b, 2, &last).await;
    let s4 = commit(&mut h, 4, "b").await;
    h.release(EpochId(3)).await;
    let path = Path::from(handle_of(&s4).path);
    let admin = b.admin(b.full(&path));
    // A release deletes in the background.
    let deleted = async {
        loop {
            let left = admin
                .list_checkpoints(None)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            let left: Vec<_> = left.into_iter().filter_map(|c| c.name).collect();
            if left == ["e4"] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), deleted)
        .await
        .unwrap_or_else(|_| panic!("checkpoints of the run before are left"));
}

/// The instance still holds rows of a range whose deletion is spread over epochs: no run may see them again.
#[tokio::test(flavor = "multi_thread")]
async fn rows_of_an_unfinished_range_delete_stay_hidden() {
    let b = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions {
            range_deletes_per_commit: 1,
            ..SlateDbOptions::default()
        },
    );
    let names = ["a", "b", "c", "d", "e"];
    let mut h = open(&b, 1, 0..16, None).await;
    for k in names {
        h.put(key(1, k), Bytes::from_static(b"old"));
    }
    idle(&mut h, 1).await;
    h.delete_range(KeyRef(&key(1, "")), KeyRef(&key(1, "z")));
    let s2 = idle(&mut h, 2).await;
    assert!(!handle_of(&s2).pending.is_empty(), "rows are left");
    assert_eq!(h.close().await.as_ref(), Some(&s2));

    let mut h = go_on(&b, 2, &s2).await;
    assert_eq!(has(&*h, 2, &names).await, [false; 5]);
    // A new row inside the range stays, whatever later commits still delete.
    let mut last = commit(&mut h, 3, "d").await;
    assert_eq!(handle_of(&last).path, handle_of(&s2).path);
    for epoch in 4..=8 {
        last = idle(&mut h, epoch).await;
    }
    assert_eq!(h.close().await.as_ref(), Some(&last));
    let h = go_on(&b, 3, &last).await;
    let at = handle_of(&last).epoch.0;
    assert_eq!(
        has(&*h, at, &names).await,
        [false, false, false, true, false]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_epoch_reports_the_restored_snapshot_and_the_sweep_keeps_it() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    drop(h.close().await);
    let mut h = go_on(&b, 2, &s1).await;
    assert_eq!(idle(&mut h, 2).await, s1);
    let report = b
        .sweep(2, std::slice::from_ref(&s1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!((report.deleted, report.failed), (0, 0));
    // Still clean: nothing was written, so the next run may go on here as well.
    assert_eq!(h.close().await.as_ref(), Some(&s1));
    let h = go_on(&b, 3, &s1).await;
    assert_eq!(has(&*h, 2, &["a"]).await, [true]);
    assert_eq!(generations(&b).await, [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_after_an_uncommitted_write_is_not_clean() {
    let b = backend();
    for flushed in [false, true] {
        let mut h = open(&b, 1, 0..16, None).await;
        commit(&mut h, 1, "a").await;
        h.put(key(1, "b"), Bytes::from_static(b"b"));
        if flushed {
            h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        }
        assert_eq!(h.close().await, None, "flushed: {flushed}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_without_a_commit_is_not_clean() {
    let b = backend();
    assert_eq!(open(&b, 1, 0..16, None).await.close().await, None);
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    drop(h.close().await);
    let from = std::slice::from_ref(&s1);
    let clone = open(&b, 2, 0..16, Restore::for_tests(from)).await;
    assert_eq!(clone.close().await, None, "no snapshot names the clone");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_after_another_writer_took_the_instance_is_not_clean() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    let mut newer = go_on(&b, 2, &s1).await;
    h.put(key(1, "late"), Bytes::from_static(b"x"));
    assert!(h.commit_epoch(EpochId(2)).await.is_err());
    assert_eq!(h.close().await, None);
    commit(&mut newer, 2, "b").await;
    assert_eq!(
        has(&*newer, 2, &["a", "b", "late"]).await,
        [true, true, false]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_or_a_union_of_instances_is_cloned() {
    let b = backend();
    let mut parts = Vec::new();
    for groups in [0..8, 8..16] {
        let mut h = open(&b, 1, groups.clone(), None).await;
        h.put(key(groups.start, "a"), Bytes::from_static(b"a"));
        parts.push(idle(&mut h, 1).await);
        drop(h.close().await);
    }
    let mut union = open(&b, 2, 0..16, Restore::in_place_for_tests(&parts)).await;
    union.put(key(1, "b"), Bytes::from_static(b"b"));
    let whole = idle(&mut union, 2).await;
    drop(union.close().await);
    assert!(handle_of(&whole).path.contains("/0-16/g2-"));

    let from = std::slice::from_ref(&whole);
    let mut part = open(&b, 3, 0..8, Restore::in_place_for_tests(from)).await;
    part.put(key(1, "c"), Bytes::from_static(b"c"));
    let part = idle(&mut part, 3).await;
    assert!(handle_of(&part).path.contains("/0-8/g3-"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_instance_or_checkpoint_never_opens_empty() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    commit(&mut h, 2, "b").await;
    drop(h.close().await);
    let src = handle_of(&s1);
    let admin = b.admin(b.full(&Path::from(src.path)));
    admin
        .delete_checkpoint(src.checkpoint)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let from = std::slice::from_ref(&s1);
    let gone = Restore::in_place_for_tests(from);
    assert!(b.open(&ns(), 2, 0..16, &slots(), gone).await.is_err());

    let report = b.sweep(2, &[]).await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(report.deleted, 1);
    assert!(b.open(&ns(), 2, 0..16, &slots(), gone).await.is_err());
    assert!(!generations(&b).await.contains(&1), "nothing made there");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copied_clone_is_never_written_in_place() {
    let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b = over(&raw, "q1");
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    drop(h.close().await);
    let from = std::slice::from_ref(&s1);
    let mut h = open(&b, 2, 0..16, Restore::for_tests(from)).await;
    let s2 = commit(&mut h, 2, "b").await;
    drop(h.close().await);

    let copy = over(&raw, "q2");
    for from in b
        .objects(&b.full(&Path::from(STATE_DIR)))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
    {
        let rel = from
            .prefix_match(&b.root)
            .map(Path::from_iter)
            .unwrap_or_else(|| panic!("{from} is not under the root"));
        raw.copy(&from, &copy.full(&rel))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    let reopened = |b: SlateDbBackend| {
        let s2 = s2.clone();
        async move {
            let src = handle_of(&s2);
            b.reopen(&ns(), &(0..16), &slots(), EpochId(2), &src, &s2)
                .await
                .is_some()
        }
    };
    assert!(!reopened(copy).await, "its parent is the original's");
    assert!(reopened(b).await);
}

#[test]
fn only_an_instance_path_of_this_state_is_opened() {
    let id = Uuid::from_u128(1);
    let own = |path: &str| own_instance(&ns(), &(0..16), path).is_some();
    assert!(own(&format!("state/3/0-16/g1-{id}")));
    for other in [
        format!("state/4/0-16/g1-{id}"),
        format!("state/3/0-8/g1-{id}"),
        format!("state/3/0-16/g1-{id}/manifest"),
        format!("state/3/0-16/x1-{id}"),
        format!("log/3/0-16/g1-{id}"),
        "state/3/0-16".to_owned(),
        "state/3/0-16/../../x".to_owned(),
        String::new(),
    ] {
        assert!(!own(&other), "{other}");
    }
}

/// A manifest does not store the size of a snapshot, and a run that goes on may stay idle.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_run_that_goes_on_still_tells_its_size() {
    let b = backend();
    let mut h = open(&b, 1, 0..16, None).await;
    let s1 = commit(&mut h, 1, "a").await;
    assert_eq!(h.close().await.as_ref(), Some(&s1));
    let mut read_back = s1.clone();
    read_back.stored_bytes = None;

    let mut h = go_on(&b, 2, &read_back).await;
    let s2 = idle(&mut h, 2).await;
    assert_eq!(
        s2, s1,
        "an idle commit returns the snapshot it went on from"
    );
    assert!(s2.stored_bytes.is_some_and(|bytes| bytes > 0), "{s2:?}");
}
