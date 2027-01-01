// SPDX-License-Identifier: Apache-2.0
//! The sweep's rules (design D3): what it deletes, what it keeps, and that a killed one is finished.

use std::sync::Arc;

use bytes::Bytes;
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::{ObjectStore, PutPayload};

use super::super::{
    MIN_SLATEDB_FORMAT_VERSION, SLATEDB_FORMAT_VERSION, SlateDbOptions, StateStore,
};
use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::key::{KeyRef, StateSlot, encode_key};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId};
use crate::verify::{VerifyDepth, VerifyError};

mod long_run;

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

fn key(k: &str) -> Bytes {
    encode_key(
        KeyGroup::new(1).unwrap_or_else(|| unreachable!()),
        S,
        k.as_bytes(),
    )
}

fn backend() -> SlateDbBackend {
    SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
}

async fn open(
    b: &SlateDbBackend,
    generation: u32,
    from: Option<&StateSnapshot>,
) -> Box<dyn StateHandle> {
    b.open(
        &ns(),
        generation,
        0..16,
        &slots(),
        from.map(std::slice::from_ref).and_then(Restore::for_tests),
    )
    .await
    .unwrap_or_else(|e| panic!("{e}"))
}

async fn commit(h: &mut Box<dyn StateHandle>, epoch: u64, k: &str) -> StateSnapshot {
    h.put(key(k), Bytes::from(k.to_owned()));
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// Drops the test's only open handle and waits until its instance has stopped. A drop closes the instance in the
/// background, and a close still running may write into a directory the sweep just emptied (the next sweep removes
/// that; a test that expects an empty root must not race with it).
async fn stop(h: Box<dyn StateHandle>) {
    drop(h);
    let metrics = tokio::runtime::Handle::current().metrics();
    tokio::time::timeout(Duration::from_secs(30), async {
        while metrics.num_alive_tasks() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} tasks still run", metrics.num_alive_tasks()));
}

async fn sweep(b: &SlateDbBackend, generation: u32, retained: &[StateSnapshot]) -> SweepReport {
    let report = b
        .sweep(generation, retained)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(report.first_failure, None);
    report
}

/// The generations that still have objects.
async fn generations(b: &SlateDbBackend) -> Vec<u32> {
    let mut found: Vec<u32> = b
        .instances()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .into_iter()
        .map(|(g, _)| g)
        .collect();
    found.sort_unstable();
    found
}

/// The named checkpoints of the instance `snapshot` lies in.
async fn named_checkpoints(b: &SlateDbBackend, snapshot: &StateSnapshot) -> Vec<String> {
    let handle = SlateHandle::decode(&snapshot.handle).unwrap_or_else(|| panic!("bad handle"));
    let mut names: Vec<String> = Admin::builder(
        b.full(&Path::from(handle.path.as_str())),
        Arc::clone(&b.store),
    )
    .build()
    .list_checkpoints(None)
    .await
    .unwrap_or_else(|e| panic!("{e}"))
    .into_iter()
    .filter_map(|c| c.name)
    .collect();
    names.sort_unstable();
    names
}

/// Releases up to `through` until only the checkpoints `left` are there: a release runs in the background, and a call
/// that finds one running leaves its own work to the next call.
async fn release_until(
    b: &SlateDbBackend,
    h: &mut Box<dyn StateHandle>,
    last: &StateSnapshot,
    through: u64,
    left: &[&str],
) {
    let mut found = Vec::new();
    for _ in 0..3_000 {
        h.release(EpochId(through)).await;
        found = named_checkpoints(b, last).await;
        if found == left {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("checkpoints {found:?}, expected {left:?}");
}

#[test]
fn only_this_backends_directory_names_have_a_generation() {
    let id = Uuid::new_v4();
    assert_eq!(generation_of(&format!("g7-{id}")), Some(7));
    for other in [
        id.to_string(),
        format!("g-{id}"),
        "g7-x".into(),
        "g7".into(),
    ] {
        assert_eq!(generation_of(&other), None, "{other}");
    }
}

#[test]
fn the_sweep_keeps_the_collectors_minimum_age_and_detach_pass() {
    let options = backend().collector_options();
    let default = GarbageCollectorOptions::default();
    assert_eq!(min_age(&options), min_age(&default));
    assert!(min_age(&options) >= Duration::from_secs(300));
    assert!(options.detach_options.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn release_deletes_the_handles_own_checkpoints_up_to_the_epoch() {
    let b = backend();
    let mut h = open(&b, 1, None).await;
    for e in 1..=4 {
        commit(&mut h, e, "a").await;
    }
    // The commit may overlap the release.
    h.release(EpochId(2)).await;
    let last = commit(&mut h, 5, "b").await;
    release_until(&b, &mut h, &last, 2, &["e3", "e4", "e5"]).await;
    // Past the newest epoch: an idle handle reports its newest snapshot again.
    release_until(&b, &mut h, &last, 9, &["e5"]).await;
}

/// The checkpoint after the released ones names the newest snapshot at or before it.
#[tokio::test(flavor = "multi_thread")]
async fn release_keeps_the_snapshot_an_idle_epoch_reported_again() {
    let b = backend();
    let mut h = open(&b, 1, None).await;
    commit(&mut h, 1, "a").await;
    let second = commit(&mut h, 2, "b").await;
    for e in 3..=5 {
        let idle = h.commit_epoch(EpochId(e)).await;
        assert_eq!(idle.unwrap_or_else(|e| panic!("{e}")), second);
    }
    let last = commit(&mut h, 6, "c").await;
    release_until(&b, &mut h, &last, 4, &["e2", "e6"]).await;
    release_until(&b, &mut h, &last, 5, &["e6"]).await;
}

/// Else the state of an idle query would stay in the instance of its first generation, which no sweep removes.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_new_generation_owns_its_snapshot() {
    let b = backend();
    let mut h = open(&b, 1, None).await;
    let first = commit(&mut h, 1, "a").await;
    stop(h).await;
    let mut h = open(&b, 2, Some(&first)).await;
    let second = (h.commit_epoch(EpochId(2)).await).unwrap_or_else(|e| panic!("{e}"));
    assert_ne!(second, first);
    assert_eq!(second.epoch, EpochId(2));
    let third = (h.commit_epoch(EpochId(3)).await).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(third, second);
    let kept = SlateHandle::decode(&third.handle).unwrap_or_else(|| panic!("bad handle"));
    let old = SlateHandle::decode(&first.handle).unwrap_or_else(|| panic!("bad handle"));
    assert_ne!(kept.path, old.path);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_goes_only_once_no_clone_reads_it() {
    let b = backend();
    let mut h1 = open(&b, 1, None).await;
    commit(&mut h1, 1, "a").await;
    let s1 = commit(&mut h1, 2, "b").await;
    drop(h1);
    let mut h2 = open(&b, 2, Some(&s1)).await;
    let s2 = commit(&mut h2, 3, "c").await;

    // Named: untouched. Not named but read by the clone: loses its named checkpoints only.
    assert_eq!(
        sweep(&b, 2, &[s1.clone(), s2.clone()]).await,
        SweepReport::default()
    );
    assert_eq!(named_checkpoints(&b, &s1).await, ["e1", "e2"]);
    let report = sweep(&b, 2, std::slice::from_ref(&s2)).await;
    assert_eq!((report.deleted, report.pinned), (0, 1));
    assert!(report.files_left > 0);
    assert!(named_checkpoints(&b, &s1).await.is_empty());
    let got = h2
        .multi_get(&[KeyRef(&key("a")), KeyRef(&key("b"))], EpochId(3))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        got,
        [
            Some(Bytes::from_static(b"a")),
            Some(Bytes::from_static(b"b"))
        ]
    );
    stop(h2).await;

    // Generation 3 starts empty: one sweep removes the clone, then the parent it pinned.
    let mut h3 = open(&b, 3, None).await;
    let s3 = commit(&mut h3, 4, "d").await;
    let report = sweep(&b, 3, &[s3]).await;
    assert_eq!((report.deleted, report.pinned), (2, 0));
    assert_eq!(generations(&b).await, [3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copied_roots_sweep_leaves_the_originals_pins() {
    let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let over = |root: &str| {
        SlateDbBackend::new(
            StateStore::for_tests(Arc::clone(&raw)),
            Path::from(root),
            &SlateDbOptions::default(),
        )
    };
    let b = over("q1");
    let mut h1 = open(&b, 1, None).await;
    let s1 = commit(&mut h1, 1, "a").await;
    drop(h1);
    let mut h2 = open(&b, 2, Some(&s1)).await;
    let s2 = commit(&mut h2, 2, "b").await;
    drop(h2);

    let copy = over("q2");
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

    // The copy's clone names its parent in the original root: it stays, and so does its own copied parent.
    let report = copy.sweep(3, &[]).await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!((report.deleted, report.pinned, report.failed), (0, 1, 1));
    let failure = report.first_failure.unwrap_or_default();
    assert!(failure.contains("outside the state root q2"), "{failure}");

    // The copy's clone would read the original's files, so its restore is refused.
    let refused = copy.verify(&s2, VerifyDepth::Structure).await;
    assert!(
        matches!(&refused, Err(VerifyError::Damaged { cause, .. }) if cause.contains("outside the state directory q2/state")),
        "{refused:?}"
    );

    // The original's parent is still pinned, and its clone still restores.
    let report = sweep(&b, 3, std::slice::from_ref(&s2)).await;
    assert_eq!((report.deleted, report.pinned), (0, 1));
    let h3 = open(&b, 3, Some(&s2)).await;
    let got = h3
        .multi_get(&[KeyRef(&key("a")), KeyRef(&key("b"))], EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        got,
        [
            Some(Bytes::from_static(b"a")),
            Some(Bytes::from_static(b"b"))
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instance_of_the_same_or_a_newer_generation_is_never_touched() {
    let b = backend();
    for generation in [2, 3] {
        commit(&mut open(&b, generation, None).await, 1, "a").await;
    }
    assert_eq!(sweep(&b, 2, &[]).await, SweepReport::default());
    assert_eq!(generations(&b).await, [2, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_retained_snapshot_stops_the_sweep() {
    let b = backend();
    let good = commit(&mut open(&b, 1, None).await, 1, "a").await;
    let mut flipped = good.clone();
    flipped.format_version = SLATEDB_FORMAT_VERSION + 1;
    let of_version = |version| {
        let (ns, groups) = (good.namespace.clone(), good.groups.clone());
        StateSnapshot::new(ns, groups, good.epoch, &good.backend, version, &good.handle)
    };
    for bad in [
        flipped,
        of_version(SLATEDB_FORMAT_VERSION + 1),
        of_version(MIN_SLATEDB_FORMAT_VERSION - 1),
    ] {
        assert!(b.sweep(2, &[bad]).await.is_err());
        assert_eq!(generations(&b).await, [1]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_sweep_finishes_a_killed_one() {
    let b = backend();
    let mut h = open(&b, 1, None).await;
    let s = commit(&mut h, 1, "a").await;
    stop(h).await;
    let handle = SlateHandle::decode(&s.handle).unwrap_or_else(|| panic!("bad handle"));
    let marker = b.full(&Path::from(handle.path.as_str())).join(".deleting");
    b.store
        .put(&marker, PutPayload::from_static(b""))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    // A directory whose clone died before its first manifest.
    let torn = b.full(&Path::from(format!(
        "state/3/0-16/g1-{}/compacted/x.sst",
        Uuid::new_v4()
    )));
    b.store
        .put(&torn, PutPayload::from_static(b"x"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(sweep(&b, 2, &[]).await.deleted, 2);
    assert!(generations(&b).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_instance_is_collected_until_a_pass_saw_only_old_files() {
    let b = backend();
    let mut h1 = open(&b, 1, None).await;
    let s1 = commit(&mut h1, 1, "a").await;
    drop(h1);
    let mut h2 = open(&b, 2, Some(&s1)).await;
    let s2 = commit(&mut h2, 2, "b").await;
    let retained = [s2];
    sweep(&b, 2, &retained).await;
    let seen = |b: &SlateDbBackend| {
        let passes = b.passes();
        let pass = passes.values().next().unwrap_or_else(|| panic!("no pass"));
        (pass.since, pass.complete)
    };
    let (first, complete) = seen(&b);
    assert!(!complete);
    // Every file is young: the next sweep passes again and keeps the time the list was first seen.
    sweep(&b, 2, &retained).await;
    assert_eq!(seen(&b), (first, false));
    let Some(long_ago) = first.checked_sub(Duration::from_secs(3_600)) else {
        return; // the machine booted less than an hour ago
    };
    for pass in b.passes().values_mut() {
        pass.since = long_ago;
    }
    sweep(&b, 2, &retained).await;
    assert_eq!(seen(&b), (long_ago, true));
}
