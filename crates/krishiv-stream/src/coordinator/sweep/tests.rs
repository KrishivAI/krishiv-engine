// SPDX-License-Identifier: Apache-2.0
//! When a sweep runs and which snapshots it hands the backend.

use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::InternalError;
use krishiv_state::{Restore, StateHandle, StateNamespace, StateSlots, VerifyDepth, VerifyError};

use super::super::store::MemoryCheckpointStore;
use super::*;
use crate::checkpoint_file::WriterId;
use crate::log_entry::{EntryBody, EntryHeader, OperatorBody, StartBody, encode_entry, entry_path};
use crate::manifest::tests::sample;
use krishiv_types::stream::EpochId;

/// Records the sweeps it is asked for; fails them while `fail` is set.
#[derive(Debug, Default)]
struct Recorder {
    sweeps: Mutex<Vec<(u32, Vec<StateSnapshot>)>>,
    fail: Mutex<bool>,
}

fn refused() -> KrishivError {
    InternalError {
        message: "refused".to_owned(),
    }
    .into()
}

impl StateBackend for Recorder {
    fn open<'a>(
        &'a self,
        _ns: &'a StateNamespace,
        _generation: u32,
        _groups: Range<u32>,
        _slots: &'a StateSlots,
        _from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>, KrishivError>> {
        async { Err(refused()) }.boxed()
    }

    fn verify<'a>(
        &'a self,
        _snapshot: &'a StateSnapshot,
        _depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        async { Err(VerifyError::Store(refused())) }.boxed()
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport, KrishivError>> {
        self.sweeps
            .lock()
            .unwrap()
            .push((generation, retained.to_vec()));
        let fail = *self.fail.lock().unwrap();
        async move {
            if fail {
                Err(refused())
            } else {
                Ok(SweepReport::default())
            }
        }
        .boxed()
    }
}

/// A clock that jumps to each deadline.
#[derive(Debug)]
struct Jump(Mutex<Instant>);

impl Clock for Jump {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep_until(
        &self,
        deadline: Instant,
    ) -> Result<krishiv_memory::BoxFuture<'static, ()>, MemoryError> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = deadline;
        Ok(Box::pin(async {}))
    }
}

/// Lands the checkpoint of `epoch` by `generation` at the slot of the same number, naming the
/// handles `names`, each for its own part of the key groups.
async fn land(store: &MemoryCheckpointStore, epoch: u64, generation: u32, names: &[&[u8]]) {
    let mut manifest = sample();
    manifest.epoch = EpochId(epoch);
    manifest.generation = generation;
    for snapshots in manifest.state.values_mut() {
        let first = snapshots[0].clone();
        let parts = u32::try_from(names.len()).unwrap();
        *snapshots = (0..parts)
            .zip(names)
            .map(|(i, h)| {
                let groups = 4096 * i / parts..4096 * (i + 1) / parts;
                StateSnapshot::new(
                    first.namespace.clone(),
                    groups,
                    EpochId(epoch),
                    "memory",
                    1,
                    h,
                )
            })
            .collect();
    }
    let start = EntryHeader::start(None, None, generation);
    let header = EntryHeader::checkpoint(&start, None, generation, EpochId(epoch));
    let body = EntryBody::Checkpoint(Box::new(manifest));
    let bytes = encode_entry(&header, &body, WriterId::random()).unwrap();
    store
        .put_if_absent(&entry_path(epoch), &bytes)
        .await
        .unwrap();
}

fn sweeper(generation: u32) -> (Arc<MemoryCheckpointStore>, Arc<Recorder>, Sweeper) {
    let store = Arc::new(MemoryCheckpointStore::new());
    let backend = Arc::new(Recorder::default());
    let sweeper = Sweeper::new(
        Arc::<MemoryCheckpointStore>::clone(&store),
        Arc::<Recorder>::clone(&backend),
        generation,
    );
    (store, backend, sweeper)
}

fn handles(snapshots: &[StateSnapshot]) -> Vec<&[u8]> {
    snapshots.iter().map(|s| &*s.handle).collect()
}

#[tokio::test]
async fn a_sweep_waits_for_this_generations_manifest_and_names_every_one_on_file() {
    let (store, backend, sweeper) = sweeper(4);
    assert!(matches!(sweeper.sweep().await, SweepOutcome::NoManifestYet));
    land(&store, 9, 3, &[b"old"]).await;
    assert!(matches!(sweeper.sweep().await, SweepOutcome::NoManifestYet));
    assert!(backend.sweeps.lock().unwrap().is_empty());

    land(&store, 10, 4, &[b"a", b"b"]).await;
    assert!(matches!(sweeper.sweep().await, SweepOutcome::Swept(_)));
    let sweeps = backend.sweeps.lock().unwrap();
    assert_eq!(sweeps.len(), 1);
    assert_eq!(sweeps[0].0, 4);
    let mut named = handles(&sweeps[0].1);
    named.sort_unstable();
    assert_eq!(named, [&b"a"[..], b"b", b"old"]);
}

#[tokio::test]
async fn an_unreadable_manifest_stops_the_sweep() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    let torn = entry_path(9);
    store.put_if_absent(&torn, b"torn").await.unwrap();
    match sweeper.sweep().await {
        SweepOutcome::UnreadableManifest(path) => assert_eq!(path, torn),
        other => panic!("{other:?}"),
    }
    assert!(backend.sweeps.lock().unwrap().is_empty());
    store.delete(&torn).await.unwrap();
    assert!(matches!(sweeper.sweep().await, SweepOutcome::Swept(_)));
}

#[tokio::test]
async fn an_older_generation_leaves_the_sweep_to_the_newer_one() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    land(&store, 11, 5, &[b"b"]).await;
    let clock = Jump(Mutex::new(Instant::now()));
    let mut outcomes = 0;
    sweeper.run(&clock, |_| outcomes += 1).await.unwrap();
    assert_eq!(outcomes, 1);
    assert!(backend.sweeps.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_newer_generations_start_alone_ends_the_sweep() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
    });
    let bytes = encode_entry(
        &EntryHeader::start(None, None, 5),
        &body,
        WriterId::random(),
    )
    .unwrap();
    store.put_if_absent(&entry_path(11), &bytes).await.unwrap();
    assert!(matches!(sweeper.sweep().await, SweepOutcome::Superseded));
    assert!(backend.sweeps.lock().unwrap().is_empty());
}

/// A fence has no generation and names no state: the run it stops still sweeps until a newer one
/// starts.
#[tokio::test]
async fn a_fence_neither_ends_the_sweep_nor_hides_a_manifest() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 9, 3, &[b"old"]).await;
    land(&store, 10, 4, &[b"a"]).await;
    let start = EntryHeader::start(None, None, 4);
    let below = EntryHeader::checkpoint(&start, None, 4, EpochId(10));
    let bytes = encode_entry(
        &EntryHeader::operator(Some(&below), 7),
        &EntryBody::Fence(OperatorBody { update_id: None }),
        WriterId::random(),
    )
    .unwrap();
    store.put_if_absent(&entry_path(11), &bytes).await.unwrap();
    assert!(matches!(sweeper.sweep().await, SweepOutcome::Swept(_)));
    let sweeps = backend.sweeps.lock().unwrap();
    let mut named = handles(&sweeps[0].1);
    named.sort_unstable();
    assert_eq!(named, [&b"a"[..], b"old"]);
}

#[tokio::test]
async fn a_failed_sweep_is_reported_and_tried_again_a_period_later() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    // The next generation's manifest, landed by the third report: it ends the run.
    let next = {
        let other = MemoryCheckpointStore::new();
        land(&other, 11, 5, &[b"b"]).await;
        other.get(&entry_path(11)).unwrap()
    };
    *backend.fail.lock().unwrap() = true;
    let start = Instant::now();
    let clock = Jump(Mutex::new(start));
    let mut seen = Vec::new();
    sweeper
        .run(&clock, |outcome| {
            seen.push(match outcome {
                SweepOutcome::Failed(_) => "failed",
                SweepOutcome::Swept(_) => "swept",
                SweepOutcome::Superseded => "superseded",
                _ => "other",
            });
            *backend.fail.lock().unwrap() = false;
            if seen.len() == 2 {
                store
                    .put_if_absent(&entry_path(11), &next)
                    .now_or_never()
                    .unwrap()
                    .unwrap();
            }
        })
        .await
        .unwrap();
    assert_eq!(seen, ["failed", "swept", "superseded"]);
    assert_eq!(clock.now(), start + 2 * SWEEP_PERIOD);
}

/// A clock whose sleeps never end.
#[derive(Debug)]
struct Stuck;

impl Clock for Stuck {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(
        &self,
        _: Instant,
    ) -> Result<krishiv_memory::BoxFuture<'static, ()>, MemoryError> {
        Ok(Box::pin(std::future::pending()))
    }
}

#[tokio::test]
async fn a_run_sweeps_next_to_its_epochs_and_not_again_at_its_end() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    let run = RunSweep::new(Some(sweeper), &Stuck, &|warning| panic!("{warning}"));
    // The epochs give way once, which is when the sweep runs.
    assert_eq!(run.beside(tokio::task::yield_now().map(|()| 7)).await, 7);
    assert_eq!(backend.sweeps.lock().unwrap().len(), 1);
    run.last().await;
    assert_eq!(backend.sweeps.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_run_too_short_for_a_sweep_makes_one_at_its_end() {
    let (store, backend, sweeper) = sweeper(4);
    let run = RunSweep::new(Some(sweeper), &Stuck, &|warning| panic!("{warning}"));
    run.beside(async {}).await;
    assert!(backend.sweeps.lock().unwrap().is_empty());
    land(&store, 10, 4, &[b"a"]).await;
    run.last().await;
    assert_eq!(backend.sweeps.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_failed_sweep_is_a_warning_and_the_epochs_go_on() {
    let (store, backend, sweeper) = sweeper(4);
    land(&store, 10, 4, &[b"a"]).await;
    *backend.fail.lock().unwrap() = true;
    let warnings = Mutex::new(Vec::new());
    let warn = |message: &str| warnings.lock().unwrap().push(message.to_owned());
    let run = RunSweep::new(Some(sweeper), &Stuck, &warn);
    assert_eq!(run.beside(tokio::task::yield_now().map(|()| 7)).await, 7);
    let warnings = warnings.lock().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].starts_with("old state was not removed: "));
}
