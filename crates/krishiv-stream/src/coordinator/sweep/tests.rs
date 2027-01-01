// SPDX-License-Identifier: Apache-2.0
//! When a sweep runs and which snapshots it hands the backend.

use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::InternalError;
use krishiv_state::{Restore, StateHandle, StateNamespace, StateSlots, VerifyDepth, VerifyError};

use super::super::log_position::Held;
use super::super::store::{MemoryCheckpointStore, PutOutcome};
use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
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

/// A sweeper of `generation`, whose start entry is not in the store, and its parts.
struct Setup {
    store: Arc<MemoryCheckpointStore>,
    backend: Arc<Recorder>,
    position: LogPosition,
    sweeper: Sweeper,
}

fn setup(generation: u32) -> Setup {
    let store = Arc::new(MemoryCheckpointStore::new());
    let backend = Arc::new(Recorder::default());
    let position = LogPosition::new(0);
    let sweeper = Sweeper::new(
        Arc::<MemoryCheckpointStore>::clone(&store),
        Arc::<Recorder>::clone(&backend),
        generation,
        position.clone(),
    );
    Setup {
        store,
        backend,
        position,
        sweeper,
    }
}

impl Setup {
    /// The run holds the checkpoints from slot `oldest` to `newest`; no start falls back below them.
    fn hold(&self, newest: u64, oldest: u64) {
        self.position.set(Held { newest, oldest });
    }

    /// The handles named to each sweep of the backend, sorted.
    fn named(&self) -> Vec<Vec<String>> {
        let sweeps = self.backend.sweeps.lock().unwrap();
        sweeps
            .iter()
            .map(|(_, snapshots)| {
                let mut names: Vec<String> = snapshots
                    .iter()
                    .map(|s| String::from_utf8_lossy(&s.handle).into_owned())
                    .collect();
                names.sort_unstable();
                names
            })
            .collect()
    }

    /// The path the sweep gave up at.
    async fn unreadable(&self) -> String {
        match self.sweeper.sweep().await {
            SweepOutcome::UnreadableManifest(path) => path,
            other => panic!("{other:?}"),
        }
    }
}

/// Puts the entry of a run of `generation` that starts at `slot`.
async fn land_start(store: &MemoryCheckpointStore, slot: u64, generation: u32) {
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: CHECKPOINT_LEVEL,
    });
    let header = EntryHeader::start(None, None, generation);
    let bytes = encode_entry(&header, &body, WriterId::random()).unwrap();
    store
        .put_if_absent(&entry_path(slot), &bytes)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_sweep_waits_for_this_generations_manifest_and_names_every_one_on_file() {
    let s = setup(4);
    land(&s.store, 9, 3, &[b"old"]).await;
    assert!(matches!(
        s.sweeper.sweep().await,
        SweepOutcome::NoManifestYet
    ));
    assert!(s.named().is_empty());

    land(&s.store, 10, 4, &[b"a", b"b"]).await;
    s.hold(10, 9);
    assert!(matches!(s.sweeper.sweep().await, SweepOutcome::Swept(_)));
    assert_eq!(s.named(), [["a", "b", "old"]]);
    assert_eq!(s.backend.sweeps.lock().unwrap()[0].0, 4);
}

/// State that only checkpoints below the release limit name is not kept for them, although their
/// entries are still there.
#[tokio::test]
async fn a_checkpoint_below_the_release_limit_is_not_named() {
    let s = setup(4);
    // Slot 7 is gone: an earlier run removed it and failed on the one in 6.
    for (epoch, name) in [(6, b"h6"), (8, b"h8"), (9, b"h9"), (10, b"hx")] {
        land(&s.store, epoch, 4, &[name]).await;
    }
    s.hold(10, 9);
    assert!(matches!(s.sweeper.sweep().await, SweepOutcome::Swept(_)));
    assert_eq!(s.named(), [["h9", "hx"]]);
}

#[tokio::test]
async fn an_unreadable_manifest_stops_the_sweep() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    let torn = entry_path(9);
    s.store.put_if_absent(&torn, b"torn").await.unwrap();
    s.hold(10, 9);
    assert_eq!(s.unreadable().await, torn);
    // Gone without this run having removed it: what it named is as unknown as before.
    s.store.delete(&torn).await.unwrap();
    assert_eq!(s.unreadable().await, torn);
    assert!(s.named().is_empty());
    s.hold(10, 10);
    assert!(matches!(s.sweeper.sweep().await, SweepOutcome::Swept(_)));
    assert_eq!(s.named(), [["a"]]);
}

#[tokio::test]
async fn an_older_generation_leaves_the_sweep_to_the_newer_one() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    land(&s.store, 11, 5, &[b"b"]).await;
    let clock = Jump(Mutex::new(Instant::now()));
    let mut outcomes = 0;
    s.sweeper.run(&clock, |_| outcomes += 1).await.unwrap();
    assert_eq!(outcomes, 1);
    assert!(s.named().is_empty());
}

#[tokio::test]
async fn a_newer_generations_start_alone_ends_the_sweep() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    land_start(&s.store, 11, 5).await;
    assert!(matches!(s.sweeper.sweep().await, SweepOutcome::Superseded));
    assert!(s.named().is_empty());
}

/// After a fence this run lands no entry any more, so it cannot tell whether a newer run started
/// after it: the sweep is left to that one.
#[tokio::test]
async fn a_fence_ends_the_sweep() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    let start = EntryHeader::start(None, None, 4);
    let below = EntryHeader::checkpoint(&start, None, 4, EpochId(10));
    let bytes = encode_entry(
        &EntryHeader::operator(Some(&below), 7),
        &EntryBody::Fence(OperatorBody { update_id: None }),
        WriterId::random(),
    )
    .unwrap();
    s.store
        .put_if_absent(&entry_path(11), &bytes)
        .await
        .unwrap();
    assert!(matches!(s.sweeper.sweep().await, SweepOutcome::Superseded));
    assert!(s.named().is_empty());
}

/// A create that began before the checkpoints were read proves nothing about a newer run; the
/// one after it does.
#[tokio::test]
async fn a_sweep_waits_for_an_entry_begun_after_it_read_the_checkpoints() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    s.position.begin(11);
    let sweep = s.sweeper.sweep();
    tokio::pin!(sweep);
    assert!(sweep.as_mut().now_or_never().is_none());
    s.position.begin(12);
    s.hold(11, 10);
    assert!(sweep.as_mut().now_or_never().is_none());
    assert!(s.named().is_empty());
    s.hold(12, 10);
    // A run that starts now restores from entry 12 or an older one that was read.
    land_start(&s.store, 13, 5).await;
    assert!(matches!(sweep.await, SweepOutcome::Swept(_)));
    assert_eq!(s.named(), [["a"]]);
}

/// This run's entry 11 landed, a newer run started at 12 and removed 11 again, and only then does
/// this run hear that its create succeeded: slot 12 still tells of the newer run.
#[tokio::test]
async fn a_run_that_was_paused_finds_the_newer_one() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    s.position.begin(11);
    let sweep = s.sweeper.sweep();
    tokio::pin!(sweep);
    assert!(sweep.as_mut().now_or_never().is_none());
    land_start(&s.store, 12, 5).await;
    s.hold(11, 10);
    assert!(matches!(sweep.await, SweepOutcome::Superseded));
    assert!(s.named().is_empty());
}

/// A store that cannot be listed.
struct NoList(Arc<MemoryCheckpointStore>);

impl CheckpointStore for NoList {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        self.0.put_if_absent(path, bytes)
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        self.0.read(path)
    }

    fn list<'a>(&'a self, _prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        async { Err(refused()) }.boxed()
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.0.delete(path)
    }
}

/// A listing can miss a new entry and show a removed one, so no sweep asks for one.
#[tokio::test]
async fn a_sweep_never_lists_the_log() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    let sweeper = Sweeper::new(
        Arc::new(NoList(Arc::clone(&s.store))),
        Arc::<Recorder>::clone(&s.backend),
        4,
        s.position.clone(),
    );
    assert!(matches!(sweeper.sweep().await, SweepOutcome::Swept(_)));
    assert_eq!(s.named(), [["a"]]);
}

#[tokio::test]
async fn a_failed_sweep_is_reported_and_tried_again_a_period_later() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    // The next generation's manifest, landed by the third report: it ends the run.
    let next = {
        let other = MemoryCheckpointStore::new();
        land(&other, 11, 5, &[b"b"]).await;
        other.get(&entry_path(11)).unwrap()
    };
    *s.backend.fail.lock().unwrap() = true;
    let start = Instant::now();
    let clock = Jump(Mutex::new(start));
    let mut seen = Vec::new();
    s.sweeper
        .run(&clock, |outcome| {
            seen.push(match outcome {
                SweepOutcome::Failed(_) => "failed",
                SweepOutcome::Swept(_) => "swept",
                SweepOutcome::Superseded => "superseded",
                _ => "other",
            });
            *s.backend.fail.lock().unwrap() = false;
            if seen.len() == 2 {
                s.store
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
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    let run = RunSweep::new(Some(s.sweeper.clone()), &Stuck, &|warning| {
        panic!("{warning}")
    });
    // The epochs give way once, which is when the sweep runs.
    assert_eq!(run.beside(tokio::task::yield_now().map(|()| 7)).await, 7);
    assert_eq!(s.backend.sweeps.lock().unwrap().len(), 1);
    run.last().await;
    assert_eq!(s.backend.sweeps.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_run_too_short_for_a_sweep_makes_one_at_its_end() {
    let s = setup(4);
    let run = RunSweep::new(Some(s.sweeper.clone()), &Stuck, &|warning| {
        panic!("{warning}")
    });
    run.beside(async {}).await;
    assert!(s.backend.sweeps.lock().unwrap().is_empty());
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    run.last().await;
    assert_eq!(s.backend.sweeps.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_failed_sweep_is_a_warning_and_the_epochs_go_on() {
    let s = setup(4);
    land(&s.store, 10, 4, &[b"a"]).await;
    s.hold(10, 10);
    *s.backend.fail.lock().unwrap() = true;
    let warnings = Mutex::new(Vec::new());
    let warn = |message: &str| warnings.lock().unwrap().push(message.to_owned());
    let run = RunSweep::new(Some(s.sweeper.clone()), &Stuck, &warn);
    assert_eq!(run.beside(tokio::task::yield_now().map(|()| 7)).await, 7);
    let warnings = warnings.lock().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].starts_with("old state was not removed: "));
}
