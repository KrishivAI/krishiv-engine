// SPDX-License-Identifier: Apache-2.0
//! The profile driver (S4 §2, §3) on the real loop: `drive/tests.rs` scripts the runner, here the
//! epochs, targets, group closes and events are [`EpochBatchedLoop`]'s own.

use std::sync::atomic::AtomicI64;

use super::*;
use crate::coordinator::drive::{
    DriveEnd, DriverConf, DriverEnv, Progress, SourceFacts, drive, next_batch_time,
};
use crate::trigger::{Profile, TriggeredKind};

/// A clock that jumps to what a sleep waits for. The sleep numbered `at` (from 1) sends its event
/// instead and never ends, so only the event can end that wait.
struct Env {
    now: AtomicI64,
    sleeps: AtomicUsize,
    during: Mutex<Option<(usize, CoordinatorEvent)>>,
    tx: mpsc::UnboundedSender<CoordinatorEvent>,
    progress: Mutex<Vec<Progress>>,
}

impl Env {
    fn new(io: &FakeIo, during: Option<(usize, CoordinatorEvent)>) -> Self {
        Self {
            now: AtomicI64::new(1_000),
            sleeps: AtomicUsize::new(0),
            during: Mutex::new(during),
            tx: io.tx.clone(),
            progress: Mutex::new(Vec::new()),
        }
    }

    /// The epochs that ran, and the pending epoch of each idle report.
    fn seen(&self) -> (Vec<u64>, Vec<u64>) {
        let (mut ran, mut idle) = (Vec::new(), Vec::new());
        for p in self.progress.lock().unwrap().iter() {
            match p {
                Progress::Epoch { epoch, .. } => ran.push(epoch.0),
                Progress::Idle { pending, .. } => idle.push(pending.0),
            }
        }
        (ran, idle)
    }
}

impl DriverEnv for Env {
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }

    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()> {
        let nth = self.sleeps.fetch_add(1, Ordering::SeqCst) + 1;
        let mut during = self.during.lock().unwrap();
        if during.as_ref().is_some_and(|(at, _)| *at == nth) {
            if let Some((_, event)) = during.take() {
                let _sent = self.tx.send(event);
            }
            return Box::pin(std::future::pending());
        }
        self.now.fetch_max(at_ms, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, progress: Progress) {
        self.progress.lock().unwrap().push(progress);
    }

    fn warn(&self, _: &str) {}

    fn info(&self, _: &str) {}
}

const BATCHED: Profile = Profile::EpochBatched {
    interval: Duration::from_millis(100),
};

/// Drives a new loop whose lake-commit group holds three epochs; every idle tick is reported (the
/// throttle's own test is in `drive/tests.rs`).
async fn driven(
    profile: Profile,
    limit: ReadLimit,
    io: &FakeIo,
    store: &MemoryCheckpointStore,
    env: &Env,
) -> Result<DriveEnd, KrishivError> {
    let mut cfg = config(WriterId([7; 16]));
    cfg.limit = limit;
    cfg.commit_every = 3;
    let mut run = new_loop_with(io, store, cfg);
    let sources = [SourceFacts {
        id: SourceId(0),
        name: "s".to_owned(),
        supports_available_now: true,
        read_limit: None,
    }];
    let conf = DriverConf {
        no_data_progress_interval: Duration::ZERO,
        ..DriverConf::default()
    };
    drive(profile, conf, &sources, &mut run, env).await
}

/// `AvailableNow` reads to the target by the read limit; its end commits the open group.
#[tokio::test]
async fn available_now_runs_epochs_to_the_target_and_commits_the_open_group() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let env = Env::new(&io, None);
    let profile = Profile::Triggered(TriggeredKind::AvailableNow);
    let end = driven(profile, ReadLimit::MaxRows(3), &io, &store, &env).await;
    assert_eq!(end.unwrap(), DriveEnd::Terminated);
    assert_eq!(ranges(&io), vec![(0, 3), (3, 5)]);
    assert_eq!(env.seen(), (vec![0, 1], vec![]));
    assert_eq!(io.prepared.load(Ordering::SeqCst), 1);
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&marker_path(EpochId(1))).is_some());
}

/// `Once` ignores the read limit: one epoch with everything, committed.
#[tokio::test]
async fn once_runs_one_epoch_with_everything_and_commits_it() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let env = Env::new(&io, None);
    let profile = Profile::Triggered(TriggeredKind::Once);
    let end = driven(profile, ReadLimit::MaxRows(3), &io, &store, &env).await;
    assert_eq!(end.unwrap(), DriveEnd::Terminated);
    assert_eq!(ranges(&io), vec![(0, 5)]);
    assert_eq!(env.seen(), (vec![0], vec![]));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&marker_path(EpochId(0))).is_some());
}

/// A `Stop` or a `Cancel` read in the idle sleep of an epoch-batched run (its second sleep, after
/// the first interval) ends it: a stop commits the open group, a cancel does not.
#[tokio::test]
async fn an_event_in_the_idle_sleep_ends_an_epoch_batched_run() {
    for (event, ends, commits) in [
        (CoordinatorEvent::Stop, DriveEnd::Stopped, 1),
        (CoordinatorEvent::Cancel, DriveEnd::Cancelled, 0),
    ] {
        let io = FakeIo::new(5);
        let store = MemoryCheckpointStore::new();
        let env = Env::new(&io, Some((2, event)));
        let end = driven(BATCHED, ReadLimit::All, &io, &store, &env).await;
        assert_eq!(end.unwrap(), ends);
        assert_eq!(env.seen(), (vec![0], vec![1]), "{ends:?}");
        assert!(env.now_ms() >= next_batch_time(1_000, 100), "{ends:?}");
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), commits);
        assert_eq!(store.get(&marker_path(EpochId(0))).is_some(), commits == 1);
    }
}

/// A task lost while the driver waits fails the run (R12), it does not end it.
#[tokio::test]
async fn a_task_lost_in_the_interval_wait_fails_the_run() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let env = Env::new(&io, Some((1, lost(task(0)))));
    let end = driven(BATCHED, ReadLimit::All, &io, &store, &env).await;
    let error = end.map_err(|e| message(&e)).unwrap_err();
    assert!(error.contains("worker lost"), "{error}");
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
}
