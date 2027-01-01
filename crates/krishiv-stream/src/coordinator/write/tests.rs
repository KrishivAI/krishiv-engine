// SPDX-License-Identifier: Apache-2.0
//! The write lane (S2 R12; T11's and T13's lane part).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{EpochId, SourceSplit};
use tokio::sync::Notify;

use super::{CheckpointWrite, Write, WriteKind, WriteLane};
use crate::ack::BarrierAck;
use crate::checkpoint_file::WriterId;
use crate::coordinator::io::CheckpointWriter;
use crate::coordinator::store::{
    CheckpointStore, CreateOutcome, MemoryCheckpointStore, PutFault, PutOutcome,
};
use crate::log_entry::{EntryBody, EntryHeader, decode_entry};
use crate::manifest::Manifest;
use crate::manifest::tests::sample;

fn write(epoch: u64, kind: WriteKind) -> Write {
    Write {
        epoch: EpochId(epoch),
        kind,
        path: format!("{kind:?}/{epoch}"),
        bytes: vec![u8::try_from(epoch).unwrap_or(0)],
    }
}

/// A memory store whose puts wait for `release` (one permit per put) and are logged in order.
#[derive(Default)]
struct GatedStore {
    inner: MemoryCheckpointStore,
    release: Notify,
    started: Mutex<Vec<String>>,
}

impl CheckpointStore for GatedStore {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            self.started
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(path.to_owned());
            self.release.notified().await;
            self.inner.put_if_absent(path, bytes).await
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        self.inner.read(path)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        self.inner.list(prefix)
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.inner.delete(path)
    }
}

impl GatedStore {
    fn started(&self) -> Vec<String> {
        self.started
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[tokio::test]
async fn writes_run_one_at_a_time_in_push_order() {
    let store = MemoryCheckpointStore::new();
    let mut lane = WriteLane::new(&store);
    // Continuous: record e+1 is created before e's cut (R10), so order is per kind.
    lane.push(write(1, WriteKind::Record)).unwrap();
    lane.push(write(0, WriteKind::Cut)).unwrap();
    lane.push(write(2, WriteKind::Record)).unwrap();
    let mut done = Vec::new();
    while !lane.is_quiet() {
        let d = lane.next().await;
        assert!(d.created());
        done.push((d.epoch.0, d.kind));
    }
    assert_eq!(
        done,
        [
            (1, WriteKind::Record),
            (0, WriteKind::Cut),
            (2, WriteKind::Record)
        ]
    );
    assert_eq!(store.get("Cut/0"), Some(vec![0]));
}

#[test]
fn a_kind_out_of_epoch_order_is_refused() {
    let store = MemoryCheckpointStore::new();
    let mut lane = WriteLane::new(&store);
    lane.push(write(3, WriteKind::Manifest)).unwrap();
    for epoch in [3, 2] {
        let err = lane.push(write(epoch, WriteKind::Manifest)).unwrap_err();
        assert!(err.to_string().contains("follows one of epoch 3"), "{err}");
    }
    lane.push(write(0, WriteKind::Record)).unwrap();
}

#[tokio::test]
async fn a_failed_write_drops_the_queue_and_refuses_new_writes() {
    let store = MemoryCheckpointStore::new();
    store.inject("Record/0", PutFault::Lost);
    let mut lane = WriteLane::new(&store);
    lane.push(write(0, WriteKind::Record)).unwrap();
    lane.push(write(1, WriteKind::Record)).unwrap();
    let done = lane.next().await;
    assert!(matches!(done.outcome, CreateOutcome::Unknown(_)));
    assert!(lane.failed() && lane.is_quiet());
    assert_eq!(store.get("Record/1"), None);
    let err = lane.push(write(2, WriteKind::Record)).unwrap_err();
    assert!(
        err.to_string().contains("after the write lane failed"),
        "{err}"
    );
}

#[tokio::test]
async fn another_writers_file_fails_the_lane() {
    let store = MemoryCheckpointStore::new();
    store.put_if_absent("Record/0", b"theirs").await.unwrap();
    let mut lane = WriteLane::new(&store);
    lane.push(write(0, WriteKind::Record)).unwrap();
    let done = lane.next().await;
    assert!(matches!(done.outcome, CreateOutcome::AlreadyExists));
    assert!(lane.failed());
}

/// T13's lane part: a failure while e's manifest is in flight lets it finish, starts no new write.
#[tokio::test]
async fn a_failure_lets_the_write_in_flight_finish_and_starts_no_other() {
    let store = GatedStore::default();
    let mut lane = WriteLane::new(&store);
    lane.push(write(4, WriteKind::Manifest)).unwrap();
    lane.push(write(5, WriteKind::Record)).unwrap();
    // Start the manifest write, then let the other arm win (the lane keeps it).
    tokio::select! {
        biased;
        _ = lane.next() => panic!("the gated write finished"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(lane.in_flight(), Some((EpochId(4), WriteKind::Manifest)));
    assert_eq!(lane.fail(), 1);
    assert!(!lane.is_quiet());
    store.release.notify_one();
    let done = lane.next().await;
    assert_eq!((done.epoch, done.kind), (EpochId(4), WriteKind::Manifest));
    assert!(done.created());
    assert!(lane.is_quiet());
    assert_eq!(store.started(), ["Manifest/4"]);
    assert_eq!(store.inner.get("Manifest/4"), Some(vec![4]));
}

/// T11's lane part: a write that takes 5 s does not hold up the loop's other arm.
#[tokio::test(start_paused = true)]
async fn a_slow_write_does_not_hold_the_other_arm() {
    let store = GatedStore::default();
    let mut lane = WriteLane::new(&store);
    lane.push(write(0, WriteKind::Commit)).unwrap();
    let mut ticks = 0;
    let release_at = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            done = lane.next() => {
                assert!(done.created());
                break;
            }
            _ = tick.tick() => {
                ticks += 1;
                if tokio::time::Instant::now() >= release_at {
                    store.release.notify_one();
                }
            }
        }
    }
    assert!(ticks >= 6, "{ticks}");
    assert_eq!(store.started(), ["Commit/0"]);
}

#[tokio::test]
async fn an_idle_lane_stays_pending() {
    let store = MemoryCheckpointStore::new();
    let mut lane = WriteLane::new(&store);
    let woke = tokio::time::timeout(Duration::from_millis(10), lane.next()).await;
    assert!(woke.is_err());
    assert_eq!(lane.in_flight(), None);
    assert!(format!("{lane:?}").contains("queued: 0"));
}

/// A backend whose seal turns a snapshot `x` into `x sealed in <epoch>` and gives back one that is
/// already sealed. Logs what each call was given.
#[derive(Default)]
struct Sealer {
    calls: Mutex<Vec<(u64, Vec<String>)>>,
    /// The epoch whose seal fails.
    fails: Option<u64>,
    /// The epoch whose seal loses a snapshot.
    loses: Option<u64>,
}

fn handle(snapshot: &StateSnapshot) -> String {
    String::from_utf8(snapshot.handle.to_vec()).unwrap()
}

impl CheckpointWriter for Sealer {
    fn manifest(
        &self,
        _epoch: EpochId,
        _acks: &[&BarrierAck],
        _ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        panic!("the lane builds no manifest");
    }

    fn seal(
        &self,
        epoch: EpochId,
        mut snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(async move {
            let given = snapshots.iter().map(handle).collect();
            self.calls.lock().unwrap().push((epoch.0, given));
            if self.fails == Some(epoch.0) {
                return Err(InternalError {
                    message: "no storage space".to_owned(),
                }
                .into());
            }
            if self.loses == Some(epoch.0) {
                let _lost = snapshots.pop();
            }
            for s in &mut snapshots {
                let old = handle(s);
                if !old.contains("sealed") {
                    let new = format!("{old} sealed in {}", epoch.0);
                    *s = StateSnapshot::new(
                        s.namespace.clone(),
                        s.groups.clone(),
                        s.epoch,
                        "memory",
                        1,
                        new.as_bytes(),
                    );
                }
            }
            Ok(snapshots)
        })
    }

    fn commit(&self, _epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        panic!("the lane commits no sink");
    }
}

/// Checkpoint `epoch` at the path `<epoch>`, whose two handles acked the snapshots `acked`. The
/// number in a name is the epoch of its snapshot: an ended task's last ack keeps its own.
fn checkpoint<'s>(sealer: &'s Sealer, epoch: u64, acked: [&str; 2]) -> CheckpointWrite<'s> {
    let mut manifest = sample();
    manifest.epoch = EpochId(epoch);
    for (s, handle) in manifest.state.values_mut().flatten().zip(acked) {
        let (namespace, groups) = (s.namespace.clone(), s.groups.clone());
        let taken = handle.trim_start_matches(char::is_alphabetic).parse();
        *s = StateSnapshot::new(
            namespace,
            groups,
            EpochId(taken.unwrap()),
            "memory",
            1,
            handle.as_bytes(),
        );
    }
    let start = EntryHeader::start(None, None, manifest.generation);
    CheckpointWrite {
        path: epoch.to_string(),
        header: EntryHeader::checkpoint(&start, None, manifest.generation, manifest.epoch),
        manifest: Box::new(manifest),
        writer: WriterId([7; 16]),
        sealer,
    }
}

/// The snapshots checkpoint `epoch` names in `store`.
fn stored(store: &MemoryCheckpointStore, epoch: u64) -> Vec<String> {
    let entry = decode_entry(&store.get(&epoch.to_string()).unwrap()).unwrap();
    let Ok(EntryBody::Checkpoint(manifest)) = entry.body else {
        panic!("no checkpoint");
    };
    manifest.state.values().flatten().map(handle).collect()
}

/// The first handle's task has ended after epoch 1: every later checkpoint carries its last ack. The
/// lane puts the sealed snapshot in its place, also when other files are written in between.
#[tokio::test]
async fn an_ended_tasks_snapshot_goes_on_as_it_was_sealed() {
    let store = MemoryCheckpointStore::new();
    let sealer = Sealer::default();
    let mut lane = WriteLane::new(&store);
    for (epoch, acked) in [(1, ["a1", "b1"]), (2, ["a1", "b2"]), (4, ["a1", "b4"])] {
        lane.push(write(epoch, WriteKind::Record)).unwrap();
        lane.push_checkpoint(checkpoint(&sealer, epoch, acked))
            .unwrap();
        lane.push(write(epoch, WriteKind::Commit)).unwrap();
    }
    while !lane.is_quiet() {
        assert!(lane.next().await.created());
    }
    let calls = sealer.calls.lock().unwrap().clone();
    let given = BTreeMap::from([
        (1, vec!["a1".to_owned(), "b1".to_owned()]),
        (2, vec!["a1 sealed in 1".to_owned(), "b2".to_owned()]),
        (4, vec!["a1 sealed in 1".to_owned(), "b4".to_owned()]),
    ]);
    assert_eq!(calls, given.into_iter().collect::<Vec<_>>());
    assert_eq!(stored(&store, 1), ["a1 sealed in 1", "b1 sealed in 1"]);
    assert_eq!(stored(&store, 2), ["a1 sealed in 1", "b2 sealed in 2"]);
    assert_eq!(stored(&store, 4), ["a1 sealed in 1", "b4 sealed in 4"]);
}

#[tokio::test]
async fn a_checkpoint_whose_seal_fails_or_loses_a_snapshot_is_not_made() {
    let failing = Sealer {
        fails: Some(1),
        ..Sealer::default()
    };
    let losing = Sealer {
        loses: Some(1),
        ..Sealer::default()
    };
    for (sealer, text) in [
        (failing, "no storage space"),
        (losing, "did not return the 2 snapshots"),
    ] {
        let store = MemoryCheckpointStore::new();
        let mut lane = WriteLane::new(&store);
        lane.push_checkpoint(checkpoint(&sealer, 1, ["a1", "b1"]))
            .unwrap();
        lane.push_checkpoint(checkpoint(&sealer, 2, ["a2", "b2"]))
            .unwrap();
        let done = lane.next().await;
        let CreateOutcome::Unknown(error) = &done.outcome else {
            panic!("{done:?}");
        };
        assert!(error.to_string().contains(text), "{error}");
        assert!(lane.failed() && lane.is_quiet());
        assert_eq!(sealer.calls.lock().unwrap().len(), 1);
        assert_eq!((store.get("1"), store.get("2")), (None, None));
    }
}

/// The other arm of the loop's `select` may win while a seal runs: it is not started again.
#[tokio::test]
async fn a_dropped_next_does_not_seal_twice() {
    let store = GatedStore::default();
    let sealer = Sealer::default();
    let mut lane = WriteLane::new(&store);
    lane.push_checkpoint(checkpoint(&sealer, 1, ["a1", "b1"]))
        .unwrap();
    tokio::select! {
        biased;
        _ = lane.next() => panic!("the gated write finished"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(lane.in_flight(), Some((EpochId(1), WriteKind::Manifest)));
    store.release.notify_one();
    assert!(lane.next().await.created());
    assert_eq!(sealer.calls.lock().unwrap().len(), 1);
}
