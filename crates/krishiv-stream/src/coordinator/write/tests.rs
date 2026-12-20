// SPDX-License-Identifier: Apache-2.0
//! The write lane (S2 R12; T11's and T13's lane part).

use std::sync::Mutex;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_types::stream::EpochId;
use tokio::sync::Notify;

use super::{Write, WriteKind, WriteLane};
use crate::coordinator::store::{
    CheckpointStore, CreateOutcome, MemoryCheckpointStore, PutFault, PutOutcome,
};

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
