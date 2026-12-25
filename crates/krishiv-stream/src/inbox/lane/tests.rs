// SPDX-License-Identifier: Apache-2.0
//! Tests of the lane writer: takeover, the fencing between two receivers, and writes with an
//! unknown outcome.

use std::sync::atomic::Ordering;

use futures::future::poll_immediate;
use krishiv_types::stream::SourceId;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::super::segment::decode_segment;
use super::super::testkit::{Fault, FaultStore, SkipClock, assert_data_loss, ids_of, rows, schema};
use super::*;

const LANE: u32 = 3;

struct Fixture {
    store: Arc<FaultStore>,
    clock: Arc<SkipClock>,
    paths: InboxPaths,
}

impl Fixture {
    fn new() -> Self {
        Self {
            store: Arc::default(),
            clock: SkipClock::new(),
            paths: InboxPaths::new(SourceId(0)),
        }
    }

    async fn open_at(
        &self,
        generation: u32,
        offset: Option<u64>,
    ) -> Result<LaneWriter, KrishivError> {
        let store = Arc::clone(&self.store) as Arc<dyn ObjectStore>;
        let owner = LaneOwner {
            root: CheckpointRoot::new(store, Path::from("ckpt/q1")),
            paths: self.paths,
            lane: LANE,
            generation,
            writer: WriterId([u8::try_from(generation).unwrap(); 16]),
        };
        let clock = Arc::clone(&self.clock) as Arc<dyn Clock>;
        LaneWriter::open(owner, schema(), clock, offset).await
    }

    async fn open(&self, generation: u32) -> LaneWriter {
        self.open_at(generation, None).await.unwrap()
    }

    fn path(&self, seq: u64) -> Path {
        Path::from(format!("ckpt/q1/{}", self.paths.segment(LANE, seq)))
    }

    async fn bytes(&self, seq: u64) -> Bytes {
        let got = self.store.inner.get(&self.path(seq)).await.unwrap();
        got.bytes().await.unwrap()
    }

    async fn exists(&self, seq: u64) -> bool {
        self.store.inner.head(&self.path(seq)).await.is_ok()
    }

    /// The generation and the ids of a segment.
    async fn segment(&self, seq: u64) -> (u32, Vec<i64>) {
        let s = decode_segment(&self.bytes(seq).await).unwrap();
        (
            s.head.generation,
            s.batches.iter().flat_map(ids_of).collect(),
        )
    }
}

fn assert_stale(e: &KrishivError) {
    assert!(
        e.to_string().contains("a newer one owns its inbox lane"),
        "{e}"
    );
}

#[tokio::test]
async fn a_new_lane_starts_with_an_empty_segment() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    assert_eq!((w.last().seq, w.last().rows), (0, 0));
    assert_eq!(f.segment(0).await, (1, vec![]));
    assert_eq!(w.append(&rows(&[1, 2])).await.unwrap(), 1);
    assert_eq!(w.append(&rows(&[3])).await.unwrap(), 2);
    assert_eq!((w.last().seq, w.last().rows), (2, 1));
    assert_eq!(f.segment(1).await, (1, vec![1, 2]));
    assert_eq!(f.segment(2).await, (1, vec![3]));
}

#[tokio::test]
async fn a_restart_goes_on_after_the_highest_segment() {
    let f = Fixture::new();
    f.open(1).await.append(&rows(&[1])).await.unwrap();
    // The manifest read up to and including segment 1; 0 is deleted.
    f.store.inner.delete(&f.path(0)).await.unwrap();
    let mut w = f.open_at(2, Some(2)).await.unwrap();
    assert_eq!((w.last().seq, w.last().generation), (1, 1));
    assert_eq!(w.append(&rows(&[2])).await.unwrap(), 2);
    assert!(!f.exists(0).await);
}

#[tokio::test]
async fn the_old_receiver_stops_at_a_name_the_new_one_took() {
    let f = Fixture::new();
    let mut old = f.open(1).await;
    let mut new = f.open(2).await;
    new.append(&rows(&[20])).await.unwrap();
    assert_stale(&old.append(&rows(&[10])).await.unwrap_err());
    assert_eq!(f.segment(1).await, (2, vec![20]));
    // It stays stopped, and writes nothing more.
    let puts = f.store.puts.load(Ordering::Relaxed);
    let e = old.append(&rows(&[10])).await.unwrap_err();
    assert!(e.to_string().contains("is stopped"), "{e}");
    assert_eq!(f.store.puts.load(Ordering::Relaxed), puts);
}

#[tokio::test]
async fn the_old_receiver_stops_when_its_name_was_read_and_deleted() {
    let f = Fixture::new();
    let mut old = f.open(1).await;
    let mut new = f.open(2).await;
    new.append(&rows(&[20])).await.unwrap();
    new.append(&rows(&[21])).await.unwrap();
    f.store.inner.delete(&f.path(1)).await.unwrap();
    // The name is free again, so the write itself lands; the listing after it finds segment 2.
    assert_stale(&old.append(&rows(&[10])).await.unwrap_err());
    assert_eq!(f.segment(1).await, (1, vec![10]));
}

#[tokio::test]
async fn late_writes_of_the_old_receiver_are_kept() {
    let f = Fixture::new();
    let mut old = f.open(1).await;
    let mut new = f.open(2).await;
    old.append(&rows(&[10])).await.unwrap();
    old.append(&rows(&[11])).await.unwrap();
    assert_eq!(new.append(&rows(&[20])).await.unwrap(), 3);
    assert_eq!(f.segment(1).await, (1, vec![10]));
    assert_eq!(f.segment(2).await, (1, vec![11]));
    assert_eq!(f.segment(3).await, (2, vec![20]));
    assert_stale(&old.append(&rows(&[12])).await.unwrap_err());
}

#[tokio::test]
async fn a_newer_segment_behind_a_late_write_stops_the_receiver() {
    let f = Fixture::new();
    let mut first = f.open(1).await;
    let mut second = f.open(2).await;
    first.append(&rows(&[10])).await.unwrap();
    f.open(3).await.append(&rows(&[30])).await.unwrap();
    assert_stale(&second.append(&rows(&[20])).await.unwrap_err());
    assert!(!f.exists(3).await);
}

#[tokio::test]
async fn an_old_receiver_cannot_open_the_lane() {
    let f = Fixture::new();
    f.open(2).await;
    assert_stale(&f.open_at(1, None).await.unwrap_err());
}

#[tokio::test]
async fn two_writers_of_one_generation_are_a_hard_error() {
    let f = Fixture::new();
    let mut a = f.open(1).await;
    let mut b = f.open(1).await;
    a.append(&rows(&[1])).await.unwrap();
    let e = b.append(&rows(&[2])).await.unwrap_err();
    assert!(
        e.to_string().contains("twice with different contents"),
        "{e}"
    );
}

#[tokio::test]
async fn a_lost_response_is_retried_at_the_same_name() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    f.store.set(Fault::LandThenError);
    assert_eq!(w.append(&rows(&[1])).await.unwrap(), 1);
    assert_eq!(f.segment(1).await, (1, vec![1]));
    assert!(!f.exists(2).await);
    assert_eq!(w.append(&rows(&[2])).await.unwrap(), 2);
}

#[tokio::test]
async fn a_store_that_stays_down_stops_the_writer() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    let puts = f.store.puts.load(Ordering::Relaxed);
    f.store.set(Fault::Fail);
    assert!(w.append(&rows(&[1])).await.is_err());
    let sent = f.store.puts.load(Ordering::Relaxed) - puts;
    assert_eq!(sent, u64::from(WRITE_TRIES));
    // One second, then two.
    assert_eq!(f.clock.slept(), Duration::from_secs(3));
    // The failed write may still land, so no later one may pass it.
    f.store.set(Fault::None);
    assert!(w.append(&rows(&[2])).await.is_err());
    assert!(!f.exists(1).await);
}

#[tokio::test]
async fn a_dropped_append_stops_the_writer() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    f.store.set(Fault::Hang);
    {
        let batches = rows(&[1]);
        let append = std::pin::pin!(w.append(&batches));
        assert!(poll_immediate(append).await.is_none());
    }
    f.store.set(Fault::None);
    let e = w.append(&rows(&[2])).await.unwrap_err();
    assert!(e.to_string().contains("is stopped"), "{e}");
}

#[tokio::test]
async fn segments_the_manifest_counts_on_must_exist() {
    let f = Fixture::new();
    // An offset of 0 needs nothing yet.
    f.open_at(1, Some(0)).await.unwrap();
    assert_data_loss(&f.open_at(2, Some(2)).await.unwrap_err(), "is missing");
    let empty = Fixture::new();
    assert_data_loss(&empty.open_at(2, Some(1)).await.unwrap_err(), "is missing");
    assert!(!empty.exists(0).await);
}

#[tokio::test]
async fn a_damaged_highest_segment_is_data_loss() {
    let f = Fixture::new();
    f.open(1).await.append(&rows(&[1])).await.unwrap();
    let mut bytes = f.bytes(1).await.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    f.store.inner.put(&f.path(1), bytes.into()).await.unwrap();
    assert_data_loss(&f.open_at(2, None).await.unwrap_err(), "is damaged");
}

#[tokio::test]
async fn a_segment_copied_to_another_name_is_data_loss() {
    let f = Fixture::new();
    f.open(1).await;
    let bytes = f.bytes(0).await;
    f.store.inner.put(&f.path(1), bytes.into()).await.unwrap();
    let e = f.open_at(2, None).await.unwrap_err();
    assert_data_loss(&e, "holds another segment's contents");
}

#[tokio::test]
async fn a_last_segment_with_rows_gets_an_empty_one_behind_it() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    w.append(&rows(&[1])).await.unwrap();
    assert_eq!(w.last_size(), f.bytes(1).await.len() as u64);
    assert!(w.roll().await.unwrap());
    // Not committed yet, so it stays.
    w.delete_below(1).await.unwrap();
    assert!(!f.exists(0).await && f.exists(1).await);
    // The highest one stays, also when the offset is past it.
    w.delete_below(3).await.unwrap();
    assert!(!f.exists(1).await);
    assert_eq!(f.segment(2).await, (1, vec![]));
    // An empty one stays, and the lane goes on behind it.
    assert!(!w.roll().await.unwrap());
    assert_eq!(w.append(&rows(&[2])).await.unwrap(), 3);
}

/// A paused old receiver creates a deleted name again. It confirms nothing, and its rows go.
#[tokio::test]
async fn a_name_created_again_is_deleted_with_the_lane_idle() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    w.append(&rows(&[1])).await.unwrap();
    let old = f.bytes(1).await;
    w.roll().await.unwrap();
    w.delete_below(3).await.unwrap();
    f.store.inner.put(&f.path(1), old.into()).await.unwrap();
    assert!(!w.roll().await.unwrap());
    w.delete_below(3).await.unwrap();
    assert!(!f.exists(1).await && f.exists(2).await);
}

#[tokio::test]
async fn a_roll_that_cannot_write_deletes_nothing() {
    let f = Fixture::new();
    let mut w = f.open(1).await;
    w.append(&rows(&[1])).await.unwrap();
    f.store.set(Fault::Fail);
    assert!(w.roll().await.is_err());
    assert!(f.exists(1).await);
}
