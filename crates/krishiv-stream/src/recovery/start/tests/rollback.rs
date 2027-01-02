// SPDX-License-Identifier: Apache-2.0
//! What starts restore and replay after a rollback: a start that named its checkpoint, crashes
//! around it, and an operator's fence that has to carry it over a damaged entry.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;

use super::token::{checkpoint_after, head_of, naming, operator, refused_as, with_token};
use super::*;
use crate::log_entry::OperatorBody;
use crate::recovery::replay::ConfSource;
use crate::recovery::{DamagedHead, NamedOutcome, NamedStart, RootSink, fence_damaged};

const LOWER: &str = "KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN";

/// The record of `epoch`, written by the run whose `start` entry is at `start_slot`.
async fn put_record_of(store: &InMemory, start_slot: u64, epoch: u64, prev: u64) {
    let header = RecordHeader::new(start_slot, Some(EpochId(prev)));
    let bytes = encode_record(&one_source_record(epoch), &header, W).unwrap();
    put_raw(store, &record_path(EpochId(epoch)), bytes).await;
}

/// `checkpoint_after` with its record, which follows `prev`.
pub(super) async fn checkpoint_of(
    store: &InMemory,
    log: &CheckpointLog,
    start_slot: u64,
    epoch: u64,
    prev: u64,
) {
    put_record_of(store, start_slot, epoch, prev).await;
    checkpoint_after(log, epoch).await;
}

/// Checkpoints 1 and 2 and the record of epoch 3 of a first update, then a fence with token 5 at
/// slot 3.
async fn fenced() -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = ran(&[1, 2]).await;
    put_record(&store, 3, Some(2)).await;
    operator(&log, 5, false).await;
    (store, log)
}

/// `fenced`, then the start with token 5 that named checkpoint 2, at slot 4.
async fn rolled_back() -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = fenced().await;
    assert_eq!(named(&log, 5, 2).await.start_slot, 4);
    (store, log)
}

/// A named start that has to be accepted.
async fn named(log: &CheckpointLog, token: u64, expected: u64) -> Started {
    let (outcome, r) = start_named(log, &naming(token, expected), &Fake::default()).await;
    let started = r.unwrap().unwrap();
    assert_eq!(outcome, NamedOutcome::Started);
    *started
}

/// An unnamed start that has to be accepted.
async fn unnamed(log: &CheckpointLog, token: u64) -> Started {
    start(log, &with_token(token), &Fake::default())
        .await
        .unwrap()
}

/// The slot, epoch and token of the rollback a header carries.
fn rollback(h: &EntryHeader) -> (Option<u64>, Option<u64>, Option<u64>) {
    (h.rollback_slot, h.rollback_epoch, h.rollback_token)
}

/// The restored epoch, the replayed ones and the first new one.
fn plan(s: &Started) -> (u64, Vec<u64>, u64) {
    let chain = s.replay.chain.iter().map(|e| e.0).collect();
    let restored = s.restored.as_ref().unwrap().epoch.0;
    (restored, chain, s.replay.first_new.0)
}

/// The operator's fence with `token` over the damaged entry at `slot`; the last named start asked
/// for checkpoint `last.0` with token `last.1`. Every sink stores no mark and accepts repeats.
fn over(slot: u64, token: u64, last: (u64, u64)) -> DamagedHead {
    DamagedHead {
        slot,
        token,
        update_id: None,
        last_named: Some(NamedStart {
            epoch: last.0,
            token: last.1,
        }),
        sinks: manifest(1, 0)
            .sinks
            .into_keys()
            .map(|id| RootSink {
                id,
                stores_mark: false,
                accept_repeats: true,
            })
            .collect(),
    }
}

#[tokio::test]
async fn unnamed_restarts_after_a_rollback_skip_the_replaced_runs_records() {
    let (_, log) = rolled_back().await;
    // Two crashes before the first checkpoint.
    for (slot, generation) in [(5, 2), (6, 3)] {
        let s = unnamed(&log, 5).await;
        assert_eq!((s.start_slot, s.generation), (slot, generation));
        assert_eq!(rollback(&s.start_header), (Some(4), Some(2), Some(5)));
        assert_eq!(plan(&s), (2, vec![], 4));
        assert_eq!(s.fall_back, None);
    }
}

#[tokio::test]
async fn late_records_of_the_new_update_are_replayed() {
    let (store, log) = rolled_back().await;
    // Before its first checkpoint: epoch 4 follows checkpoint 2, not the replaced epoch 3.
    put_record_of(&store, 4, 4, 2).await;
    let s = unnamed(&log, 5).await;
    assert_eq!(plan(&s), (2, vec![4], 5));
    assert_eq!(s.replay.conf, ConfSource::Record(EpochId(4)));
    // And after it.
    checkpoint_after(&log, 4).await;
    put_record_of(&store, 5, 5, 4).await;
    let s = unnamed(&log, 5).await;
    assert_eq!(plan(&s), (4, vec![5], 6));
    assert_eq!(rollback(&s.start_header), (Some(4), Some(2), Some(5)));
}

#[tokio::test]
async fn the_first_checkpoint_after_a_rollback_can_fall_back_to_the_named_one() {
    let (store, log) = rolled_back().await;
    checkpoint_of(&store, &log, 4, 4, 2).await;
    let fake = Fake {
        bad: HashMap::from([(handle(4), Bad::Damaged)]),
        ..Fake::default()
    };
    let s = start(&log, &with_token(5), &fake).await.unwrap();
    assert!(s.fall_back.is_some());
    assert_eq!(s.b_max, Some(4));
    assert_eq!(plan(&s), (2, vec![4], 5));
}

#[tokio::test]
async fn a_second_rollback_to_the_same_checkpoint_skips_the_update_between() {
    let (store, log) = rolled_back().await;
    put_record_of(&store, 4, 4, 2).await;
    operator(&log, 6, false).await;
    let s = named(&log, 6, 2).await;
    assert_eq!(s.start_slot, 6);
    assert_eq!(rollback(&s.start_header), (Some(6), Some(2), Some(6)));
    assert_eq!(plan(&s), (2, vec![], 5));
    // Nor does a restart of it.
    assert_eq!(plan(&unnamed(&log, 6).await), (2, vec![], 5));
}

#[tokio::test]
async fn a_rollback_takes_its_confs_from_the_checkpoints_record() {
    let (store, log) = fenced().await;
    let s = named(&log, 5, 2).await;
    assert_eq!(s.replay.conf, ConfSource::Checkpoint(EpochId(2)));
    let conf = s.conf_record.unwrap();
    assert_eq!(conf.record, one_source_record(2));
    // Without that record the start is refused, although the skipped record 3 has confs too.
    let path = Path::from(format!("q/{}", record_path(EpochId(2))));
    store.delete(&path).await.unwrap();
    refused_as(
        start(&log, &with_token(5), &Fake::default()).await,
        "epochs/2.json",
    );
}

#[tokio::test]
async fn a_named_start_refused_after_its_entry_can_be_sent_again() {
    let (_, log) = fenced().await;
    let fake = Fake {
        bad: HashMap::from([(handle(2), Bad::Damaged)]),
        ..Fake::default()
    };
    let (outcome, r) = start_named(&log, &naming(5, 2), &fake).await;
    assert!(r.is_err());
    assert_eq!(outcome, NamedOutcome::Started, "its entry stays");
    let (slot, head) = head_of(&log).await;
    assert_eq!((slot, head.generation), (4, Some(1)));
    assert!(log.end(1).await.unwrap().is_some());
    let s = named(&log, 5, 2).await;
    assert_eq!((s.start_slot, s.generation), (5, 2));
    assert_eq!(rollback(&s.start_header), (Some(4), Some(2), Some(5)));
    assert_eq!(plan(&s), (2, vec![], 4));
}

#[tokio::test]
async fn a_fence_over_a_damaged_checkpoint_keeps_the_rollback() {
    let (store, log) = rolled_back().await;
    checkpoint_of(&store, &log, 4, 4, 2).await;
    put_record_of(&store, 4, 5, 4).await;
    put_raw(&store, &entry_path(6), b"not an entry".to_vec()).await;
    let f = fence_damaged(&log, &over(6, 6, (2, 5))).await.unwrap();
    assert_eq!(rollback(&f.header), (Some(4), Some(2), Some(5)));
    assert_eq!(f.header.rebuilt_slot, Some(7));
    // Record 3 of the replaced update stays skipped, record 5 is the new one's.
    let s = unnamed(&log, 6).await;
    assert_eq!(rollback(&s.start_header), (Some(4), Some(2), Some(5)));
    assert_eq!(plan(&s), (4, vec![5], 6));
}

#[tokio::test]
async fn a_fence_over_the_damaged_named_start_stores_the_rollback() {
    let (store, log) = fenced().await;
    put_raw(&store, &entry_path(4), b"not an entry".to_vec()).await;
    // The log lost which checkpoint was named: a repeat cannot tell whether it started.
    let (outcome, r) = start_named(&log, &naming(5, 2), &Fake::default()).await;
    assert!(r.is_err());
    assert_eq!(outcome, NamedOutcome::Unknown);
    let f = fence_damaged(&log, &over(4, 6, (2, 5))).await.unwrap();
    assert_eq!(f.slot, 5);
    assert_eq!(rollback(&f.header), (Some(5), Some(2), Some(5)));
    // The failed plan's record 3 stays skipped, for an unnamed start and for the same name.
    assert_eq!(plan(&unnamed(&log, 6).await), (2, vec![], 4));
    assert_eq!(plan(&named(&log, 6, 2).await), (2, vec![], 4));
}

#[tokio::test]
async fn markers_of_the_replaced_run_are_not_trusted_after_a_fence() {
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, "commits/2", b"x".to_vec()).await;
    break_header(&store, 2).await;
    let f = fence_damaged(&log, &over(2, 6, (1, 5))).await.unwrap();
    assert_eq!(rollback(&f.header), (Some(3), Some(1), Some(5)));
    assert_eq!(plan(&unnamed(&log, 6).await), (1, vec![], 3));
    // The second start after the rollback finds the same marker.
    assert_eq!(plan(&unnamed(&log, 6).await), (1, vec![], 3));
}

#[tokio::test]
async fn a_newer_fence_before_the_first_call_refuses_it() {
    let (_, log) = fenced().await;
    operator(&log, 6, false).await;
    let (outcome, r) = start_named(&log, &naming(5, 2), &Fake::default()).await;
    assert_eq!(outcome, NamedOutcome::NotStarted);
    refused_as(r, LOWER);
    assert_eq!(log.slots(None).await.unwrap(), [0, 1, 2, 3, 4]);
    let s = named(&log, 6, 2).await;
    assert_eq!(rollback(&s.start_header), (Some(5), Some(2), Some(6)));
}

#[tokio::test]
async fn a_fence_after_the_first_calls_entry_keeps_the_pair() {
    let (_, log) = rolled_back().await;
    operator(&log, 6, false).await;
    let (_, head) = head_of(&log).await;
    assert_eq!(rollback(&head), (Some(4), Some(2), Some(5)));
    let (_, r) = start_named(&log, &naming(5, 2), &Fake::default()).await;
    refused_as(r, LOWER);
    assert_eq!(plan(&named(&log, 6, 2).await), (2, vec![], 4));
}

/// Checks during which an operator's fence with token 6 takes a slot.
struct FencedMeanwhile {
    inner: Fake,
    store: Arc<InMemory>,
    /// The plan check in which the fence lands, counted from 0.
    at: usize,
    /// The fence's slot and the header of the entry below it.
    above: (u64, EntryHeader),
    calls: AtomicUsize,
}

impl FencedMeanwhile {
    /// After `ran(&[1, 2])`: the fence lands before the start takes its slot.
    fn before_the_start(store: Arc<InMemory>) -> Self {
        Self {
            inner: Fake::default(),
            store,
            at: 0,
            above: (3, headers(&[1, 2]).pop().unwrap()),
            calls: AtomicUsize::new(0),
        }
    }

    /// Writes the fence at its slot.
    fn land(&self) {
        let (slot, below) = &self.above;
        let header = EntryHeader::operator(Some(below), 6);
        let body = EntryBody::Fence(OperatorBody { update_id: None });
        let bytes = encode_entry(&header, &body, W).unwrap();
        put_raw(&self.store, &entry_path(*slot), bytes)
            .now_or_never()
            .expect("the in-memory store never waits");
    }
}

impl StartChecks for FencedMeanwhile {
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == self.at {
            self.land();
        }
        self.inner.check_plan(manifest)
    }

    fn check_fall_back(&self, restored: &Manifest, cleaned_past: bool) -> Result<(), KrishivError> {
        self.inner.check_fall_back(restored, cleaned_past)
    }

    fn ancestry_depth(&self, snapshot: &StateSnapshot) -> Option<u16> {
        self.inner.ancestry_depth(snapshot)
    }

    fn verify(
        &self,
        snapshot: &StateSnapshot,
        depth: VerifyDepth,
    ) -> impl Future<Output = Result<(), VerifyError>> + Send {
        self.inner.verify(snapshot, depth)
    }
}

#[tokio::test]
async fn a_fence_that_takes_a_paused_starts_slot_refuses_it() {
    let (store, log) = ran(&[1, 2]).await;
    let checks = FencedMeanwhile::before_the_start(store);
    let r = start(&log, &with_token(5), &checks).await;
    assert_eq!(checks.calls.load(Ordering::Relaxed), 1);
    refused_as(r, LOWER);
    wrote_nothing(&log, &[0, 1, 2, 3], 0).await;
    // A start with the fence's token looks again and takes the next slot.
    let (store, log) = ran(&[1, 2]).await;
    let checks = FencedMeanwhile::before_the_start(store);
    let s = start(&log, &with_token(6), &checks).await.unwrap();
    assert_eq!((s.start_slot, s.generation), (4, 1));
}

#[tokio::test]
async fn a_fence_after_a_paused_starts_entry_ends_that_start() {
    let (store, log) = ran(&[1, 2]).await;
    let entry = EntryHeader::start(headers(&[1, 2]).last(), Some(5), 1);
    let checks = FencedMeanwhile {
        at: 1,
        above: (4, entry),
        ..FencedMeanwhile::before_the_start(store)
    };
    let r = start(&log, &with_token(5), &checks).await;
    assert_eq!(checks.calls.load(Ordering::Relaxed), 2);
    refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.REPLACED");
    // Its entry and generation stay, with an end that says it failed, and nothing follows them.
    wrote_nothing(&log, &[0, 1, 2, 3, 4], 1).await;
    let end = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(matches!(end.reason, EndReason::Failed { .. }), "{end:?}");
    // The next start needs the fence's token and restores the same checkpoint.
    refused_as(start(&log, &with_token(5), &Fake::default()).await, LOWER);
    let s = start(&log, &with_token(6), &Fake::default()).await.unwrap();
    assert_eq!((s.start_slot, s.generation), (5, 2));
    assert_eq!(s.restored.map(|m| m.epoch.0), Some(2));
}
