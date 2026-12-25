// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink ledger over an in-memory checkpoint and a sink that records its calls: what
//! a start commits again, which markers it writes, how groups close, and when `recover` runs.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_types::stream::TaskId;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::context::StreamTaskContext;
use crate::generation::{FallBack, GenerationRestore, VerifyDepth};
use crate::log_entry::{EntryBody, EntryHeader, StartBody, entry_path};
use crate::manifest::tests::sample;
use crate::recovery::replay::{ConfSource, Replay, ReplayFiles};
use crate::recovery::{FailedStarts, FormatVersions};
use crate::sink::{StreamCommitOutcome, StreamSinkWriter};

const W: WriterId = WriterId([5; 16]);
const Q: QueryId = QueryId(7);
/// The generation that starts; the restored manifest is of generation 3.
const GEN: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    /// `c`, the epochs of its transactions, `committed_through`, `recovered`, `has_files`.
    Commit(u64, Vec<u64>, Option<u64>, bool, bool),
    /// `committed_through`, the floor, the epochs of `keep`.
    Recover(Option<u64>, Option<(u32, u64)>, Vec<u64>),
}

#[derive(Debug)]
struct Recorder {
    delivery: Delivery,
    calls: Mutex<Vec<Call>>,
    /// The next commit fails.
    fail: Mutex<bool>,
}

impl Recorder {
    fn new(delivery: Delivery) -> Arc<Self> {
        Arc::new(Self {
            delivery,
            calls: Mutex::new(Vec::new()),
            fail: Mutex::new(false),
        })
    }

    fn take(&self) -> Vec<Call> {
        std::mem::take(&mut lock(&self.calls))
    }
}

fn epochs(txns: &[PreparedTxn]) -> Vec<u64> {
    txns.iter().map(|t| t.epoch.0).collect()
}

impl StreamSink for Recorder {
    fn delivery(&self) -> Delivery {
        self.delivery
    }

    fn writer(&self, _: &StreamTaskContext) -> krishiv_exec::Result<Box<dyn StreamSinkWriter>> {
        Err(internal("no writer in this test".to_owned()))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, krishiv_exec::Result<StreamCommitOutcome>> {
        async move {
            if std::mem::take(&mut *lock(&self.fail)) {
                return Err(internal("the sink failed".to_owned()));
            }
            lock(&self.calls).push(Call::Commit(
                key.c.0,
                epochs(&txns),
                key.committed_through.map(|e| e.0),
                key.recovered,
                key.recovered_set_has_files,
            ));
            Ok(if any_files(&txns) {
                StreamCommitOutcome::Committed
            } else {
                StreamCommitOutcome::SkippedEmpty
            })
        }
        .boxed()
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        generation: u32,
        committed_through: Option<EpochId>,
        floor: Option<(u32, EpochId)>,
        keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        assert_eq!(generation, GEN);
        lock(&self.calls).push(Call::Recover(
            committed_through.map(|e| e.0),
            floor.map(|(g, e)| (g, e.0)),
            epochs(keep),
        ));
        async { Ok(()) }.boxed()
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        async { Ok(()) }.boxed()
    }
}

fn log() -> (Arc<InMemory>, CheckpointLog) {
    let store = Arc::new(InMemory::new());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    (store, CheckpointLog::new(root, W))
}

fn id() -> SinkId {
    SinkId::default_single()
}

fn plan(sink: &Arc<Recorder>) -> PlanSinks {
    BTreeMap::from([(id(), Arc::clone(sink) as Arc<dyn StreamSink>)])
}

fn txn(epoch: u64, generation: u32) -> PreparedTxn {
    PreparedTxn {
        sink_id: id(),
        epoch: EpochId(epoch),
        generation,
        format_version: 1,
        has_file_actions: true,
        payload: TxnPayload::Staged(Arc::from(format!("e{epoch}"))),
    }
}

fn ack(epoch: u64, prepared: Vec<PreparedTxn>) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(epoch),
        generation: GEN,
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        source_positions: Vec::new(),
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        state: Vec::new(),
        prepared,
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        rows_in: 0,
        rows_out: 0,
    }
}

/// A start that restored a manifest of `epoch`, generation 3, with one sink.
fn restored(epoch: u64, groups: &[(u64, &[u64])], open: &[u64]) -> Started {
    let mut m = sample();
    m.epoch = EpochId(epoch);
    m.generation = 3;
    m.staged_cleanup_floor = None;
    m.sinks = BTreeMap::from([(
        id(),
        SinkManifest {
            committed_through: Some(EpochId(2)),
            groups: groups
                .iter()
                .map(|(c, txns)| SinkGroup {
                    c: EpochId(*c),
                    txns: txns.iter().map(|e| txn(*e, 3)).collect(),
                })
                .collect(),
            open: open.iter().map(|e| txn(*e, 3)).collect(),
            removed: false,
        },
    )]);
    Started {
        generation: GEN,
        start_slot: 1,
        start_header: EntryHeader::start(None, None, GEN),
        verify: VerifyDepth::Full,
        b_max: Some(epoch),
        restored: Some(m),
        fall_back: None,
        failed_starts: FailedStarts {
            count: 0,
            last_cause: None,
        },
        depth: 0,
        background: None,
        replay: Replay {
            chain: Vec::new(),
            skipped: Vec::new(),
            first_new: EpochId(epoch + 1),
            follows: Some(EpochId(epoch)),
            start_offsets: BTreeMap::new(),
            conf: ConfSource::Checkpoint(EpochId(epoch)),
        },
        replay_files: ReplayFiles::default(),
        conf_record: None,
        formats: FormatVersions::default(),
    }
}

fn fresh() -> Started {
    let mut s = restored(1, &[], &[]);
    s.restored = None;
    s.b_max = None;
    s
}

/// The restored manifest is `epoch`, the damaged ones above it reach `b_max`.
fn fell_back(epoch: u64, b_max: u64, open: &[u64]) -> Started {
    let mut s = restored(epoch, &[], open);
    s.b_max = Some(b_max);
    s.fall_back = Some(FallBack {
        skipped: Vec::new(),
        b_max,
        cleanup_floor: 0,
    });
    s
}

async fn open(
    log: &CheckpointLog,
    started: &Started,
    sink: &Arc<Recorder>,
    every: Option<u32>,
) -> SinkLedger {
    SinkLedger::open(log, started, Q, plan(sink), every)
        .await
        .unwrap()
}

fn listed(sinks: &BTreeMap<SinkId, SinkManifest>) -> (Vec<(u64, Vec<u64>)>, Vec<u64>) {
    let e = &sinks[&id()];
    let groups = e.groups.iter().map(|g| (g.c.0, epochs(&g.txns)));
    (groups.collect(), epochs(&e.open))
}

#[tokio::test]
async fn a_fresh_query_commits_nothing_and_recovers_at_its_first_commit() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let ledger = open(&log, &fresh(), &sink, Some(1)).await;
    assert_eq!(ledger.committed(), None);
    assert_eq!(sink.take(), []);

    let a = ack(1, vec![txn(1, GEN)]);
    let m = ledger.manifest_sinks(EpochId(1), &[&a]).unwrap();
    assert_eq!(listed(&m), (vec![(1, vec![1])], vec![]));
    ledger.commit(EpochId(1)).await.unwrap();
    assert_eq!(
        sink.take(),
        [
            Call::Recover(None, None, vec![]),
            Call::Commit(1, vec![1], None, false, false),
        ]
    );

    let a = ack(2, vec![txn(2, GEN)]);
    ledger.manifest_sinks(EpochId(2), &[&a]).unwrap();
    ledger.commit(EpochId(2)).await.unwrap();
    assert_eq!(
        sink.take(),
        [Call::Commit(2, vec![2], Some(1), false, false)]
    );
}

#[tokio::test]
async fn a_start_commits_every_group_without_a_marker_and_the_open_one() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    // Group 4 has its marker, group 6 does not, 7 is still open.
    log.create_marker(EpochId(4)).await.unwrap();
    let started = restored(7, &[(4, &[3, 4]), (6, &[5, 6])], &[7]);
    let ledger = open(&log, &started, &sink, Some(1)).await;
    assert_eq!(
        sink.take(),
        [
            Call::Commit(6, vec![5, 6], Some(4), true, true),
            Call::Commit(7, vec![7], Some(6), true, true),
        ]
    );
    assert_eq!(ledger.committed(), Some(EpochId(7)));
    for c in [6, 7] {
        assert!(matches!(log.marker(EpochId(c)).await, Ok(Some(Ok(_)))));
    }

    // `recover` waits for a manifest of this generation and gets the values from before the
    // commits: every transaction the manifest named is kept.
    let a = ack(8, vec![txn(8, GEN)]);
    ledger.manifest_sinks(EpochId(8), &[&a]).unwrap();
    assert_eq!(sink.take(), []);
    ledger.commit(EpochId(8)).await.unwrap();
    assert_eq!(
        sink.take(),
        [
            Call::Recover(Some(4), None, vec![3, 4, 5, 6, 7]),
            Call::Commit(8, vec![8], Some(7), false, false),
        ]
    );
}

#[tokio::test]
async fn a_committed_manifest_is_not_committed_again() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    log.create_marker(EpochId(7)).await.unwrap();
    let ledger = open(&log, &restored(7, &[(7, &[7])], &[]), &sink, Some(1)).await;
    assert_eq!(sink.take(), []);
    assert_eq!(ledger.committed(), Some(EpochId(7)));
}

#[tokio::test]
async fn a_damaged_marker_counts_as_absent_and_is_left() {
    let (store, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let path = Path::from(format!("q/{}", crate::marker::marker_path(EpochId(7))));
    store
        .put(&path, PutPayload::from_static(b"damaged"))
        .await
        .unwrap();
    open(&log, &restored(7, &[(7, &[7])], &[]), &sink, Some(1)).await;
    assert_eq!(sink.take(), [Call::Commit(7, vec![7], Some(2), true, true)]);
    assert!(matches!(log.marker(EpochId(7)).await, Ok(Some(Err(_)))));
}

#[tokio::test]
async fn a_failed_commit_writes_no_marker_and_the_next_start_commits() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let started = restored(7, &[(7, &[7])], &[]);
    *lock(&sink.fail) = true;
    assert!(
        SinkLedger::open(&log, &started, Q, plan(&sink), Some(1))
            .await
            .is_err()
    );
    assert!(matches!(log.marker(EpochId(7)).await, Ok(None)));
    open(&log, &started, &sink, Some(1)).await;
    assert_eq!(sink.take(), [Call::Commit(7, vec![7], Some(2), true, true)]);
}

#[tokio::test]
async fn after_a_fall_back_the_open_transactions_wait_for_a_manifest_above_all() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let started = fell_back(7, 9, &[7]);
    let record = GenerationRestore {
        restored_from: Some(7),
        fall_back: started.fall_back.clone(),
    };
    log.create_restore(GEN, &record).await.unwrap();
    let ledger = open(&log, &started, &sink, Some(5)).await;
    assert_eq!(sink.take(), []);
    assert_eq!(ledger.committed(), None);
    assert_eq!(ledger.staged_cleanup_floor(), Some((GEN - 1, EpochId(9))));
    let refused = ack(9, vec![txn(9, GEN)]);
    assert!(ledger.manifest_sinks(EpochId(9), &[&refused]).is_err());
    // A stop before that manifest commits nothing, and deletes nothing either.
    for epoch in [7, 9] {
        assert!(ledger.commit(EpochId(epoch)).await.is_err());
    }
    assert_eq!(sink.take(), []);

    // The first manifest closes the group, whatever `commit_every` says.
    let a = ack(10, vec![txn(10, GEN)]);
    let m = ledger.manifest_sinks(EpochId(10), &[&a]).unwrap();
    assert_eq!(listed(&m), (vec![(10, vec![7, 10])], vec![]));
    ledger.commit(EpochId(10)).await.unwrap();
    assert_eq!(
        sink.take(),
        [
            Call::Recover(Some(2), Some((GEN - 1, 9)), vec![7]),
            Call::Commit(10, vec![7, 10], Some(2), true, true),
        ]
    );
    // The mark passed the floor, so later manifests drop it.
    assert_eq!(ledger.staged_cleanup_floor(), None);
}

#[tokio::test]
async fn groups_close_at_every_nth_manifest() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let ledger = open(&log, &fresh(), &sink, Some(2)).await;
    let (a, b) = (ack(1, vec![txn(1, GEN)]), ack(2, vec![txn(2, GEN)]));
    let m = ledger.manifest_sinks(EpochId(1), &[&a]).unwrap();
    assert_eq!(listed(&m), (vec![], vec![1]));
    // A finished task's ack is carried on: its transaction is held once.
    let m = ledger.manifest_sinks(EpochId(2), &[&a, &b]).unwrap();
    assert_eq!(listed(&m), (vec![(2, vec![1, 2])], vec![]));
    ledger.commit(EpochId(2)).await.unwrap();
    assert_eq!(
        sink.take()[1..],
        [Call::Commit(2, vec![1, 2], None, false, false)]
    );
}

#[tokio::test]
async fn the_continuous_loop_closes_a_group_at_its_commit() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    let ledger = open(&log, &fresh(), &sink, None).await;
    for e in 1..=3 {
        let a = ack(e, vec![txn(e, GEN)]);
        let m = ledger.manifest_sinks(EpochId(e), &[&a]).unwrap();
        assert_eq!(listed(&m).0, []);
    }
    // Manifest 3 is durable already, but the commit is of epoch 2.
    ledger.commit(EpochId(2)).await.unwrap();
    ledger.commit(EpochId(3)).await.unwrap();
    assert_eq!(
        sink.take()[1..],
        [
            Call::Commit(2, vec![1, 2], None, false, false),
            Call::Commit(3, vec![3], Some(2), false, false),
        ]
    );
}

#[tokio::test]
async fn a_removed_sink_is_not_committed_and_takes_no_transactions() {
    let (_, log) = log();
    let ledger = SinkLedger::open(
        &log,
        &restored(7, &[(6, &[6])], &[7]),
        Q,
        PlanSinks::new(),
        Some(1),
    )
    .await
    .unwrap();
    let m = ledger.manifest_sinks(EpochId(8), &[]).unwrap();
    assert!(m[&id()].removed);
    assert_eq!(listed(&m), (vec![], vec![]));
    let a = ack(9, vec![txn(9, GEN)]);
    assert!(ledger.manifest_sinks(EpochId(9), &[&a]).is_err());
}

#[tokio::test]
async fn an_at_least_once_sink_is_left_out() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::AtLeastOnceRow);
    let ledger = open(&log, &fresh(), &sink, Some(1)).await;
    let mut none = txn(1, GEN);
    none.payload = TxnPayload::None;
    let a = ack(1, vec![none]);
    assert!(ledger.manifest_sinks(EpochId(1), &[&a]).unwrap().is_empty());
    ledger.commit(EpochId(1)).await.unwrap();
    assert_eq!(sink.take(), []);
}

#[tokio::test]
async fn unreadable_manifests_are_left_out_of_the_offsets() {
    let (store, log) = log();
    let mut last = EntryHeader::start(None, None, 0);
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
    });
    assert!(log.create_entry(0, &last, &body).await.unwrap());
    // Slot 2 is epoch 6's, which does not read.
    for (slot, e) in [(1, 5), (3, 7), (4, 8)] {
        let mut m = sample();
        m.epoch = EpochId(e);
        last = EntryHeader::checkpoint(&last, None, 0, m.epoch);
        let body = EntryBody::Checkpoint(Box::new(m));
        assert!(log.create_entry(slot, &last, &body).await.unwrap());
    }
    let path = Path::from(format!("q/{}", entry_path(2)));
    store
        .put(&path, PutPayload::from_static(b"damaged"))
        .await
        .unwrap();
    let offsets = manifest_offsets(&log, EpochId(7)).await.unwrap();
    let found: Vec<u64> = offsets.keys().map(|e| e.0).collect();
    assert_eq!(found, [5, 7]);
}

#[tokio::test]
async fn after_a_rollback_the_markers_of_its_checkpoint_do_not_count() {
    let (_, log) = log();
    let sink = Recorder::new(Delivery::ExactlyOnce);
    log.create_marker(EpochId(7)).await.unwrap();
    let mut started = restored(7, &[(7, &[7])], &[]);
    started.start_header = EntryHeader::start(None, Some(5), GEN).with_rollback(1, 7, 5);
    let ledger = open(&log, &started, &sink, Some(1)).await;
    // The sink is asked again; its own mark decides whether the rows are there.
    assert_eq!(sink.take(), [Call::Commit(7, vec![7], Some(2), true, true)]);
    assert_eq!(ledger.committed(), Some(EpochId(7)));
}
