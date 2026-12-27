// SPDX-License-Identifier: Apache-2.0
//! Whole runs of a stateless query over an object-store checkpoint: a first run, a restart, a
//! failed `foreachBatch` replayed, a cancel, and the refusals at start.

mod stateful;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, FutureExt as _};
use krishiv_memory::SystemClock;
use krishiv_plan_codec::ReaderFeatures;
use krishiv_state::StateSnapshot;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{QueryId, SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::context::StreamTaskContext;
use crate::coordinator::drive::{OperatorNoData, Progress};
use crate::coordinator::store::CheckpointStore;
use crate::generation::{OnCorruptCheckpoint, VerifyDepth, VerifyOutcome};
use crate::local::tests::{rows, runtime, sink_id, values};
use crate::lower::tests::{leaf, lowered};
use crate::recovery::{VerifyError, WriterClaim};
use crate::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSinkWriter, TxnPayload,
};
use crate::sinks::foreach::ForeachBatchSink;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::source::{ReadUnit, SplitReader, StreamSource};
use crate::source_ids::PlanSources;
use crate::sources::memory::MemorySource;

struct Checks;

impl StartChecks for Checks {
    fn check_plan(&self, _manifest: &Manifest) -> Result<(), KrishivError> {
        Ok(())
    }

    fn check_fall_back(&self, _: &Manifest, _: bool) -> Result<(), KrishivError> {
        Ok(())
    }

    fn ancestry_depth(&self, _snapshot: &StateSnapshot) -> Option<u16> {
        None
    }

    async fn verify(&self, _: &StateSnapshot, _: VerifyDepth) -> Result<(), VerifyError> {
        Ok(())
    }
}

impl RunState for Checks {}

/// The real clock, with every warning kept.
#[derive(Default)]
struct Env {
    warns: Mutex<Vec<String>>,
}

impl DriverEnv for Env {
    fn now_ms(&self) -> i64 {
        1_765_000_000_000
    }

    fn sleep_until(&self, _at_ms: i64) -> BoxFuture<'_, ()> {
        tokio::task::yield_now().boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, _progress: Progress) {}

    fn warn(&self, message: &str) {
        self.warns.lock().unwrap().push(message.to_owned());
    }

    fn info(&self, _message: &str) {}
}

/// One checkpoint and one source, kept across the runs of a test.
struct Query {
    source: Arc<MemorySource>,
    root: CheckpointRoot,
}

impl Query {
    fn new() -> Self {
        let schema = rows(&[]).schema();
        Self {
            source: Arc::new(MemorySource::new(SourceId(0), schema)),
            root: CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q")),
        }
    }

    fn run(&self, sink: Arc<dyn StreamSink>, trigger: StreamTrigger) -> QueryRun {
        let source: Arc<dyn crate::source::StreamSource> = Arc::<MemorySource>::clone(&self.source);
        let (query, executor) = runtime();
        QueryRun {
            lowered: lowered(leaf(), source, vec![0]).unwrap(),
            sink,
            sink_id: sink_id(),
            trigger,
            source: SourceFacts {
                id: SourceId(0),
                name: "memory".to_owned(),
                supports_available_now: true,
                read_limit: None,
            },
            limit: ReadLimit::All,
            parallelism: 2,
            settings: BTreeMap::new(),
            spark_line: "4.2".to_owned(),
            root: self.root.clone(),
            metadata: CheckpointMetadata {
                query_id: QueryId(7),
                created_at_ms: 1,
            },
            start: StartConfig {
                on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
                verify_state: VerifyDepth::Structure,
                max_failed_starts: 100,
                max_ancestors: 64,
                destructive_hold_back: false,
                state_format_version: 1,
                state_backends: vec!["memory".to_owned()],
                key_group_hash: 1,
                key_groups: 128,
                plan_features: ReaderFeatures::all(),
                sources: PlanSources::Unnamed(1),
                started_at_ms: 1_765_000_000_000,
                claim: WriterClaim::default(),
            },
            key_group_ranges: 2,
            plan_features: BTreeSet::new(),
            query,
            executor,
            clock: Arc::new(SystemClock::default()),
        }
    }

    async fn available_now(&self, sink: Arc<dyn StreamSink>) -> Result<DriveEnd, KrishivError> {
        let run = self.run(sink, StreamTrigger::AvailableNow);
        run_query(run, &Checks, &Env::default(), |_| {}).await
    }

    async fn names(&self, folder: &str) -> Vec<String> {
        let store: &dyn CheckpointStore = &self.root;
        store.list(folder).await.unwrap()
    }

    async fn end(&self, generation: u32) -> GenerationEnd {
        let log = CheckpointLog::new(self.root.clone(), WriterId::random());
        log.end(generation).await.unwrap().unwrap().unwrap()
    }
}

/// A `foreachBatch` that keeps every batch it is given and fails while `fail` is set.
#[derive(Default)]
struct Calls {
    seen: Mutex<Vec<(u64, Vec<i64>)>>,
    fail: AtomicBool,
}

impl Calls {
    fn sink(self: &Arc<Self>) -> Arc<dyn StreamSink> {
        let calls = Arc::clone(self);
        Arc::new(ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |epoch: u64, batches: &[RecordBatch]| {
                let mut rows = values(batches);
                rows.sort_unstable();
                calls.seen.lock().unwrap().push((epoch, rows));
                if calls.fail.load(Ordering::SeqCst) {
                    return Err("the function failed".to_owned());
                }
                Ok(())
            }),
        ))
    }

    fn seen(&self) -> Vec<(u64, Vec<i64>)> {
        self.seen.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn a_restart_continues_after_the_last_manifest() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2])).unwrap();
    let end = query.available_now(calls.sink()).await.unwrap();
    assert_eq!(end, DriveEnd::Terminated);
    assert_eq!(calls.seen()[0], (0, vec![1, 2]));
    let first = query.end(0).await;
    assert!(matches!(first.reason, EndReason::Graceful));
    // A `Structure` start without state owes no `Full` check (S0 §5.4 step 3a).
    assert_eq!(first.verify, VerifyOutcome::NotNeeded);
    assert!(first.last_manifest.is_some());
    let epochs = query.names("epochs/").await.len();
    assert_eq!(query.names("commits/").await.len(), epochs);

    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let all: Vec<i64> = calls
        .seen()
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect();
    assert_eq!(all, vec![1, 2, 3], "no row is lost or given twice");
    let ids: Vec<u64> = calls.seen().into_iter().map(|(epoch, _)| epoch).collect();
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "{ids:?}");
    assert!(query.end(1).await.last_manifest > first.last_manifest);
}

/// The failed epoch has a record and no manifest: the restart gives the same rows under the same
/// id, without the rows that came later.
#[tokio::test]
async fn a_failed_batch_is_replayed_with_its_record() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    calls.fail.store(true, Ordering::SeqCst);
    query.source.add(rows(&[1, 2])).unwrap();
    let error = query.available_now(calls.sink()).await.unwrap_err();
    assert!(error.to_string().contains("the function failed"), "{error}");
    let end = query.end(0).await;
    let class = error.error_class().name().to_owned();
    assert!(matches!(end.reason, EndReason::Failed { error_class } if error_class == class));
    assert_eq!(end.last_manifest, None);
    assert_eq!(query.names("epochs/").await.len(), 1);
    assert!(query.names("commits/").await.is_empty());

    calls.fail.store(false, Ordering::SeqCst);
    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let seen = calls.seen();
    assert_eq!(seen[..2], [(0, vec![1, 2]), (0, vec![1, 2])]);
    assert_eq!(seen[2], (1, vec![3]));
}

/// A damaged marker counts as absent: the group is committed again and no epoch is lost.
#[tokio::test]
async fn a_damaged_marker_does_not_stop_a_restart() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let newest = query.names("commits/").await.pop().unwrap();
    let store: &dyn CheckpointStore = &query.root;
    store.delete(&newest).await.unwrap();
    query.root.create(&newest, b"torn".to_vec()).await.unwrap();

    query.source.add(rows(&[2])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let all: Vec<i64> = calls
        .seen()
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect();
    assert_eq!(all, vec![1, 2]);
    // The damaged file is left as it is, and does not stop the next restart either.
    assert_eq!(store.read(&newest).await.unwrap().unwrap(), b"torn");
    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    assert_eq!(calls.seen().last().unwrap().1, vec![3]);
}

#[tokio::test]
async fn a_cancelled_run_ends_gracefully() {
    let query = Query::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let run = query.run(
        Arc::new(sink),
        StreamTrigger::ProcessingTime { interval_ms: 0 },
    );
    let env = Env::default();
    let end = run_query(run, &Checks, &env, |cancel| cancel.cancel()).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    assert!(matches!(query.end(0).await.reason, EndReason::Graceful));
    assert!(env.warns.lock().unwrap().is_empty());
}

/// The stop arrives while the function holds an epoch whose manifest is not written. Whether that
/// epoch counts as done or comes again, it comes with the same id and rows, and no row is lost.
#[tokio::test]
async fn a_stop_during_a_commit_loses_no_row() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2])).unwrap();
    let stop: Arc<Mutex<Option<LocalCancel>>> = Arc::default();
    let sink = {
        let (calls, stop) = (Arc::clone(&calls), Arc::clone(&stop));
        ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |epoch: u64, batches: &[RecordBatch]| {
                let mut rows = values(batches);
                rows.sort_unstable();
                calls.seen.lock().unwrap().push((epoch, rows));
                stop.lock().unwrap().as_ref().expect("started").cancel();
                Ok(())
            }),
        )
    };
    let trigger = StreamTrigger::ProcessingTime { interval_ms: 0 };
    let run = query.run(Arc::new(sink), trigger);
    let started = |cancel| *stop.lock().unwrap() = Some(cancel);
    let end = run_query(run, &Checks, &Env::default(), started).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    assert_eq!(calls.seen(), [(0, vec![1, 2])]);

    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let mut epochs = BTreeMap::new();
    for (epoch, rows) in calls.seen() {
        let first = epochs.entry(epoch).or_insert_with(|| rows.clone());
        assert_eq!(*first, rows, "epoch {epoch} came again with other rows");
    }
    let all: Vec<i64> = epochs.into_values().flatten().collect();
    assert_eq!(all, [1, 2, 3]);
}

/// The refusal comes before the checkpoint is touched, so a later start finds it empty.
#[tokio::test]
async fn a_continuous_trigger_is_refused_before_anything_is_written() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let run = query.run(
        calls.sink(),
        StreamTrigger::Continuous { interval_ms: 1000 },
    );
    let mut started = false;
    let refused = run_query(run, &Checks, &Env::default(), |_| started = true).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("continuous"), "{error}");
    assert!(!started);
    assert!(query.names("").await.is_empty());
}

/// A memory source that refuses the bounded triggers, as an inbox source does.
#[derive(Debug)]
struct Unbounded(Arc<MemorySource>);

type Offsets = BTreeMap<SplitId, SourceOffset>;

impl StreamSource for Unbounded {
    fn id(&self) -> SourceId {
        self.0.id()
    }
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
    fn replayable(&self) -> bool {
        self.0.replayable()
    }
    fn refuses_bounded_triggers(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, KrishivError>> {
        self.0.splits()
    }
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, KrishivError>> {
        self.0.initial_offset(split, at_query_start)
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.0.latest_offset(start, limit)
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, KrishivError>> {
        self.0.read_units(split, from, to)
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>, KrishivError>> {
        self.0.reader(unit)
    }
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.0.combine_positions(split, units)
    }
    fn committed<'a>(&'a self, offsets: &'a Offsets) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.0.committed(offsets)
    }
    fn committed_is_destructive(&self) -> bool {
        self.0.committed_is_destructive()
    }
}

/// Such a run would end at once and report success without reading a message (design
/// 0.4-queues §3).
#[tokio::test]
async fn a_source_can_refuse_the_bounded_triggers() {
    for trigger in [StreamTrigger::AvailableNow, StreamTrigger::Once] {
        let query = Query::new();
        query.source.add(rows(&[1])).unwrap();
        let calls = Arc::new(Calls::default());
        let mut run = query.run(calls.sink(), trigger);
        let source = Arc::new(Unbounded(Arc::clone(&query.source)));
        run.lowered = lowered(leaf(), source, vec![0]).unwrap();
        let mut started = false;
        let refused = run_query(run, &Checks, &Env::default(), |_| started = true).await;
        let error = refused.unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(error.to_string().contains("AvailableNow"), "{error}");
        assert!(!started, "{trigger:?}");
        assert!(query.names("").await.is_empty(), "{trigger:?}");
    }
}

/// Only the bounded triggers are refused: with another one the same source starts.
#[tokio::test]
async fn a_source_that_refuses_the_bounded_triggers_runs_with_another() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let mut run = query.run(
        calls.sink(),
        StreamTrigger::ProcessingTime { interval_ms: 0 },
    );
    let source = Arc::new(Unbounded(Arc::clone(&query.source)));
    run.lowered = lowered(leaf(), source, vec![0]).unwrap();
    let mut started = false;
    let end = run_query(run, &Checks, &Env::default(), |cancel| {
        started = true;
        cancel.cancel();
    })
    .await;
    assert!(started && end.is_ok(), "{end:?}");
}

/// An exactly-once table: the rows travel in the transactions, and a commit fails while `fail` is
/// set.
#[derive(Debug, Default)]
struct Table {
    commits: Mutex<Vec<(StreamCommit, Vec<i64>)>>,
    recovers: AtomicUsize,
    fail: AtomicBool,
}

struct TableWriter {
    generation: u32,
    rows: Vec<i64>,
}

impl StreamSinkWriter for TableWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        let batch = batch.data().clone();
        self.rows.extend(values(&[batch]));
        async { Ok(()) }.boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        let rows = std::mem::take(&mut self.rows);
        let bytes: Vec<u8> = rows.iter().flat_map(|row| row.to_le_bytes()).collect();
        let txn = PreparedTxn {
            sink_id: sink_id(),
            epoch,
            generation: self.generation,
            format_version: 1,
            has_file_actions: false,
            payload: TxnPayload::Inline(bytes.into()),
        };
        async { Ok(txn) }.boxed()
    }
}

impl StreamSink for Table {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        Ok(Box::new(TableWriter {
            generation: ctx.generation,
            rows: Vec::new(),
        }))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        async move {
            if self.fail.load(Ordering::SeqCst) {
                let message = "the table is away".to_owned();
                return Err(InternalError { message }.into());
            }
            let mut rows = Vec::new();
            for txn in &txns {
                let TxnPayload::Inline(bytes) = &txn.payload else {
                    panic!("not this sink's transaction: {txn:?}");
                };
                let (chunks, rest) = bytes.as_chunks::<8>();
                assert!(rest.is_empty());
                rows.extend(chunks.iter().map(|chunk| i64::from_le_bytes(*chunk)));
            }
            rows.sort_unstable();
            self.commits.lock().unwrap().push((key, rows));
            Ok(StreamCommitOutcome::Committed)
        }
        .boxed()
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        self.recovers.fetch_add(1, Ordering::SeqCst);
        async { Ok(LeftStaged::default()) }.boxed()
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        async { Ok(()) }.boxed()
    }
}

/// S0 §5.4 step 4: the manifest is durable when the table's commit fails, so the restart commits
/// that group again from the manifest, marked as a recovered one, and reads its rows no second time.
#[tokio::test]
async fn a_failed_exactly_once_commit_is_made_again_by_the_restart() {
    let query = Query::new();
    let table = Arc::new(Table::default());
    let sink = || -> Arc<dyn StreamSink> { Arc::<Table>::clone(&table) };
    table.fail.store(true, Ordering::SeqCst);
    query.source.add(rows(&[1, 2])).unwrap();
    let error = query.available_now(sink()).await.unwrap_err();
    assert!(error.to_string().contains("the table is away"), "{error}");
    let end = query.end(0).await;
    assert!(matches!(end.reason, EndReason::Failed { .. }));
    assert_eq!(end.last_manifest, Some(0), "the epoch is durable");
    assert!(query.names("commits/").await.is_empty());
    assert!(table.commits.lock().unwrap().is_empty());

    table.fail.store(false, Ordering::SeqCst);
    query.source.add(rows(&[3])).unwrap();
    query.available_now(sink()).await.unwrap();
    let commits = table.commits.lock().unwrap().clone();
    let (again, rows_again) = &commits[0];
    assert_eq!((again.c, again.recovered), (EpochId(0), true));
    assert_eq!(rows_again, &[1, 2]);
    assert_eq!(again.query_id, QueryId(7));
    let later: Vec<i64> = commits[1..]
        .iter()
        .flat_map(|(_, rows)| rows.clone())
        .collect();
    assert_eq!(later, [3], "no row is lost or committed twice");
    assert!(commits[1..].iter().all(|(key, _)| !key.recovered));
    assert!(commits.windows(2).all(|w| w[0].0.c < w[1].0.c));
    // One marker for each group, the recovered one's too.
    assert_eq!(query.names("commits/").await.len(), commits.len());
    assert!(table.recovers.load(Ordering::SeqCst) >= 1);
}

/// Spark pins `relevantSQLConfs` in the first record: a session that changed one later does not
/// change the query.
#[tokio::test]
async fn a_restart_keeps_the_pinned_settings() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let key = "spark.sql.shuffle.partitions";
    for (row, partitions) in [(1, "3"), (2, "5")] {
        query.source.add(rows(&[row])).unwrap();
        let mut run = query.run(calls.sink(), StreamTrigger::AvailableNow);
        run.settings.insert(key.to_owned(), partitions.to_owned());
        run_query(run, &Checks, &Env::default(), |_| {})
            .await
            .unwrap();
        let log = CheckpointLog::new(query.root.clone(), WriterId::random());
        let newest = log
            .record_epochs()
            .await
            .unwrap()
            .into_iter()
            .max()
            .unwrap();
        let stored = log.record(EpochId(newest)).await.unwrap().unwrap().unwrap();
        assert_eq!(stored.record.conf[key], "3");
    }
}

#[test]
fn a_removed_source_is_named_with_the_epochs_replayed_without_it() {
    let named = SourceEntry {
        id: SourceId(3),
        name: Some("orders".to_owned()),
    };
    let unnamed = SourceEntry {
        id: SourceId(1),
        name: None,
    };
    let line = |entry, replayed: Option<(u64, u64)>| {
        removed_source_warning(entry, replayed.map(|(a, b)| (EpochId(a), EpochId(b))))
    };
    assert_eq!(
        line(&named, None),
        "the checkpoint's source `orders` (id 3) is no longer in the query; its id is not used again"
    );
    assert_eq!(
        line(&unnamed, Some((5, 5))),
        "the checkpoint's source (id 1) is no longer in the query; its id is not used again; \
         epoch 5 is replayed without its rows"
    );
    assert!(line(&named, Some((5, 7))).ends_with("epochs 5 to 7 are replayed without its rows"));
}
