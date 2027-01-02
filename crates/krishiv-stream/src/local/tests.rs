// SPDX-License-Identifier: Apache-2.0
//! Tests of a query in one process: the epoch-batched loop over [`LocalIo`], from a memory source
//! to a sink.

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, LocalState, Operator, OperatorId, OperatorOutput, TaskContext,
    TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, SystemClock, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceEntry;

use super::*;
use crate::checkpoint_file::WriterId;
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig};
use crate::coordinator::store::MemoryCheckpointStore;
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::log_entry::{EntryBody, EntryHeader, decode_entry, entry_path};
use crate::sink::{LeftStaged, StagedCleanup};
use crate::sinks::foreach::{ForeachBatchSink, ForeachSink, ForeachWriter};
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::sources::memory::MemorySource;

const WRITER: WriterId = WriterId([3; 16]);

/// The slot of the run's `start` entry; its checkpoints take the ones above it.
const START_SLOT: u64 = 1;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

pub(crate) fn rows(values: &[i64]) -> RecordBatch {
    let column = Int64Array::from(values.to_vec());
    RecordBatch::try_new(schema(), vec![Arc::new(column)]).unwrap()
}

pub(crate) fn values(batches: &[RecordBatch]) -> Vec<i64> {
    let mut all: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            column.values().to_vec()
        })
        .collect();
    all.sort_unstable();
    all
}

/// Passes rows on; panics on its first batch when `panics`.
struct Pass {
    panics: bool,
}

impl Operator for Pass {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn local_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }
    fn execute(
        &self,
        input: &Batch,
        _local: &mut LocalState,
    ) -> krishiv_exec::Result<OperatorOutput> {
        assert!(!self.panics, "the operator broke");
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
    fn stream_safe(&self) -> bool {
        true
    }
}

fn task_id(partition: u32) -> TaskId {
    TaskId {
        fragment: 0,
        partition,
    }
}

pub(crate) struct Setup {
    pub(crate) source: Arc<MemorySource>,
    store: Arc<MemoryCheckpointStore>,
    panics: bool,
    tasks: Vec<TaskId>,
    start: LocalStart,
}

impl Setup {
    pub(crate) fn new() -> Self {
        Self {
            source: Arc::new(MemorySource::new(SourceId(0), schema())),
            store: Arc::new(MemoryCheckpointStore::new()),
            panics: false,
            start: LocalStart::default(),
            tasks: vec![task_id(0), task_id(1)],
        }
    }

    fn start(&self, sink: Arc<dyn StreamSink>) -> Result<LocalIo, KrishivError> {
        let (query, executor) = runtime();
        let context = |query: &Arc<QueryContext>, executor: &Arc<dyn Executor>, op| {
            Arc::new(TaskContext::for_stream(
                Arc::clone(query),
                Arc::clone(executor),
                OperatorId(op),
                "local_test",
            ))
        };
        let tasks = self.tasks.iter().map(|task| {
            let (q, e) = (Arc::clone(&query), Arc::clone(&executor));
            LocalTask {
                ctx: StreamTaskContext {
                    released: Default::default(),
                    first_epoch: krishiv_types::stream::EpochId(0),
                    query: QueryId(7),
                    task: *task,
                    generation: 1,
                    writer: WRITER,
                    conf: Arc::new(BTreeMap::new()),
                    key_groups: 0..128,
                    exec: context(&query, &executor, 100),
                },
                stages: vec![Stage::Stateless(Arc::new(Pass {
                    panics: self.panics,
                }))],
                contexts: Box::new(move |_, stage| {
                    Ok(context(&q, &e, u32::try_from(stage).unwrap()))
                }),
            }
        });
        let tasks = tasks.collect();
        self.start_tasks(sink, tasks, query, executor)
    }

    /// Starts `tasks` over the setup's source and store.
    pub(crate) fn start_tasks(
        &self,
        sink: Arc<dyn StreamSink>,
        tasks: Vec<LocalTask>,
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
    ) -> Result<LocalIo, KrishivError> {
        LocalQuery {
            source: Arc::clone(&self.source) as Arc<dyn StreamSource>,
            sink,
            sink_id: sink_id(),
            tasks,
            query,
            executor,
            clock: Arc::new(SystemClock::default()),
            store: Arc::clone(&self.store) as Arc<dyn CheckpointStore>,
            manifest: ManifestFacts {
                query_id: QueryId(7),
                generation: 1,
                key_group_hash: 1,
                key_groups: 128,
                key_group_ranges: 2,
                next_operator_id: 0,
                next_state_slot: 0,
                plan_features: BTreeSet::new(),
            },
            start: self.start.clone(),
            marks: None,
            staged_files: None,
        }
        .start()
    }
}

/// The context and the executor of one run.
pub(crate) fn runtime() -> (Arc<QueryContext>, Arc<dyn Executor>) {
    let query = QueryContext::new(
        krishiv_exec::QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        TreePool::new(&MemoryConfig {
            limit: Some(1 << 28),
            ..MemoryConfig::default()
        }),
    );
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    (query, executor)
}

pub(crate) fn sink_id() -> SinkId {
    SinkId::default_single()
}

pub(crate) fn new_loop(io: &LocalIo) -> EpochBatchedLoop<'_> {
    EpochBatchedLoop::new(
        io,
        io,
        LoopConfig {
            destructive_hold_back: false,
            released: Default::default(),
            generation: 1,
            writer: WRITER,
            start_slot: START_SLOT,
            start_header: EntryHeader::start(None, None, 1),
            sources: vec![SourceEntry {
                id: SourceId(0),
                name: None,
            }],
            tasks: vec![task_id(0), task_id(1)],
            limit: ReadLimit::SourceDefault,
            conf: BTreeMap::new(),
            commit_every: 1,
            close_timeout: Duration::from_secs(10),
            aligned_tasks: Vec::new(),
            previous: None,
            cancel_grace_period: Duration::from_secs(30),
            replay: None,
        },
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    )
}

/// The log entry of the checkpoint of `epoch`: one slot per epoch after the `start` entry.
fn manifest_path(epoch: u64) -> String {
    entry_path(START_SLOT + 1 + epoch)
}

fn manifest(setup: &Setup, epoch: u64) -> Manifest {
    let bytes = setup.store.get(&manifest_path(epoch)).unwrap();
    match decode_entry(&bytes).unwrap().body.unwrap() {
        EntryBody::Checkpoint(manifest) => *manifest,
        other => panic!("not a checkpoint: {other:?}"),
    }
}

#[tokio::test]
async fn rows_reach_the_sink_and_the_manifest_holds_the_offsets() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);

    setup.source.add(rows(&[1, 2, 3])).unwrap();
    let first = run.run_epoch(10, &[]).await.unwrap();
    assert_eq!(first, EpochOutcome::Ran(EpochId(0)));
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 3]);
    assert_eq!(run.run_epoch(20, &[]).await.unwrap(), EpochOutcome::NoData);
    setup.source.add(rows(&[4])).unwrap();
    let second = run.run_epoch(30, &[]).await.unwrap();
    assert_eq!(second, EpochOutcome::Ran(EpochId(1)));
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 3, 4]);

    let (zero, one) = (manifest(&setup, 0), manifest(&setup, 1));
    assert_eq!(zero.source_offsets.len(), 1);
    assert_ne!(zero.source_offsets, one.source_offsets);
    // A manifest is written before its own group commits.
    assert_eq!(zero.sinks[&sink_id()].committed_through, None);
    assert_eq!(one.sinks[&sink_id()].committed_through, Some(EpochId(0)));

    io.end_tasks();
    assert!(run.wait_for_close().await);
}

/// The totals would start again at zero after a restart if the manifest left them out.
#[tokio::test]
async fn the_manifest_holds_the_facts_of_its_own_epoch() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);
    setup.source.add(rows(&[1])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();

    let path = record_path(EpochId(0));
    let record = setup.store.get(&path).unwrap();
    let facts = EpochFacts {
        bad_records: 7,
        data_time_us: Some(42),
        late_rows: BTreeMap::from([(3, 5)]),
        ..EpochFacts::default()
    };
    for (told, bad, data_time, late) in [
        (EpochId(0), 7, Some(42), facts.late_rows.clone()),
        // Facts of another epoch are not this one's.
        (EpochId(9), 0, None, BTreeMap::new()),
    ] {
        io.remember_record(&path, &record).await.unwrap();
        io.epoch_facts(told, &facts);
        let manifest = io
            .writer()
            .manifest(EpochId(0), &[], &BTreeSet::new())
            .unwrap();
        assert_eq!(manifest.bad_records, bad);
        assert_eq!(manifest.data_time_us, data_time);
        assert_eq!(manifest.late_rows, late);
    }

    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn a_panicking_operator_fails_the_epoch_and_every_task_closes() {
    let mut setup = Setup::new();
    setup.panics = true;
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);

    setup.source.add(rows(&[1])).unwrap();
    let error = run.run_epoch(10, &[]).await.unwrap_err().to_string();
    assert!(error.contains("the operator broke"), "{error}");
    io.end_tasks();
    assert!(run.wait_for_close().await);
    assert_eq!(tables.rows("t").len(), 0);
}

#[tokio::test]
async fn cancel_ends_the_wait_for_an_epoch() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);
    io.canceller().cancel();
    setup.source.add(rows(&[1])).unwrap();
    assert_eq!(
        run.run_epoch(10, &[]).await.unwrap(),
        EpochOutcome::Cancelled
    );
}

/// A `foreachBatch` sink that counts its calls, fails while `fail` is set and checks that no
/// manifest exists yet.
fn batch_sink(setup: &Setup, fail: bool, calls: &Arc<AtomicUsize>) -> Arc<dyn StreamSink> {
    let (store, calls) = (Arc::clone(&setup.store), Arc::clone(calls));
    Arc::new(ForeachBatchSink::new(
        sink_id(),
        Arc::new(move |_epoch, batches: &[RecordBatch]| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(values(batches), vec![1, 2]);
            assert!(store.get(&manifest_path(0)).is_none());
            if fail {
                Err("the function failed".to_owned())
            } else {
                Ok(())
            }
        }),
    ))
}

#[tokio::test]
async fn a_failed_foreach_batch_leaves_no_manifest() {
    let setup = Setup::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let io = setup.start(batch_sink(&setup, true, &calls)).unwrap();
    let mut run = new_loop(&io);
    setup.source.add(rows(&[1, 2])).unwrap();
    let error = run.run_epoch(10, &[]).await.unwrap_err().to_string();
    assert!(error.contains("the function failed"), "{error}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // The record stays, so a restart replays the same rows under the same id.
    assert_eq!(setup.store.list("epochs/").await.unwrap().len(), 1);
    assert!(setup.store.list("manifests/").await.unwrap().is_empty());
    assert!(setup.store.list("commits/").await.unwrap().is_empty());
    assert_eq!(lock(&io.writer.state).committed_through, None);
}

#[tokio::test]
async fn foreach_batch_runs_once_and_before_the_manifest() {
    let setup = Setup::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let io = setup.start(batch_sink(&setup, false, &calls)).unwrap();
    let mut run = new_loop(&io);
    setup.source.add(rows(&[1, 2])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(manifest(&setup, 0).epoch, EpochId(0));
    assert_eq!(setup.store.list("commits/").await.unwrap().len(), 1);
    let state = lock(&io.writer.state);
    assert_eq!(state.committed_through, Some(EpochId(0)));
    assert!(state.open.is_empty());
}

/// Each commit's epoch and transactions.
type Commits = Arc<Mutex<Vec<(u64, Vec<PreparedTxn>)>>>;

/// A batch-scoped sink that keeps nothing itself: it commits what its transactions hold.
#[derive(Debug, Default, Clone)]
struct FromTxns(Commits);

struct FromTxnsTask(Vec<i64>);

impl StreamSink for FromTxns {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceBatch
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        Ok(Box::new(FromTxnsTask(Vec::new())))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        lock(&self.0).push((key.c.0, txns));
        Box::pin(async { Ok(StreamCommitOutcome::Committed) })
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        Box::pin(async { Ok(LeftStaged::default()) })
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

impl StreamSinkWriter for FromTxnsTask {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.0.extend(values(&[batch.data().clone()]));
        Box::pin(async { Ok(()) })
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        let rows = std::mem::take(&mut self.0);
        let bytes: Vec<u8> = rows.iter().flat_map(|v| v.to_le_bytes()).collect();
        Box::pin(async move {
            Ok(PreparedTxn {
                sink_id: sink_id(),
                epoch,
                generation: 1,
                format_version: 1,
                has_file_actions: false,
                payload: TxnPayload::Inline(bytes.into()),
            })
        })
    }
}

#[tokio::test]
async fn a_batch_sink_gets_each_epoch_s_transactions_once() {
    let setup = Setup::new();
    let sink = FromTxns::default();
    let io = setup.start(Arc::new(sink.clone())).unwrap();
    let mut run = new_loop(&io);
    for (epoch, value) in [(0, 7_i64), (1, 8)] {
        setup.source.add(rows(&[value])).unwrap();
        run.run_epoch(10, &[]).await.unwrap();
        let manifest = manifest(&setup, epoch);
        assert_eq!(manifest.epoch, EpochId(epoch));
        assert!(manifest.sinks[&sink_id()].open.is_empty());
    }
    let committed: Vec<(u64, u64, Vec<u8>)> = lock(&sink.0)
        .iter()
        .flat_map(|(c, txns)| txns.iter().map(move |t| (*c, t)))
        .filter_map(|(c, t)| match &t.payload {
            TxnPayload::Inline(b) if !b.is_empty() => Some((c, t.epoch.0, b.to_vec())),
            _ => None,
        })
        .collect();
    let bytes = |v: i64| v.to_le_bytes().to_vec();
    assert_eq!(committed, [(0, 0, bytes(7)), (1, 1, bytes(8))]);
    assert_eq!(lock(&sink.0).len(), 2);
}

/// Notes the calls of a `foreach` writer.
struct Calls(Arc<Mutex<Vec<String>>>);

impl ForeachWriter for Calls {
    fn open(&mut self, _partition: u32, epoch: u64) -> Result<bool, String> {
        lock(&self.0).push(format!("open {epoch}"));
        Ok(true)
    }
    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        let value = values(&[batch.slice(row, 1)]);
        lock(&self.0).push(format!("process {value:?}"));
        Ok(())
    }
    fn close(&mut self, error: Option<&str>) -> Result<(), String> {
        lock(&self.0).push(format!("close {error:?}"));
        Ok(())
    }
}

/// Spark opens a writer once per partition of the epoch's input: the second task has none.
#[tokio::test]
async fn foreach_opens_no_writer_in_a_task_without_input() {
    let setup = Setup::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&calls);
    let sink = ForeachSink::new(
        sink_id(),
        Arc::new(move || Box::new(Calls(Arc::clone(&seen)))),
    );
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);
    setup.source.add(rows(&[1, 2])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();
    let expected = ["open 0", "process [1]", "process [2]", "close None"];
    assert_eq!(*lock(&calls), expected);

    setup.source.add(rows(&[3])).unwrap();
    run.run_epoch(20, &[]).await.unwrap();
    assert_eq!(lock(&calls)[4..], ["open 1", "process [3]", "close None"]);
}

/// Records the commits it gets.
#[derive(Debug, Default)]
struct CommitLog(Mutex<Vec<StreamCommit>>);

impl StreamSink for CommitLog {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, _: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        Ok(Box::new(NoWriter))
    }

    fn commit(
        &self,
        key: StreamCommit,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        lock(&self.0).push(key);
        Box::pin(async { Ok(StreamCommitOutcome::Committed) })
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        Box::pin(async { Ok(LeftStaged::default()) })
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}

/// The writer of a sink no test writes to.
struct NoWriter;

impl StreamSinkWriter for NoWriter {
    fn write<'a>(&'a mut self, _: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Err(internal("no rows expected".to_owned())) })
    }

    fn prepare(&mut self, _: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        Box::pin(async { Err(internal("no barrier expected".to_owned())) })
    }
}

#[tokio::test]
async fn a_commit_up_to_the_restored_manifest_is_a_recovered_one() {
    let mut setup = Setup::new();
    setup.start.restored = Some(EpochId(1));
    setup.start.committed_through = Some(EpochId(0));
    let sink = Arc::new(CommitLog::default());
    let io = setup
        .start(Arc::clone(&sink) as Arc<dyn StreamSink>)
        .unwrap();
    io.writer().commit(EpochId(1)).await.unwrap();
    io.writer().commit(EpochId(2)).await.unwrap();
    let commits: Vec<_> = lock(&sink.0)
        .iter()
        .map(|k| (k.c, k.committed_through, k.recovered))
        .collect();
    assert_eq!(
        commits,
        vec![
            (EpochId(1), Some(EpochId(0)), true),
            (EpochId(2), Some(EpochId(1)), false),
        ]
    );
}

#[tokio::test]
async fn a_query_without_a_task_or_with_one_twice_does_not_start() {
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let mut setup = Setup::new();
    for (tasks, message) in [
        (vec![], "needs a task"),
        (vec![task_id(0), task_id(0)], "listed twice"),
    ] {
        setup.tasks = tasks;
        let error = setup.start(Arc::new(sink.clone())).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[tokio::test]
async fn another_source_or_an_unknown_task_is_refused() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    assert!(io.splits(SourceId(9)).await.is_err());
    assert!(!io.supports_available_now(SourceId(9)));
    assert!(io.send(task_id(5), SourceControl::End).await.is_err());
    let bad = io.remember_record("epochs/0.json", b"{}").await;
    assert!(bad.is_err());
}

/// An ack of task 0 in generation 1 that holds nothing.
fn empty_ack(epoch: u64) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(epoch),
        generation: 1,
        task: task_id(0),
        source_positions: Vec::new(),
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
    }
}

#[test]
fn an_ack_with_state_the_manifest_would_lose_is_refused() {
    let mut ack = empty_ack(0);
    assert!(check_ack(&ack, false, None, None).is_ok());
    ack.prepared.push(PreparedTxn {
        sink_id: sink_id(),
        epoch: EpochId(0),
        generation: 1,
        format_version: 1,
        has_file_actions: false,
        payload: TxnPayload::Staged(Arc::from("staged/0")),
    });
    // A file's path is refused for every sink, an inline payload only when the manifest keeps none.
    for inline in [false, true] {
        let error = check_ack(&ack, inline, None, None).unwrap_err().to_string();
        assert!(error.contains("staged sink transaction"), "{error}");
    }
    // A batch-scoped sink committed its own before the manifest, not what another sink staged.
    assert!(check_ack(&ack, false, Some(&sink_id()), None).is_ok());
    ack.prepared[0].sink_id = SinkId::parse("side").unwrap();
    check_ack(&ack, false, Some(&sink_id()), None).unwrap_err();
    ack.prepared[0].payload = TxnPayload::Inline(vec![1].into());
    assert!(check_ack(&ack, true, None, None).is_ok());
    check_ack(&ack, false, None, None).unwrap_err();
}

/// The manifest's files are read and deleted by name, so a task may name only its own.
#[test]
fn an_ack_names_only_the_file_its_own_task_staged() {
    let own = sink_id();
    let named = |path: String, sink: &SinkId| {
        let ack = BarrierAck {
            prepared: vec![PreparedTxn {
                sink_id: sink.clone(),
                epoch: EpochId(4),
                generation: 1,
                format_version: 1,
                has_file_actions: true,
                payload: TxnPayload::Staged(path.into()),
            }],
            ..empty_ack(4)
        };
        check_ack(&ack, true, None, Some((&own, 1)))
    };
    named(format!("sinks/{own}/txns/g1/e4/0-0"), &own).unwrap();
    for other in [
        "g0/e4/0-0",
        "g1/e3/0-0",
        "g1/e4/1-0",
        "g1/e4/0-1",
        "g1/e4/../x",
    ] {
        let error = named(format!("sinks/{own}/txns/{other}"), &own).unwrap_err();
        assert!(
            error.to_string().contains("staged sink transaction"),
            "{other}: {error}"
        );
    }
    let side = SinkId::parse("side").unwrap();
    named(format!("sinks/{own}/txns/g1/e4/0-0"), &side).unwrap_err();
    named("sinks/side/txns/g1/e4/0-0".to_owned(), &side).unwrap_err();
}
