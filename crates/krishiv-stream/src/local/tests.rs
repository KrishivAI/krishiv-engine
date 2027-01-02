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
use krishiv_state::StateNamespace;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceEntry, WatermarkId};

use super::*;
use crate::checkpoint_file::WriterId;
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig};
use crate::coordinator::store::MemoryCheckpointStore;
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::log_entry::{EntryBody, EntryHeader, decode_entry, entry_path};
use crate::record::{RecordHeader, encode_record};
use crate::sink::{LeftStaged, StagedCleanup};
use crate::sinks::foreach::{ForeachBatchSink, ForeachSink, ForeachWriter};
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::sources::memory::MemorySource;

mod continuous;
mod exchange;
pub(crate) mod wrapped;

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
    /// A second source, which the second task then reads.
    second: Option<Arc<MemorySource>>,
    /// The source of each task; the first source when it names none.
    reads: Vec<SourceId>,
    store: Arc<MemoryCheckpointStore>,
    panics: bool,
    tasks: Vec<TaskId>,
    start: LocalStart,
}

impl Setup {
    pub(crate) fn new() -> Self {
        Self {
            source: Arc::new(MemorySource::new(SourceId(0), schema())),
            second: None,
            reads: Vec::new(),
            store: Arc::new(MemoryCheckpointStore::new()),
            panics: false,
            start: LocalStart::default(),
            tasks: vec![task_id(0), task_id(1)],
        }
    }

    fn start(&self, sink: Arc<dyn StreamSink>) -> Result<LocalIo, KrishivError> {
        self.query(sink).start()
    }

    /// The setup's query, with a task for each of its ids.
    fn query(&self, sink: Arc<dyn StreamSink>) -> LocalQuery {
        let (query, executor) = runtime();
        let context = |query: &Arc<QueryContext>, executor: &Arc<dyn Executor>, op| {
            Arc::new(TaskContext::for_stream(
                Arc::clone(query),
                Arc::clone(executor),
                OperatorId(op),
                "local_test",
            ))
        };
        let tasks = self.tasks.iter().enumerate().map(|(at, task)| {
            let (q, e) = (Arc::clone(&query), Arc::clone(&executor));
            LocalTask {
                input: LocalInput::Source(self.reads.get(at).copied().unwrap_or(SourceId(0))),
                output: LocalOutput::Sink,
                ctx: StreamTaskContext {
                    released: Default::default(),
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
                guards: Vec::new(),
                watermark: None,
                contexts: Box::new(move |_, stage| {
                    Ok(context(&q, &e, u32::try_from(stage).unwrap()))
                }),
            }
        });
        let tasks = tasks.collect();
        self.query_of(sink, tasks, query, executor)
    }

    /// Starts `tasks` over the setup's source and store.
    pub(crate) fn start_tasks(
        &self,
        sink: Arc<dyn StreamSink>,
        tasks: Vec<LocalTask>,
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
    ) -> Result<LocalIo, KrishivError> {
        self.query_of(sink, tasks, query, executor).start()
    }

    fn query_of(
        &self,
        sink: Arc<dyn StreamSink>,
        tasks: Vec<LocalTask>,
        query: Arc<QueryContext>,
        executor: Arc<dyn Executor>,
    ) -> LocalQuery {
        LocalQuery {
            sources: std::iter::once(&self.source)
                .chain(&self.second)
                .map(|source| Arc::clone(source) as Arc<dyn StreamSource>)
                .collect(),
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
                operators: BTreeMap::new(),
                next_state_slot: 0,
                plan_features: BTreeSet::new(),
            },
            start: self.start.clone(),
        }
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

/// Waits until `done`; fails the test after a time no run needs.
pub(crate) async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub(crate) fn sink_id() -> SinkId {
    SinkId::default_single()
}

pub(crate) fn new_loop(io: &LocalIo) -> EpochBatchedLoop<'_> {
    loop_over(io, &[SourceId(0)], vec![task_id(0), task_id(1)], Vec::new())
}

fn loop_over<'a>(
    io: &'a LocalIo,
    sources: &[SourceId],
    tasks: Vec<TaskId>,
    aligned_tasks: Vec<TaskId>,
) -> EpochBatchedLoop<'a> {
    loop_reading(io, sources, tasks, aligned_tasks, BTreeMap::new())
}

/// [`loop_over`] with the source each task reads; a task that is not named takes any split.
fn loop_reading<'a>(
    io: &'a LocalIo,
    sources: &[SourceId],
    tasks: Vec<TaskId>,
    aligned_tasks: Vec<TaskId>,
    task_sources: BTreeMap<TaskId, SourceId>,
) -> EpochBatchedLoop<'a> {
    EpochBatchedLoop::new(
        io,
        io,
        loop_config(sources, tasks, aligned_tasks, task_sources),
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    )
}

fn loop_config(
    sources: &[SourceId],
    tasks: Vec<TaskId>,
    aligned_tasks: Vec<TaskId>,
    task_sources: BTreeMap<TaskId, SourceId>,
) -> LoopConfig {
    LoopConfig {
        destructive_hold_back: false,
        released: Default::default(),
        generation: 1,
        writer: WRITER,
        start_slot: START_SLOT,
        start_header: EntryHeader::start(None, None, 1),
        sources: (sources.iter())
            .map(|id| SourceEntry {
                id: *id,
                name: None,
            })
            .collect(),
        tasks,
        task_sources,
        limit: ReadLimit::SourceDefault,
        conf: BTreeMap::new(),
        commit_every: 1,
        close_timeout: Duration::from_secs(10),
        aligned_tasks,
        commit_retry: Duration::from_secs(60),
        previous: None,
        cancel_grace_period: Duration::from_secs(30),
    }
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

/// A setup with sources 0 and 1; task 0 reads the first and task 1 the second.
fn two_sources() -> (Setup, Arc<MemorySource>) {
    let mut setup = Setup::new();
    let second = Arc::new(MemorySource::new(SourceId(1), schema()));
    setup.second = Some(Arc::clone(&second));
    setup.reads = vec![SourceId(0), SourceId(1)];
    (setup, second)
}

#[tokio::test]
async fn one_epoch_reads_two_sources_and_the_manifest_holds_both() {
    let (setup, second) = two_sources();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = loop_over(
        &io,
        &[SourceId(0), SourceId(1)],
        vec![task_id(0), task_id(1)],
        Vec::new(),
    );

    setup.source.add(rows(&[1, 2])).unwrap();
    second.add(rows(&[10])).unwrap();
    let first = run.run_epoch(10, &[]).await.unwrap();
    assert_eq!(first, EpochOutcome::Ran(EpochId(0)));
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 10]);

    // Only the second source has new rows: the first keeps its offset.
    second.add(rows(&[11])).unwrap();
    let next = run.run_epoch(20, &[]).await.unwrap();
    assert_eq!(next, EpochOutcome::Ran(EpochId(1)));
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 10, 11]);
    assert_eq!(run.run_epoch(30, &[]).await.unwrap(), EpochOutcome::NoData);

    let offsets = |epoch, source| -> Vec<_> {
        (manifest(&setup, epoch).source_offsets.into_iter())
            .filter(|(split, _)| split.source == SourceId(source))
            .collect()
    };
    assert_eq!(offsets(0, 0).len(), 1);
    assert_eq!(offsets(0, 1).len(), 1);
    assert_eq!(offsets(0, 0), offsets(1, 0));
    assert_ne!(offsets(0, 1), offsets(1, 1));

    io.end_tasks();
    assert!(run.wait_for_close().await);
}

/// A task has the operators of its own source, so rows of another one must not reach it.
#[tokio::test]
async fn a_split_given_to_a_task_of_another_source_fails_the_epoch() {
    let (mut setup, second) = two_sources();
    setup.reads.reverse();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = loop_over(
        &io,
        &[SourceId(0), SourceId(1)],
        vec![task_id(0), task_id(1)],
        Vec::new(),
    );
    setup.source.add(rows(&[1])).unwrap();
    second.add(rows(&[10])).unwrap();
    let error = run.run_epoch(10, &[]).await.unwrap_err().to_string();
    assert!(error.contains("was given a split of source"), "{error}");
    assert_eq!(tables.rows("t").len(), 0);
    io.end_tasks();
    assert!(run.wait_for_close().await);
}

/// The tasks are listed in the other order than their sources, so a round-robin alone would cross them.
#[tokio::test]
async fn a_split_goes_to_the_task_that_reads_its_source() {
    let (mut setup, second) = two_sources();
    setup.reads.reverse();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = loop_reading(
        &io,
        &[SourceId(0), SourceId(1)],
        vec![task_id(0), task_id(1)],
        Vec::new(),
        BTreeMap::from([(task_id(0), SourceId(1)), (task_id(1), SourceId(0))]),
    );
    setup.source.add(rows(&[1])).unwrap();
    second.add(rows(&[10])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();
    assert_eq!(values(&tables.rows("t")), vec![1, 10]);
    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn sources_and_the_tasks_that_read_them_must_match() {
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    for (second, reads, message) in [
        (1, [0, 0], "no streaming task reads source 1"),
        (1, [0, 7], "not source 7"),
        (0, [0, 0], "source 0 of the streaming query is listed twice"),
    ] {
        let mut setup = Setup::new();
        setup.second = Some(Arc::new(MemorySource::new(SourceId(second), schema())));
        setup.reads = reads.map(SourceId).to_vec();
        let error = setup.start(Arc::new(sink.clone())).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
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

/// A continuous epoch's record is written before its rows are read, so the loop says where it ended.
#[tokio::test]
async fn the_manifest_of_a_continuous_epoch_takes_its_ends_from_the_loop() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut run = new_loop(&io);
    setup.source.add(rows(&[1])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();

    let path = record_path(EpochId(0));
    let record = setup.store.get(&path).unwrap();
    let mut body = decode_record(EpochId(0), &record).unwrap().body;
    let ends = body.end_offsets.take().unwrap();
    let header = RecordHeader::new(START_SLOT, None);
    let without_ends = encode_record(&body, &header, WRITER).unwrap();
    let refused = io.remember_record(&path, &without_ends).await.unwrap_err();
    assert!(refused.to_string().contains("no end offsets"), "{refused}");

    body.profile = ProfileKind::Continuous;
    let continuous = encode_record(&body, &header, WRITER).unwrap();
    for positions in [Some(ends.clone()), None] {
        io.remember_record(&path, &continuous).await.unwrap();
        let facts = EpochFacts {
            positions: positions.clone(),
            ..EpochFacts::default()
        };
        io.epoch_facts(EpochId(0), &facts);
        let manifest = io.writer().manifest(EpochId(0), &[], &BTreeSet::new());
        match positions {
            Some(_) => assert_eq!(manifest.unwrap().source_offsets, ends),
            None => {
                let error = manifest.unwrap_err().to_string();
                assert!(error.contains("where the sources ended"), "{error}");
            }
        }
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

/// A split the source gave up is a new one when it comes back: a later manifest with its old
/// position would make the next start read it from there.
#[tokio::test]
async fn a_split_the_source_lost_leaves_the_next_manifest() {
    let split = |id: &str| SourceSplit {
        source: SourceId(0),
        split: SplitId::new(id),
    };
    for may_lose in [false, true] {
        let mut setup = Setup::new();
        let at = MemorySource::new(SourceId(0), schema());
        let at = at.initial_offset(SplitId::new("gone"), true).await.unwrap();
        setup.start.offsets = [(split("gone"), at.clone()), (split("kept"), at.clone())].into();
        let tables = MemoryTables::new();
        let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
        let mut query = setup.query(Arc::new(sink));
        query.sources = vec![Arc::new(wrapped::Wrapped {
            may_lose,
            ..wrapped::Wrapped::new(&setup.source)
        })];
        let mut io = query.start().unwrap();
        let lost = [(split("gone"), at)].into();
        let told = io.splits_lost(SourceId(0), &lost).await;
        assert_eq!(told.is_ok(), may_lose, "{told:?}");
        let offsets = lock(&io.writer.state).offsets.clone();
        assert_eq!(offsets.contains_key(&split("gone")), !may_lose);
        assert!(offsets.contains_key(&split("kept")));
        io.stop_tasks().await;
    }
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
        assert_eq!(manifest(&setup, epoch).epoch, EpochId(epoch));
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

fn empty_ack() -> BarrierAck {
    BarrierAck {
        epoch: EpochId(0),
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
        source_requests: Vec::new(),
    }
}

#[test]
fn an_ack_with_watermarks_the_manifest_would_lose_is_refused() {
    let mut ack = empty_ack();
    assert!(check_ack(&ack, None, false).is_ok());
    // Only the manifest of a continuous run has the watermarks of its tasks.
    ack.watermarks.push((WatermarkId(0), 1, InputState::Active));
    assert!(check_ack(&ack, None, true).is_ok());
    let error = check_ack(&ack, None, false).unwrap_err().to_string();
    assert!(error.contains("watermarks"), "{error}");
    ack.watermarks.clear();
    ack.prepared.push(PreparedTxn {
        sink_id: sink_id(),
        epoch: EpochId(0),
        generation: 1,
        format_version: 1,
        has_file_actions: false,
        payload: TxnPayload::Staged(Arc::from("staged/0")),
    });
    let error = check_ack(&ack, None, false).unwrap_err().to_string();
    assert!(error.contains("staged sink transaction"), "{error}");
    // A batch-scoped sink committed its own before the manifest, not what another sink staged.
    assert!(check_ack(&ack, Some(&sink_id()), false).is_ok());
    ack.prepared[0].sink_id = SinkId::parse("side").unwrap();
    assert!(check_ack(&ack, Some(&sink_id()), false).is_err());
}

#[test]
fn an_ack_with_state_of_an_operator_the_plan_lacks_is_refused() {
    let setup = Setup::new();
    let sink = ForeachBatchSink::new(sink_id(), Arc::new(|_, _| Ok(())));
    let io = setup.start(Arc::new(sink)).unwrap();
    let mut ack = empty_ack();
    let namespace = StateNamespace {
        query: QueryId(7),
        operator: StateOperatorId(3),
    };
    ack.state.push(StateSnapshot::new(
        namespace,
        0..128,
        EpochId(0),
        "memory",
        1,
        b"h",
    ));
    let error = io
        .writer
        .manifest(EpochId(0), &[&ack], &BTreeSet::new())
        .unwrap_err()
        .to_string();
    assert!(error.contains("which the plan does not have"), "{error}");
}
