// SPDX-License-Identifier: Apache-2.0
//! Tests of `lower_refresh`: whole plans over tables kept in memory, run by one and by several tasks, over two
//! refreshes, and the plans it refuses.

use std::sync::Mutex;

use arrow_array::Int64Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::DataType as ArrowType;
use futures::future::BoxFuture;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, ExprEnv, StreamAggregatePlan, StreamDeltaJoinPlan,
    StreamDistinctPlan,
};
use krishiv_exec::planner::{ExplainNode, MemoryTables};
use krishiv_memory::SystemClock;
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, SinkId, SourceSplit, WatermarkView};

use super::*;
use crate::WriterId;
use crate::coordinator::io::{CoordinatorEvent, CoordinatorIo};
use crate::coordinator::store::MemoryCheckpointStore;
use crate::delta_scan::tests::{MemoryChanges, plan as scan_plan};
use crate::local::tests::{runtime, sink_id};
use crate::local::{LocalQuery, LocalStart, ManifestFacts};
use crate::released::ReleasedThrough;
use crate::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use crate::source::ReadLimit;
use crate::state_layout::RestoreFrom;
use crate::task::SourceControl;

pub(in crate::refresh) const JOIN: OperatorId = OperatorId(1);
pub(in crate::refresh) const DISTINCT: OperatorId = OperatorId(2);
pub(in crate::refresh) const GROUPS: OperatorId = OperatorId(3);
pub(in crate::refresh) const TOTAL: OperatorId = OperatorId(4);

/// Rows and their summed weights; a row whose weights add up to 0 is not here.
pub(in crate::refresh) type Rows = BTreeMap<Vec<Option<i64>>, i64>;
pub(in crate::refresh) type Restore = BTreeMap<OperatorId, Vec<StateSnapshot>>;

/// Adds up the rows of every task.
#[derive(Debug, Default)]
struct Collect(Arc<Mutex<Rows>>);

struct Collector(Arc<Mutex<Rows>>);

impl StreamSink for Collect {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, _: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(Collector(Arc::clone(&self.0))))
    }

    fn commit(
        &self,
        _: StreamCommit,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(async { Ok(StreamCommitOutcome::Committed) })
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        Box::pin(async { Ok(LeftStaged::default()) })
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

impl StreamSinkWriter for Collector {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        let width = batch.data().num_columns();
        let (columns, weights) =
            crate::ivm_state::concat(std::slice::from_ref(batch), width).unwrap();
        let columns: Vec<&Int64Array> = columns
            .iter()
            .map(AsArray::as_primitive::<Int64Type>)
            .collect();
        let mut rows = self.0.lock().unwrap();
        for (row, weight) in weights.into_iter().enumerate() {
            let values = columns.iter().map(|c| c.iter().nth(row).unwrap()).collect();
            *rows.entry(values).or_default() += weight;
        }
        Box::pin(async { Ok(()) })
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        Box::pin(async move {
            Ok(PreparedTxn {
                sink_id: sink_id(),
                epoch,
                generation: 1,
                format_version: 1,
                has_file_actions: false,
                payload: TxnPayload::None,
            })
        })
    }
}

pub(in crate::refresh) fn scan() -> PhysNode {
    PhysNode::StreamDeltaScan(Box::new(scan_plan(None, None)))
}

pub(in crate::refresh) fn distinct(input: PhysNode) -> PhysNode {
    PhysNode::StreamDistinct(StreamDistinctPlan {
        input: Box::new(input),
        operator_id: DISTINCT,
        keys: vec![0],
        args: Vec::new(),
    })
}

pub(in crate::refresh) fn aggregate(
    operator_id: OperatorId,
    input: PhysNode,
    group_by: Vec<usize>,
    aggregates: Vec<AggregateExpr>,
) -> PhysNode {
    PhysNode::StreamIncAggregate(StreamAggregatePlan {
        input: Box::new(input),
        operator_id,
        aggregate: AggregatePlan {
            group_by,
            distinct: vec![false; aggregates.len()],
            aggregates,
            output: AggregateOutput::Final,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
        time: None,
    })
}

/// `SELECT count(*), sum(v)`.
pub(in crate::refresh) fn total(input: PhysNode) -> PhysNode {
    let aggregates = vec![
        AggregateExpr::count_star("c"),
        AggregateExpr::new(AggregateFunction::Sum, 0, ArrowType::Int64, "s"),
    ];
    aggregate(TOTAL, input, Vec::new(), aggregates)
}

/// `SELECT v, count(*) FROM a JOIN b USING (v) GROUP BY v`.
pub(in crate::refresh) fn joined() -> PhysNode {
    let side = || DeltaJoinInput {
        input: scan(),
        keys: vec![0],
        projection: vec![0],
    };
    let join = PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
        operator_id: JOIN,
        inputs: vec![side(), side()],
        null_safe: vec![false],
        residual: None,
    });
    aggregate(GROUPS, join, vec![0], vec![AggregateExpr::count_star("c")])
}

pub(in crate::refresh) fn physical(root: PhysNode) -> PhysicalPlan {
    let env = ExprEnv {
        ansi: true,
        legacy_statistical_aggregate: false,
        zone: Some(0),
        zone_name: None,
        query_start_micros: 0,
        user: Arc::from("u"),
        map_key_dedup_last_win: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
    };
    let schema = Arc::new(arrow_schema::Schema::empty());
    PhysicalPlan::new(root, schema, ExplainNode::leaf("Test", ""), env)
}

/// `root` over `tables`, left to right, reading the versions after `from` up to `to`.
pub(in crate::refresh) fn lower(
    root: PhysNode,
    tables: &[Arc<MemoryChanges>],
    (from, to): (Option<i64>, i64),
    backend: &Arc<dyn StateBackend>,
    restore: &Restore,
) -> Result<LoweredRefresh> {
    let state = RefreshState {
        backend: Arc::clone(backend),
        restore: (restore.iter())
            .filter_map(|(id, snapshots)| Some((*id, RestoreFrom::for_tests(snapshots)?)))
            .collect(),
        // The slots follow from the names, so every refresh of a plan has the same.
        layouts: BTreeMap::new(),
        eval: StreamAggregateEval::default(),
    };
    let worker = WorkerContext::new(Arc::new(MemoryTables::new()));
    let mut tables = (0..).zip(tables);
    lower_refresh(&physical(root), &worker, &state, |_| {
        let (id, table) = tables.next().expect("a table for each scan");
        Ok(ChangeBinding {
            id: SourceId(id),
            source: Arc::clone(table) as Arc<dyn ChangeSource>,
            range: SourceRange {
                from: from.map(TableVersion),
                to: TableVersion(to),
            },
        })
    })
}

/// Runs `lowered` as epoch `number` in `count` tasks per fragment: the changes of the view and the state.
pub(in crate::refresh) async fn run(
    lowered: &LoweredRefresh,
    number: u64,
    count: u32,
) -> (Rows, Restore) {
    let (query, executor) = runtime();
    let task_run = TaskRun {
        released: ReleasedThrough::default(),
        query_id: QueryId(7),
        generation: 1,
        writer: WriterId([1; 16]),
        conf: Arc::default(),
        query: Arc::clone(&query),
        executor: Arc::clone(&executor),
    };
    let tasks = lowered.tasks(&task_run, count).unwrap();
    let mut waiting: std::collections::BTreeSet<TaskId> =
        tasks.iter().map(|t| t.ctx.task).collect();
    let readers: Vec<(SourceId, TaskId)> = tasks
        .iter()
        .filter_map(|task| match task.input {
            LocalInput::Source(source) => Some((source, task.ctx.task)),
            LocalInput::Edges(_) => None,
        })
        .collect();
    let rows = Arc::new(Mutex::new(Rows::new()));
    let mut io = LocalQuery {
        sources: lowered.sources().to_vec(),
        sink: Arc::new(Collect(Arc::clone(&rows))),
        sink_id: sink_id(),
        tasks,
        query,
        executor,
        clock: Arc::new(SystemClock::default()),
        store: Arc::new(MemoryCheckpointStore::new()),
        backend: None,
        manifest: ManifestFacts {
            query_id: QueryId(7),
            generation: 1,
            key_group_hash: 1,
            key_groups: KEY_GROUPS,
            key_group_ranges: count,
            next_operator_id: 5,
            next_state_slot: 0,
            // The test reads the acks itself: no manifest is written.
            operators: BTreeMap::new(),
            plan_features: Default::default(),
        },
        start: LocalStart::default(),
    }
    .start()
    .unwrap();

    let mut units: BTreeMap<TaskId, Vec<_>> = BTreeMap::new();
    for (id, source) in (0..).map(SourceId).zip(lowered.sources()) {
        let split = source.splits().await.unwrap().remove(0);
        let from = source.initial_offset(split.clone(), true).await.unwrap();
        let start = BTreeMap::from([(split.clone(), from.clone())]);
        let mut latest = source.latest_offset(&start, &ReadLimit::All).await.unwrap();
        let to = latest.remove(&split);
        let read = source.read_units(split.clone(), from, to).await.unwrap();
        let own = readers.iter().filter(|(source, _)| *source == id);
        for (unit, (_, task)) in read.into_iter().zip(own.cycle()) {
            let split = SourceSplit {
                source: id,
                split: split.clone(),
            };
            units.entry(*task).or_default().push((split, unit));
        }
    }
    let context = Arc::new(EpochContext {
        epoch: EpochId(number),
        batch_timestamp_us: 0,
        watermark: WatermarkView::both(0),
    });
    for (_, task) in &readers {
        let start = SourceControl::StartEpoch {
            context: Arc::clone(&context),
            units: units.remove(task).unwrap_or_default(),
            kind: BarrierKind::Checkpoint,
        };
        io.send(*task, start).await.unwrap();
    }

    let mut state = Restore::new();
    while !waiting.is_empty() {
        match io.next_event().await {
            CoordinatorEvent::Ack(ack) => {
                assert_eq!(ack.epoch, EpochId(number));
                assert!(waiting.remove(&ack.task), "{:?} acked twice", ack.task);
                for snapshot in ack.state {
                    let operator = OperatorId(snapshot.namespace.operator.0);
                    state.entry(operator).or_default().push(snapshot);
                }
            }
            other => panic!("{other:?}"),
        }
    }
    io.stop_tasks().await;
    let mut rows = std::mem::take(&mut *rows.lock().unwrap());
    rows.retain(|_, weight| *weight != 0);
    (rows, state)
}

pub(in crate::refresh) fn backend() -> Arc<dyn StateBackend> {
    Arc::new(MemoryBackend::default())
}

pub(in crate::refresh) fn apply(view: &mut Rows, changes: Rows) {
    for (row, weight) in changes {
        *view.entry(row).or_default() += weight;
    }
    view.retain(|_, weight| *weight != 0);
}

pub(in crate::refresh) fn rows<const N: usize>(rows: &[([i64; N], i64)]) -> Rows {
    rows.iter()
        .map(|(row, weight)| (row.iter().copied().map(Some).collect(), *weight))
        .collect()
}

/// A whole read in `count.0` tasks, then the changes in `count.1` tasks from its state: the view after each.
async fn two_refreshes(
    root: fn() -> PhysNode,
    tables: &[Arc<MemoryChanges>],
    count: (u32, u32),
) -> (Rows, Rows) {
    let kept = backend();
    let first = lower(root(), tables, (None, 0), &kept, &Restore::new()).unwrap();
    let (before, state) = run(&first, 0, count.0).await;
    let next = lower(root(), tables, (Some(0), 1), &kept, &state).unwrap();
    let (changes, _) = run(&next, 1, count.1).await;
    let mut after = before.clone();
    apply(&mut after, changes);
    (before, after)
}

#[tokio::test]
async fn a_scan_alone_sends_the_changes_with_their_weights() {
    let table = [Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 1)],
        &[(1, -1), (3, 2)],
    ]))];
    for count in [1, 3] {
        let lowered = lower(scan(), &table, (Some(0), 1), &backend(), &Restore::new()).unwrap();
        assert_eq!(lowered.schema().field(0).name(), "v");
        let (changes, state) = run(&lowered, 0, count).await;
        assert_eq!(changes, rows(&[([1], -1), ([3], 2)]));
        assert!(state.is_empty());
    }
}

#[tokio::test]
async fn a_join_below_an_aggregate_gives_each_key_one_task() {
    let left = Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 2), (3, 1), (9, 1)],
        &[(2, -1), (4, 1), (9, 1)],
    ]));
    let right = Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 1), (3, 3), (4, 2)],
        &[(3, -3), (9, 1)],
    ]));
    for count in [(1, 1), (4, 4)] {
        let tables = [Arc::clone(&left), Arc::clone(&right)];
        let (before, after) = two_refreshes(joined, &tables, count).await;
        assert_eq!(
            before,
            rows(&[([1, 1], 1), ([2, 2], 1), ([3, 3], 1)]),
            "{count:?}"
        );
        let expected = rows(&[([1, 1], 1), ([2, 1], 1), ([4, 2], 1), ([9, 2], 1)]);
        assert_eq!(after, expected, "{count:?}");
    }
}

#[tokio::test]
async fn an_aggregate_without_keys_has_one_row_however_many_tasks_run() {
    fn plan() -> PhysNode {
        total(distinct(scan()))
    }
    let table = [Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 2), (5, 1)],
        &[(2, -1), (5, -1), (7, 1)],
    ]))];
    for count in [(1, 1), (3, 3)] {
        let (before, after) = two_refreshes(plan, &table, count).await;
        assert_eq!(before, rows(&[([3, 8], 1)]), "{count:?}");
        assert_eq!(after, rows(&[([3, 10], 1)]), "{count:?}");
    }

    // An empty table has the row too: no rows, no sum.
    let empty = [Arc::new(MemoryChanges::new(&[&[]]))];
    let lowered = lower(plan(), &empty, (None, 0), &backend(), &Restore::new()).unwrap();
    let (changes, _) = run(&lowered, 0, 3).await;
    assert_eq!(changes, Rows::from([(vec![Some(0), None], 1)]));
}

#[tokio::test]
async fn the_next_refresh_may_run_in_another_number_of_tasks() {
    fn plan() -> PhysNode {
        total(distinct(scan()))
    }
    let values: Vec<(i64, i64)> = (0..50).map(|v| (v, 1)).collect();
    let table = [Arc::new(MemoryChanges::new(&[
        &values,
        &[(0, 1), (49, -1), (50, 1)],
    ]))];
    for count in [(4, 1), (1, 4), (3, 2)] {
        let (before, after) = two_refreshes(plan, &table, count).await;
        assert_eq!(before, rows(&[([50, 1225], 1)]), "{count:?}");
        assert_eq!(after, rows(&[([50, 1226], 1)]), "{count:?}");
    }
}

#[test]
fn a_plan_that_cannot_be_refreshed_is_refused() {
    let table = [Arc::new(MemoryChanges::new(&[&[(1, 1)]]))];
    let refused = |root| {
        let error = lower(root, &table, (None, 0), &backend(), &Restore::new()).unwrap_err();
        error.error_class().name().to_owned()
    };
    assert_eq!(refused(PhysNode::OneRow), "KRISHIV_UNSUPPORTED_FEATURE");
    // A key the input does not have.
    let count = vec![AggregateExpr::count_star("c")];
    assert_eq!(
        refused(aggregate(GROUPS, scan(), vec![1], count)),
        "INTERNAL_ERROR"
    );
}

#[test]
fn a_refresh_needs_a_task_and_no_more_than_the_key_groups() {
    let table = [Arc::new(MemoryChanges::new(&[&[(1, 1)]]))];
    let lowered = lower(scan(), &table, (None, 0), &backend(), &Restore::new()).unwrap();
    let (query, executor) = runtime();
    let task_run = TaskRun {
        released: ReleasedThrough::default(),
        query_id: QueryId(7),
        generation: 1,
        writer: WriterId([1; 16]),
        conf: Arc::default(),
        query,
        executor,
    };
    assert!(lowered.tasks(&task_run, 0).is_err());
    assert!(lowered.tasks(&task_run, KEY_GROUPS + 1).is_err());
    assert_eq!(lowered.tasks(&task_run, 2).unwrap().len(), 2);
}
