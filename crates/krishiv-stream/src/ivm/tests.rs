// SPDX-License-Identifier: Apache-2.0
//! Tests of `ivm_operator`: a chain of operators over a change scan in one task, across two refreshes, and the
//! nodes and schemas it refuses.

use std::collections::VecDeque;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_exec::JoinType;
use krishiv_exec::TokioClock;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, StreamFrame};
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, RangeNode, Residual, StreamAggregatePlan, StreamAsOfJoinPlan,
    StreamDeltaJoinPlan, StreamDistinctPlan, StreamMatchJoinPlan,
};
use krishiv_exec::planner::MemoryTables;
use krishiv_exec::testing::standalone_task_context;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, ResolvedExpr,
    ResolvedFunction,
};
use krishiv_state::MemoryBackend;
use krishiv_state::StateSnapshot;
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{
    EpochContext, EpochId, QueryId, SourceId, SourceSplit, TaskId, WatermarkView,
};

use super::*;
use crate::context::StreamTaskContext;
use crate::delta_scan::delta_scan;
use crate::delta_scan::tests::{MemoryChanges, plan, planned};
use crate::operator::{EmitStep, EmitTrigger};
use crate::state_layout::{RestoreFrom, test_layout};
use crate::task::{
    BarrierStep, ControlInput, EpochSourceInput, FrameInput, FrameStep, SourceControl, Stage,
    StepInput, WatermarkFrom,
};

const DISTINCT: OperatorId = OperatorId(1);
const TOTAL: OperatorId = OperatorId(2);

/// Rows and their summed weights; a row whose weights add up to 0 is not here.
type Rows = BTreeMap<Vec<Option<i64>>, i64>;

struct Messages(VecDeque<SourceControl>);

impl ControlInput for Messages {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>>> {
        ready(Ok(self.0.pop_front())).boxed()
    }
}

fn expr_env() -> ExprEnv {
    ExprEnv {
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
    }
}

/// The operator id of an incremental node; 0 for another node.
fn operator_of(node: &PhysNode) -> OperatorId {
    match node {
        PhysNode::StreamDeltaJoin(plan) => plan.operator_id,
        PhysNode::StreamMatchJoin(plan) => plan.operator_id,
        PhysNode::StreamRecomputeGroups(plan) | PhysNode::StreamIncAggregate(plan) => {
            plan.operator_id
        }
        PhysNode::StreamDistinct(plan) => plan.operator_id,
        PhysNode::StreamAsOfJoin(plan) => plan.operator_id,
        _ => OperatorId(0),
    }
}

/// `ivm_operator` with the state of `backend`, starting from `restore`.
fn build(
    node: &PhysNode,
    inputs: Vec<SchemaRef>,
    backend: &Arc<dyn StateBackend>,
    restore: &[StateSnapshot],
) -> Result<Arc<dyn StreamStateOp>> {
    let expr = expr_env();
    let worker = WorkerContext::new(Arc::new(MemoryTables::new()));
    let mut by_operator: BTreeMap<OperatorId, Vec<StateSnapshot>> = BTreeMap::new();
    for snapshot in restore {
        by_operator
            .entry(OperatorId(snapshot.namespace.operator.0))
            .or_default()
            .push(snapshot.clone());
    }
    let mut env = IvmEnv {
        expr: &expr,
        worker: &worker,
        late: LateRetraction::Error,
        eval: StreamAggregateEval::default(),
        backend: Arc::clone(backend),
        layouts: BTreeMap::new(),
        restore: (by_operator.into_iter())
            .filter_map(|(id, snapshots)| Some((id, RestoreFrom::for_tests(&snapshots)?)))
            .collect(),
    };
    if let Ok(names) = ivm_state_names(node, &inputs, &env) {
        env.layouts.insert(operator_of(node), test_layout(&names));
    }
    ivm_operator(node, inputs, &env)
}

fn backend() -> Arc<dyn StateBackend> {
    Arc::new(MemoryBackend::default())
}

fn longs(names: &[&str]) -> SchemaRef {
    let fields: Vec<Field> = names
        .iter()
        .map(|name| Field::new(*name, ArrowType::Int64, true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// A node below an operator; `ivm_operator` takes the schema of an input, not the input.
fn leaf() -> PhysNode {
    PhysNode::Range(RangeNode {
        start: 0,
        end: 1,
        step: 1,
        num_slices: None,
        output: AttrId(0),
    })
}

fn distinct() -> PhysNode {
    PhysNode::StreamDistinct(StreamDistinctPlan {
        input: Box::new(leaf()),
        operator_id: DISTINCT,
        keys: vec![0],
        args: Vec::new(),
    })
}

fn aggregate(group_by: Vec<usize>, aggregates: Vec<AggregateExpr>) -> StreamAggregatePlan {
    StreamAggregatePlan {
        input: Box::new(leaf()),
        operator_id: TOTAL,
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
    }
}

/// `SELECT count(*), sum(v)`.
fn total() -> PhysNode {
    PhysNode::StreamIncAggregate(aggregate(
        Vec::new(),
        vec![
            AggregateExpr::count_star("c"),
            AggregateExpr::new(AggregateFunction::Sum, 0, ArrowType::Int64, "s"),
        ],
    ))
}

fn context() -> StreamTaskContext {
    StreamTaskContext {
        query: QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: crate::WriterId([1; 16]),
        conf: Arc::default(),
        key_groups: 0..KEY_GROUPS,
        released: crate::released::ReleasedThrough::default(),
        exec: standalone_task_context().unwrap(),
    }
}

fn epoch(epoch: u64) -> Arc<EpochContext> {
    Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: 0,
        watermark: WatermarkView::both(0),
    })
}

fn add(rows: &mut Rows, batch: &Batch) {
    let width = batch.data().num_columns();
    let (columns, weights) = crate::ivm_state::concat(std::slice::from_ref(batch), width).unwrap();
    for (row, weight) in weights.into_iter().enumerate() {
        let values = columns
            .iter()
            .map(|column| {
                let column = column.as_primitive::<Int64Type>();
                column.iter().nth(row).unwrap()
            })
            .collect();
        *rows.entry(values).or_default() += weight;
    }
    rows.retain(|_, weight| *weight != 0);
}

/// One refresh, `scan -> distinct -> total` in one task over the versions after `from` up to `to`: the changes
/// it sent and the state it left.
async fn refresh(
    source: &Arc<MemoryChanges>,
    (from, to): (Option<i64>, i64),
    number: u64,
    backend: &Arc<dyn StateBackend>,
    restore: &[StateSnapshot],
) -> (Rows, Vec<StateSnapshot>) {
    let id = SourceId(4);
    let changes = Arc::clone(source) as Arc<dyn krishiv_exec::change_source::ChangeSource>;
    let scan = delta_scan(&plan(from, Some(to)), id, changes).unwrap();
    let units = planned(&scan)
        .await
        .into_iter()
        .map(|unit| {
            let split = SourceSplit {
                source: id,
                split: unit.split.clone(),
            };
            (split, unit)
        })
        .collect();
    let first = build(&distinct(), vec![longs(&["v"])], backend, restore).unwrap();
    let second = build(&total(), vec![first.schema()], backend, restore).unwrap();

    let task = context();
    let exec = Arc::clone(&task.exec);
    let mut step = BarrierStep::new(
        vec![Stage::Stateful(first), Stage::Stateful(second)],
        WatermarkFrom::Record,
        task,
        Box::new(move |_, _| Ok(Arc::clone(&exec))),
    )
    .unwrap();
    let control = Messages(VecDeque::from([
        SourceControl::StartEpoch {
            context: epoch(number),
            units,
            kind: BarrierKind::Checkpoint,
        },
        SourceControl::End,
    ]));
    let mut input = EpochSourceInput::new(Arc::new(scan), control, Arc::new(TokioClock))
        .with_idle_backoff(Duration::from_millis(1));

    let mut rows = Rows::new();
    loop {
        let (edge, frame) = input.next().await.unwrap().expect("a barrier");
        let cut = StepInput {
            source_positions: &[],
            ended_splits: &[],
            source_gaps: &[],
        };
        step.accept(edge, frame, &cut).await.unwrap();
        let mut ended = false;
        while let Some(output) = step.next_output().await.unwrap() {
            match output {
                StreamFrame::Data(batch) => add(&mut rows, &batch),
                StreamFrame::Barrier(_) => ended = true,
                _ => {}
            }
        }
        if ended {
            let ack = step.take_ack().expect("an ack");
            assert_eq!(ack.epoch, EpochId(number));
            return (rows, ack.state);
        }
    }
}

#[tokio::test]
async fn a_chain_over_a_change_scan_is_refreshed_from_its_state() {
    let source = Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 1)],
        &[(2, 1), (3, 2)],
        &[(1, -1), (2, -1), (4, 1)],
    ]));

    // 1, 2, 2, 3, 3: three values that add up to 6.
    let kept = backend();
    let (mut result, state) = refresh(&source, (None, 1), 0, &kept, &[]).await;
    assert_eq!(result, Rows::from([(vec![Some(3), Some(6)], 1)]));
    let operators: Vec<u32> = state.iter().map(|s| s.namespace.operator.0).collect();
    assert!(operators.contains(&DISTINCT.0) && operators.contains(&TOTAL.0));

    // 2, 3, 3, 4: 1 is gone, one copy of 2 is left.
    let (changes, _) = refresh(&source, (Some(1), 2), 1, &kept, &state).await;
    let expected = Rows::from([(vec![Some(3), Some(6)], -1), (vec![Some(3), Some(9)], 1)]);
    assert_eq!(changes, expected);

    for (row, weight) in changes {
        *result.entry(row).or_default() += weight;
    }
    result.retain(|_, weight| *weight != 0);
    let (full, _) = refresh(&source, (None, 2), 0, &backend(), &[]).await;
    assert_eq!(result, full);
}

fn column(id: u64) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        BoundColumn {
            id: AttrId(id),
            name: format!("c{id}"),
            data_type: DataType::Long,
            nullable: true,
        },
    ))))
}

/// `SELECT l.k, l.a, r.b FROM l JOIN r ON l.k = r.k AND l.a < r.b`; the right side sends `projection`.
fn join(projection: Vec<usize>) -> PhysNode {
    let less = ResolvedFunction {
        id: FunctionId::Builtin(Builtin::Lt),
        kind: FunctionKind::Scalar,
        args: vec![column(1), column(2)],
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
        deterministic: true,
    };
    let less = Expr::new(ExprNode::Resolved(ResolvedExpr::Function(less)));
    let input = |projection| DeltaJoinInput {
        input: leaf(),
        keys: vec![0],
        projection,
    };
    PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
        operator_id: OperatorId(3),
        inputs: vec![input(vec![0, 1]), input(projection)],
        null_safe: vec![false],
        residual: Some(Residual {
            layout: vec![AttrId(0), AttrId(1), AttrId(2)],
            conjuncts: vec![Arc::new(less)],
        }),
    })
}

fn pairs(schema: SchemaRef, rows: &[(i64, i64)]) -> Batch {
    let keys = Int64Array::from_iter_values(rows.iter().map(|row| row.0));
    let values = Int64Array::from_iter_values(rows.iter().map(|row| row.1));
    let data = RecordBatch::try_new(schema, vec![Arc::new(keys), Arc::new(values)]).unwrap();
    let weights = Int64Array::from_iter_values(rows.iter().map(|_| 1));
    Batch::with_weights(data, Weights::Column(weights)).unwrap()
}

#[tokio::test]
async fn a_join_evaluates_its_residual_over_the_projected_columns() {
    let (left, right) = (longs(&["k", "a"]), longs(&["k", "b"]));
    let inputs = vec![Arc::clone(&left), Arc::clone(&right)];
    let operator = build(&join(vec![1]), inputs, &backend(), &[]).unwrap();
    let schema = operator.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["k", "a", "b"]);

    let task = context();
    let mut local = operator.local_state(&task).await.unwrap();
    let start = EmitTrigger::EpochStart(epoch(0));
    while !matches!(
        operator.emit(&start, &mut local).await.unwrap(),
        EmitStep::Done(_)
    ) {}
    let sides = [
        pairs(left, &[(1, 5), (1, 20), (2, 1)]),
        pairs(right, &[(1, 10), (3, 9)]),
    ];
    for (input, batch) in (0..).zip(&sides) {
        operator.process(input, batch, &mut local).unwrap();
    }
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(0),
        kind: BarrierKind::Checkpoint,
    });
    let mut rows = Rows::new();
    loop {
        match operator.emit(&barrier, &mut local).await.unwrap() {
            EmitStep::Batch(batch) => add(&mut rows, &batch),
            EmitStep::Continue => {}
            EmitStep::NeedMemory { bytes } => panic!("no memory for {bytes} bytes"),
            EmitStep::Done(state) => {
                assert!(state.is_some());
                break;
            }
        }
    }
    let expected = Rows::from([(vec![Some(1), Some(5), Some(10)], 1)]);
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn a_match_join_reads_its_condition_over_both_sides_and_returns_its_own_columns() {
    let PhysNode::StreamDeltaJoin(plan) = join(vec![1]) else {
        panic!("a delta join");
    };
    let node = |join_type| {
        PhysNode::StreamMatchJoin(StreamMatchJoinPlan {
            operator_id: plan.operator_id,
            inputs: plan.inputs.clone(),
            join_type,
            null_safe: plan.null_safe.clone(),
            residual: plan.residual.clone(),
        })
    };
    for (join_type, columns) in [
        (JoinType::LeftOuter, vec!["k", "a", "b"]),
        (JoinType::LeftAnti, vec!["k", "a"]),
        (JoinType::Existence, vec!["k", "a", "exists"]),
    ] {
        let inputs = vec![longs(&["k", "a"]), longs(&["k", "b"])];
        let operator = build(&node(join_type), inputs, &backend(), &[]).unwrap();
        let schema = operator.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, columns, "{join_type:?}");
    }

    let (left, right) = (longs(&["k", "a"]), longs(&["k", "b"]));
    let inputs = vec![Arc::clone(&left), Arc::clone(&right)];
    let operator = build(&node(JoinType::LeftAnti), inputs, &backend(), &[]).unwrap();
    let task = context();
    let mut local = operator.local_state(&task).await.unwrap();
    let start = EmitTrigger::EpochStart(epoch(0));
    while !matches!(
        operator.emit(&start, &mut local).await.unwrap(),
        EmitStep::Done(_)
    ) {}
    let sides = [
        pairs(left, &[(1, 5), (1, 20), (2, 1)]),
        pairs(right, &[(1, 10), (3, 9)]),
    ];
    for (input, batch) in (0..).zip(&sides) {
        operator.process(input, batch, &mut local).unwrap();
    }
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(0),
        kind: BarrierKind::Checkpoint,
    });
    let mut rows = Rows::new();
    loop {
        match operator.emit(&barrier, &mut local).await.unwrap() {
            EmitStep::Batch(batch) => add(&mut rows, &batch),
            EmitStep::Continue => {}
            EmitStep::NeedMemory { bytes } => panic!("no memory for {bytes} bytes"),
            EmitStep::Done(_) => break,
        }
    }
    // `(1, 5)` has a match with a greater `b`, `(1, 20)` only one with a lesser, `(2, 1)` none.
    let expected = Rows::from([(vec![Some(1), Some(20)], 1), (vec![Some(2), Some(1)], 1)]);
    assert_eq!(rows, expected);
}

/// The projection keeps the output's columns; the compared value and the key are read from the input.
#[tokio::test]
async fn an_as_of_join_pads_a_row_without_a_match_and_returns_the_projected_columns() {
    let PhysNode::StreamDeltaJoin(plan) = join(vec![1]) else {
        panic!("a delta join");
    };
    let node = PhysNode::StreamAsOfJoin(StreamAsOfJoinPlan {
        operator_id: plan.operator_id,
        inputs: plan.inputs,
        left_value: 1,
        right_value: 1,
        ties: vec![1],
        forward: false,
        allow_exact: true,
        left_outer: true,
        residual: None,
    });
    let (left, right) = (longs(&["k", "a"]), longs(&["k", "b"]));
    let inputs = vec![Arc::clone(&left), Arc::clone(&right)];
    let operator = build(&node, inputs, &backend(), &[]).unwrap();
    let schema = operator.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["k", "a", "b"]);
    let task = context();
    let mut local = operator.local_state(&task).await.unwrap();
    let start = EmitTrigger::EpochStart(epoch(0));
    while !matches!(
        operator.emit(&start, &mut local).await.unwrap(),
        EmitStep::Done(_)
    ) {}
    let sides = [
        pairs(left, &[(1, 5), (1, 20), (2, 1)]),
        pairs(right, &[(1, 10), (1, 18), (3, 9)]),
    ];
    for (input, batch) in (0..).zip(&sides) {
        operator.process(input, batch, &mut local).unwrap();
    }
    let barrier = EmitTrigger::Barrier(BarrierFrame {
        epoch: EpochId(0),
        kind: BarrierKind::Checkpoint,
    });
    let mut rows = Rows::new();
    loop {
        match operator.emit(&barrier, &mut local).await.unwrap() {
            EmitStep::Batch(batch) => add(&mut rows, &batch),
            EmitStep::Continue => {}
            EmitStep::NeedMemory { bytes } => panic!("no memory for {bytes} bytes"),
            EmitStep::Done(_) => break,
        }
    }
    let expected = Rows::from([
        (vec![Some(1), Some(5), None], 1),
        (vec![Some(1), Some(20), Some(18)], 1),
        (vec![Some(2), Some(1), None], 1),
    ]);
    assert_eq!(rows, expected);
}

#[test]
fn a_recomputed_group_has_its_keys_and_aggregates() {
    let max = AggregateExpr::new(AggregateFunction::Max, 1, ArrowType::Int64, "m");
    let node = PhysNode::StreamRecomputeGroups(aggregate(vec![0], vec![max]));
    let operator = build(&node, vec![longs(&["k", "v"])], &backend(), &[]).unwrap();
    let schema = operator.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["k", "m"]);
}

#[test]
fn a_plan_that_does_not_fit_is_refused() {
    let one = || longs(&["v"]);
    let two = || longs(&["k", "v"]);
    let refused = |node: &PhysNode, inputs| build(node, inputs, &backend(), &[]).is_err();

    // Not a stateful incremental operator.
    assert!(refused(&leaf(), Vec::new()));
    // Too few and too many inputs.
    assert!(refused(&distinct(), Vec::new()));
    assert!(refused(&total(), vec![one(), one()]));
    assert!(refused(&join(vec![1]), vec![two()]));
    assert!(refused(&join(vec![1]), vec![two(), two(), two()]));
    // A projected column the input does not have.
    assert!(!refused(&join(vec![1]), vec![two(), two()]));
    assert!(refused(&join(vec![2]), vec![two(), two()]));
}
