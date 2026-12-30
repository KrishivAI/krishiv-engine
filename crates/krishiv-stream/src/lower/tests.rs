// SPDX-License-Identifier: Apache-2.0
//! Tests of the lowering of a stateless plan: the source's columns, the refusals, each task's
//! contexts, and a filter and a projection run from a memory source to a memory sink.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_exec::aggregate::{AggregateExpr, AggregateOutput};
use krishiv_exec::physical::{
    AggregatePlan, ExprEnv, ProjectItemPlan, RangeNode, StreamSourcePlan,
};
use krishiv_exec::planner::{ExplainNode, MemoryTables as NoTables};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, ReadSource,
    ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;
use krishiv_types::stream::{EpochContext, EpochId, SourceId, WatermarkView};

use super::*;
use crate::coordinator::run::EpochOutcome;
use crate::local::tests::{Setup, new_loop, runtime, sink_id};
use crate::recovery::StateAssignment;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::sources::memory::MemorySource;

fn ints(names: &[&str]) -> SchemaRef {
    let fields: Vec<_> = (names.iter())
        .map(|n| Field::new(*n, ArrowType::Int64, false))
        .collect();
    Arc::new(Schema::new(fields))
}

fn call(id: FunctionId, args: Vec<Expr>, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args: args.into_iter().map(Arc::new).collect(),
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
        },
    ))))
}

pub(crate) fn leaf() -> PhysNode {
    PhysNode::StreamSource(StreamSourcePlan {
        source: ReadSource::files("memory".to_owned(), Vec::new(), BTreeMap::new()),
        output: vec![BoundColumn {
            id: AttrId(0),
            name: "v".to_owned(),
            data_type: DataType::Long,
            nullable: false,
        }],
    })
}

/// `SELECT v, current_timestamp() AS t WHERE v > 1`.
fn filter_and_project() -> PhysNode {
    let v = Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
        id: AttrId(0),
        name: "v".to_owned(),
        data_type: DataType::Long,
        nullable: false,
    })));
    let one = Expr::new(ExprNode::Literal(Literal::Long(1)));
    let gt = FunctionId::Builtin(Builtin::Gt);
    let now = FunctionId::Registry {
        name: "current_timestamp".to_owned(),
        id: 0,
    };
    let filter = PhysNode::Filter {
        input: Box::new(leaf()),
        layout: vec![AttrId(0)],
        predicate: call(gt, vec![v, one], DataType::Boolean),
        subqueries: Vec::new(),
    };
    PhysNode::Project {
        input: Box::new(filter),
        layout: vec![AttrId(0)],
        items: vec![
            ProjectItemPlan::Column {
                index: 0,
                name: None,
            },
            ProjectItemPlan::Expr {
                name: "t".to_owned(),
                expr: call(now, Vec::new(), DataType::Timestamp),
            },
        ],
        nullable: None,
        subqueries: Vec::new(),
    }
}

fn plan(root: PhysNode) -> PhysicalPlan {
    PhysicalPlan::new(
        root,
        Arc::new(Schema::empty()),
        ExplainNode::leaf("Stream", ""),
        ExprEnv {
            ansi: true,
            legacy_statistical_aggregate: false,
            zone: Some(0),
            zone_name: None,
            query_start_micros: 7,
            user: Arc::from("u"),
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            legacy_time_parser: false,
            exception_time_parser: false,
            no_second_offsets: false,
            binary_output_style: None,
            spark_version: None,
        },
    )
}

pub(crate) fn lowered(
    root: PhysNode,
    source: Arc<dyn StreamSource>,
    columns: Vec<usize>,
) -> Result<LoweredQuery, KrishivError> {
    let worker = WorkerContext::new(Arc::new(NoTables::new()));
    lower(&plan(root), &worker, OutputMode::Append, |leaf| {
        assert_eq!(leaf.output.len(), 1);
        Ok(SourceBinding { source, columns })
    })
}

fn abc() -> Arc<dyn StreamSource> {
    Arc::new(MemorySource::new(SourceId(0), ints(&["a", "b", "c"])))
}

fn task_run() -> TaskRun {
    let (query, executor) = runtime();
    TaskRun {
        released: Default::default(),
        query_id: QueryId(7),
        generation: 1,
        writer: crate::checkpoint_file::WriterId([3; 16]),
        conf: Arc::new(BTreeMap::new()),
        query,
        executor,
    }
}

/// What the first stage makes of one row `1, 2, 3` of the source `a, b, c`.
fn selected(columns: Vec<usize>) -> Batch {
    let query = lowered(leaf(), abc(), columns).unwrap();
    assert_eq!(query.stages.len(), 1);
    let row = [1, 2, 3].map(|v| Arc::new(Int64Array::from(vec![v])) as _);
    let row = RecordBatch::try_new(ints(&["a", "b", "c"]), row.to_vec()).unwrap();
    let run = task_run();
    let ctx = TaskContext::for_stream(run.query, run.executor, OperatorId(1), "StreamSource");
    let StagePlan::Stateless(select) = &query.stages[0] else {
        panic!("the source stage keeps no state");
    };
    let mut local = select.local_state(&ctx).unwrap();
    let out = match select.execute(&Batch::new(row), &mut local).unwrap() {
        OperatorOutput::NeedMoreInput(Some(out)) => out,
        other => panic!("the source stage gave {other:?}"),
    };
    assert_eq!(&out.schema(), query.schema());
    out
}

#[test]
fn the_first_stage_keeps_the_columns_of_the_leaf_in_order() {
    let out = selected(vec![2, 0]);
    assert_eq!(out.schema(), ints(&["c", "a"]));
    let value = |i: usize| out.data().column(i).as_primitive::<Int64Type>().value(0);
    assert_eq!((value(0), value(1)), (3, 1));
}

/// `count(*)`-like readers need the rows even when no column is read.
#[test]
fn a_leaf_without_columns_keeps_its_row_count() {
    let out = selected(Vec::new());
    assert_eq!((out.data().num_columns(), out.num_rows()), (0, 1));
}

#[test]
fn a_column_the_source_lacks_is_an_internal_error() {
    let error = lowered(leaf(), abc(), vec![3]).unwrap_err().to_string();
    assert!(
        error.contains("reads a column its source does not have"),
        "{error}"
    );
}

#[test]
fn the_refusal_of_a_leaf_is_the_callers() {
    let worker = WorkerContext::new(Arc::new(NoTables::new()));
    let refused = lower(&plan(leaf()), &worker, OutputMode::Append, |_| {
        Err(InternalError {
            message: "not this leaf".to_owned(),
        }
        .into())
    });
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("not this leaf"), "{error}");
}

#[test]
fn another_node_is_refused_by_name() {
    let range = PhysNode::Range(RangeNode {
        start: 0,
        end: 64,
        step: 1,
        num_slices: Some(1),
        output: AttrId(0),
    });
    let error = lowered(range, abc(), vec![0]).unwrap_err().to_string();
    assert!(
        error.contains("the operator Range in a streaming query"),
        "{error}"
    );
}

#[tokio::test]
async fn every_task_runs_the_chain_on_the_epochs_clock() {
    let setup = Setup::new();
    let query = lowered(filter_and_project(), setup.source, vec![0]).unwrap();
    let tasks = query
        .tasks(&task_run(), 2, &StateAssignment::stateless())
        .unwrap();
    assert_eq!(tasks.len(), 2);
    for (partition, task) in (0..).zip(&tasks) {
        let id = TaskId {
            fragment: 0,
            partition,
        };
        assert_eq!((task.ctx.task, task.ctx.generation), (id, 1));
        assert!(task.ctx.key_groups.is_empty());
        assert_eq!(task.stages.len(), 3);
        for micros in [5, 9] {
            let epoch = EpochContext {
                epoch: EpochId(0),
                batch_timestamp_us: micros,
                watermark: WatermarkView::default(),
            };
            for stage in 0..3 {
                let ctx = (task.contexts)(&epoch, stage).unwrap();
                assert_eq!(ctx.epoch_time(), Some(micros));
            }
            let error = (task.contexts)(&epoch, 3).err().unwrap().to_string();
            assert!(error.contains("has no stage 3"), "{error}");
        }
    }
}

/// Each epoch's rows carry that epoch's batch time, over tasks that live through both.
#[tokio::test]
async fn a_filter_and_a_projection_run_from_source_to_sink() {
    let setup = Setup::new();
    let query = lowered(
        filter_and_project(),
        Arc::<MemorySource>::clone(&setup.source),
        vec![0],
    )
    .unwrap();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let run = task_run();
    let tasks = query.tasks(&run, 2, &StateAssignment::stateless()).unwrap();
    let io = (setup.start_tasks(Arc::new(sink), tasks, run.query, run.executor)).unwrap();
    let mut epochs = new_loop(&io);
    for (epoch, micros, values) in [(0, 10, [0, 1, 2, 3]), (1, 20, [4, 1, 0, 5])] {
        let column = Arc::new(Int64Array::from(values.to_vec()));
        let batch = RecordBatch::try_new(setup.source.schema(), vec![column]).unwrap();
        setup.source.add(batch).unwrap();
        let outcome = epochs.run_epoch(micros, &[]).await.unwrap();
        assert_eq!(outcome, EpochOutcome::Ran(EpochId(epoch)));
    }
    let mut out = Vec::new();
    for batch in tables.rows("t") {
        assert_eq!(&batch.schema(), query.schema());
        let v = batch.column(0).as_primitive::<Int64Type>().values();
        let t = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        out.extend(v.iter().copied().zip(t.values().iter().copied()));
    }
    out.sort_unstable();
    assert_eq!(out, [(2, 10), (3, 10), (4, 20), (5, 20)]);
    io.end_tasks();
    assert!(epochs.wait_for_close().await);
}

/// The descriptor a checkpoint stores holds the hashes of the operator's definition.
#[test]
fn an_aggregate_stage_says_what_it_computes() {
    let sum_over = |input: PhysNode| {
        let root = PhysNode::StreamIncAggregate(StreamAggregatePlan {
            input: Box::new(input),
            operator_id: krishiv_exec::physical::OperatorId(7),
            aggregate: AggregatePlan {
                group_by: vec![0],
                aggregates: vec![AggregateExpr::count_star("c")],
                distinct: vec![false],
                output: AggregateOutput::Final,
                unsorted_map_keys_from: None,
                unique_keys: false,
                sorted_key: None,
            },
        });
        let worker = WorkerContext::new(Arc::new(NoTables::new()));
        let query = lower(&plan(root), &worker, OutputMode::Update, |_| {
            Ok(SourceBinding {
                source: abc(),
                columns: vec![0],
            })
        });
        query.unwrap().stateful().remove(0)
    };
    let (all, some) = (sum_over(leaf()), sum_over(filter_and_project()));
    assert!(all.lineage != 0 && all.detail != 0);
    assert_ne!(all.lineage, some.lineage, "the filter is part of the input");
    assert_eq!(all.detail, some.detail);
}
