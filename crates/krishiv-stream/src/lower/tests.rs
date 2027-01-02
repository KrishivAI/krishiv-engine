// SPDX-License-Identifier: Apache-2.0
//! Tests of the lowering of a stateless plan: the source's columns, the refusals, each task's
//! contexts, and a filter and a projection run from a memory source to a memory sink.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::aggregate::{AggregateExpr, AggregateOutput};
use krishiv_exec::physical::{
    AggregatePlan, ExprEnv, ProjectItemPlan, RangeNode, StreamDedupKey, StreamDedupKind,
    StreamDedupPlan, StreamDedupTime, StreamSessionPlan, StreamSourcePlan, StreamWatermarkPlan,
};
use krishiv_exec::planner::{ExplainNode, MemoryTables as NoTables};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, ReadSource,
    ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;
use krishiv_types::stream::{EpochContext, EpochId, SourceId, WatermarkId, WatermarkView};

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
            time: None,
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

/// The watermark `id` on the only column of `input`, `delay_ms` behind.
pub(crate) fn watermark(id: u32, input: PhysNode, delay_ms: i64) -> PhysNode {
    PhysNode::StreamWatermark(StreamWatermarkPlan {
        id: WatermarkId(id),
        input: Box::new(input),
        column: 0,
        delay_us: delay_ms * 1000,
    })
}

/// A source whose only column has this type.
fn typed(data_type: ArrowType) -> Arc<dyn StreamSource> {
    let schema = Schema::new(vec![Field::new("t", data_type, true)]);
    Arc::new(MemorySource::new(SourceId(0), Arc::new(schema)))
}

fn micros() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, None)
}

/// `(stage, watermark, column)` of every watermark of `query`.
fn guards(query: &LoweredQuery) -> Vec<(usize, u32, EventTimeColumn)> {
    (query.guards.iter())
        .map(|(stage, guard)| (*stage, guard.watermark.0, guard.column))
        .collect()
}

/// Event times are read from a stage's input, so a watermark on the result adds a stage.
#[test]
fn a_watermark_on_the_result_is_read_by_a_stage_of_its_own() {
    let query = lowered(watermark(0, leaf(), 5), typed(micros()), vec![0]).unwrap();
    assert_eq!(query.stages.len(), 2);
    assert_eq!(guards(&query), [(1, 0, EventTimeColumn::Timestamp(0))]);
    assert_eq!(query.delays_ms(), &BTreeMap::from([(WatermarkId(0), 5)]));
}

/// The future-row limit is a conf of the run, so each run's tasks get it.
#[test]
fn the_tasks_watermarks_follow_the_runs_future_row_limit() {
    let query = lowered(watermark(0, leaf(), 5), typed(micros()), vec![0]).unwrap();
    let run = |confs: &[(&str, &str)]| TaskRun {
        conf: Arc::new(
            (confs.iter())
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        ),
        ..task_run()
    };
    let policies = |confs: &[(&str, &str)]| {
        let tasks = query.tasks(&run(confs), 2, &StateAssignment::stateless())?;
        let guards = tasks.iter().flat_map(|task| &task.guards);
        Ok::<_, KrishivError>(guards.map(|(_, guard)| guard.policy).collect::<Vec<_>>())
    };
    let (ahead, action) = (
        "krishiv.stream.futureRows.maxAhead",
        "krishiv.stream.futureRows.action",
    );
    let cap = FutureRowsPolicy {
        max_ahead: std::time::Duration::from_secs(600),
        action: crate::future_rows::FutureRowsAction::Cap,
    };
    assert_eq!(policies(&[]).unwrap(), [None, None]);
    let capped = policies(&[(ahead, "10m"), (action, "cap")]).unwrap();
    assert_eq!(capped, [Some(cap), Some(cap)]);
    let error = policies(&[(ahead, "10m"), (action, "side_output")]).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
}

#[test]
fn a_watermark_on_a_window_reads_its_end() {
    let window = ArrowType::Struct(
        vec![
            Field::new("start", micros(), true),
            Field::new("end", micros(), true),
        ]
        .into(),
    );
    let query = lowered(watermark(0, leaf(), 5), typed(window), vec![0]).unwrap();
    assert_eq!(guards(&query), [(1, 0, EventTimeColumn::WindowEnd(0))]);
}

/// A stage reads one watermark's event times, so the outer one gets the next stage.
#[test]
fn two_watermarks_on_the_same_rows_are_read_by_two_stages() {
    let both = watermark(0, watermark(1, leaf(), 7), 5);
    let query = lowered(both, typed(micros()), vec![0]).unwrap();
    let column = EventTimeColumn::Timestamp(0);
    assert_eq!(guards(&query), [(1, 1, column), (2, 0, column)]);
    assert_eq!(query.stages.len(), 3);
    let delays = BTreeMap::from([(WatermarkId(0), 5), (WatermarkId(1), 7)]);
    assert_eq!(query.delays_ms(), &delays);

    let twice = watermark(0, watermark(0, leaf(), 7), 5);
    let error = lowered(twice, typed(micros()), vec![0]).unwrap_err();
    assert!(error.to_string().contains("two watermarks with the id 0"));
}

/// An aggregate reads the event times of its input itself. The delay may change between two runs of
/// a query, so it is not part of what the state was made by.
#[test]
fn an_aggregate_over_a_watermark_reads_it_and_ignores_the_delay_in_its_definition() {
    let count = |input: PhysNode| {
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
            time: None,
        });
        let worker = WorkerContext::new(Arc::new(NoTables::new()));
        lower(&plan(root), &worker, OutputMode::Update, |_| {
            Ok(SourceBinding {
                source: typed(micros()),
                columns: vec![0],
            })
        })
        .unwrap()
    };
    let (short, long) = (
        count(watermark(0, leaf(), 5)),
        count(watermark(0, leaf(), 9)),
    );
    assert_eq!(guards(&short), [(1, 0, EventTimeColumn::Timestamp(0))]);
    assert!(matches!(short.stages[1], StagePlan::Stateful(_)));
    let hashes = |query: &LoweredQuery| {
        let stage = query.stateful().remove(0);
        (stage.lineage, stage.detail)
    };
    assert_eq!(hashes(&short), hashes(&long));
}

/// The watermark closes the groups of an aggregate by event time, which is what append mode emits. The state of such
/// an aggregate has a name of its own, the same in every mode.
#[test]
fn an_aggregate_by_event_time_runs_in_append_mode() {
    let count = |time: Option<StreamDedupTime>, mode| {
        let root = PhysNode::StreamIncAggregate(StreamAggregatePlan {
            input: Box::new(watermark(0, leaf(), 5)),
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
            time,
        });
        let worker = WorkerContext::new(Arc::new(NoTables::new()));
        lower(&plan(root), &worker, mode, |_| {
            Ok(SourceBinding {
                source: typed(micros()),
                columns: vec![0],
            })
        })
    };
    let states = |time, mode| {
        let stage = count(time, mode).unwrap().stateful().remove(0);
        stage.states.keys().cloned().collect::<Vec<_>>()
    };
    let time = Some(StreamDedupTime {
        column: 0,
        window: false,
    });
    let append = states(time, OutputMode::Append);
    assert_eq!(append, ["wagg0.k1"]);
    assert_eq!(states(time, OutputMode::Update), append);
    assert_eq!(states(time, OutputMode::Complete), append);
    assert_eq!(states(None, OutputMode::Update), ["agg.k1"]);

    let error = count(None, OutputMode::Append).unwrap_err().to_string();
    assert!(error.contains("without a watermark in append"), "{error}");
}

/// Append mode emits only final rows, so an aggregate can read those of another one, by the same watermark. In the other
/// modes a row comes again, and a second watermark would say something else about what is late.
#[test]
fn an_aggregate_reads_another_one_in_append_mode_only() {
    let count_of = |input: PhysNode, window| {
        PhysNode::StreamIncAggregate(StreamAggregatePlan {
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
            time: Some(StreamDedupTime { column: 0, window }),
        })
    };
    let count = |input| count_of(input, false);
    let run_over = |column: ArrowType, root: PhysNode, mode| {
        let worker = WorkerContext::new(Arc::new(NoTables::new()));
        lower(&plan(root), &worker, mode, |_| {
            Ok(SourceBinding {
                source: typed(column.clone()),
                columns: vec![0],
            })
        })
    };
    let run = |root, mode| run_over(micros(), root, mode);
    let first = || count(watermark(0, leaf(), 5));
    let both = run(count(first()), OutputMode::Append).unwrap();
    let stateful = both.stateful();
    assert_eq!(stateful.len(), 2);
    assert_ne!(stateful[0].lineage, stateful[1].lineage);
    assert_eq!(both.delays_ms().len(), 1);

    for mode in [OutputMode::Update, OutputMode::Complete] {
        let error = run(count(first()), mode).unwrap_err().to_string();
        assert!(error.contains("StreamIncAggregate"), "{error}");
    }
    // The second watermark is refused below a second aggregate, and on the query's own result.
    for root in [count(watermark(1, first(), 5)), watermark(1, first(), 5)] {
        let again = run(root, OutputMode::Append).unwrap_err();
        assert_eq!(again.error_class().name(), "_LEGACY_ERROR_TEMP_3076");
    }
    // An aggregate by session reads the rows of another aggregate in the same way.
    let by_session = |input: PhysNode| {
        let PhysNode::StreamIncAggregate(plan) = count(input) else {
            panic!("an aggregate");
        };
        // It groups by the session and the count below it.
        let mut aggregate = plan.aggregate;
        aggregate.group_by = vec![1, 0];
        PhysNode::StreamSessionAggregate(StreamSessionPlan {
            input: plan.input,
            operator_id: krishiv_exec::physical::OperatorId(8),
            aggregate,
            session: 0,
            watermark: true,
        })
    };
    // Its session is a window, so the aggregate below counts windows here.
    let window = || {
        let bound = |name| Field::new(name, micros(), true);
        ArrowType::Struct(vec![bound("start"), bound("end")].into())
    };
    let windows = || count_of(watermark(0, leaf(), 5), true);
    let both = run_over(window(), by_session(windows()), OutputMode::Append).unwrap();
    assert_eq!(both.stateful().len(), 2);
    let error = run_over(window(), by_session(windows()), OutputMode::Complete).unwrap_err();
    assert!(error.to_string().contains("StreamIncAggregate"), "{error}");
    let again = by_session(watermark(1, windows(), 5));
    let error = run_over(window(), again, OutputMode::Append).unwrap_err();
    assert_eq!(error.error_class().name(), "_LEGACY_ERROR_TEMP_3076");
}

/// `GROUP BY k, session` over a source of a window and a key, as each output mode lowers it.
#[test]
fn a_session_aggregate_is_a_stage_with_its_sessions_and_an_index_of_their_ends() {
    let lowered = |watermark, session, mode| {
        let mut input = leaf();
        if let PhysNode::StreamSource(source) = &mut input {
            source.output.push(BoundColumn {
                id: AttrId(1),
                name: "k".to_owned(),
                data_type: DataType::Long,
                nullable: true,
            });
        }
        let root = PhysNode::StreamSessionAggregate(StreamSessionPlan {
            input: Box::new(input),
            operator_id: krishiv_exec::physical::OperatorId(7),
            aggregate: AggregatePlan {
                group_by: vec![1, 0],
                aggregates: vec![AggregateExpr::count_star("c")],
                distinct: vec![false],
                output: AggregateOutput::Final,
                unsorted_map_keys_from: None,
                unique_keys: false,
                sorted_key: None,
            },
            session,
            watermark,
        });
        let window = ArrowType::Struct(
            vec![
                Field::new("start", micros(), true),
                Field::new("end", micros(), true),
            ]
            .into(),
        );
        let schema = Schema::new(vec![
            Field::new("s", window, true),
            Field::new("k", ArrowType::Int64, true),
        ]);
        let worker = WorkerContext::new(Arc::new(NoTables::new()));
        lower(&plan(root), &worker, mode, |_| {
            Ok(SourceBinding {
                source: Arc::new(MemorySource::new(SourceId(0), Arc::new(schema))),
                columns: vec![0, 1],
            })
        })
    };
    let stage = |watermark, mode| {
        let query = lowered(watermark, 0, mode).unwrap();
        assert_eq!(query.schema().fields().len(), 3);
        query.stateful().remove(0)
    };
    let append = stage(true, OutputMode::Append);
    assert_eq!(append.kind, OperatorKind::SessionWindowStateStoreSave);
    let states: Vec<_> = append.states.keys().map(String::as_str).collect();
    assert_eq!(states, ["session.k1", "session_expiry_index.k1"]);
    assert!(append.lineage != 0 && append.detail != 0);
    // The mode and the watermark may change at a restart.
    assert_eq!(stage(true, OutputMode::Complete), append);
    assert_eq!(stage(false, OutputMode::Complete), append);

    for (watermark, session, mode, want) in [
        (
            false,
            0,
            OutputMode::Append,
            "without a watermark in append",
        ),
        (true, 0, OutputMode::Update, "session window in update"),
        (true, 2, OutputMode::Append, "not one of its grouping keys"),
    ] {
        let error = lowered(watermark, session, mode).unwrap_err().to_string();
        assert!(error.contains(want), "{error}");
    }
}

/// A deduplication is a stage with its own state: a watermark below it is read from its input, and
/// what is above it is a stage after it.
#[test]
fn a_deduplication_is_a_stateful_stage_that_reads_the_watermark_below_it() {
    let dedup = |delay_us: i64| {
        PhysNode::StreamDedup(StreamDedupPlan {
            operator_id: krishiv_exec::physical::OperatorId(7),
            input: Box::new(watermark(0, leaf(), 5)),
            keys: vec![StreamDedupKey {
                column: 0,
                field: None,
                data_type: DataType::Timestamp,
            }],
            time: Some(StreamDedupTime {
                column: 0,
                window: false,
            }),
            kind: StreamDedupKind::WithinWatermark { delay_us },
        })
    };
    let query = lowered(dedup(5_000), typed(micros()), vec![0]).unwrap();
    assert_eq!(guards(&query), [(1, 0, EventTimeColumn::Timestamp(0))]);
    assert!(matches!(query.stages[1], StagePlan::Stateful(_)));
    let stage = query.stateful().remove(0);
    assert!(stage.lineage != 0 && stage.detail != 0);
    // A restart restores the declared states only, so the expiry index is one of them.
    let states: Vec<_> = stage.states.keys().map(String::as_str).collect();
    assert_eq!(states, ["dedup_expiry.k1", "dedup_expiry_index.k1"]);

    let longer = lowered(dedup(9_000), typed(micros()), vec![0]).unwrap();
    let longer = longer.stateful().remove(0);
    assert_eq!(
        (stage.lineage, stage.detail),
        (longer.lineage, longer.detail)
    );

    let twice = PhysNode::StreamDedup(StreamDedupPlan {
        operator_id: krishiv_exec::physical::OperatorId(8),
        input: Box::new(dedup(5_000)),
        keys: vec![StreamDedupKey {
            column: 0,
            field: None,
            data_type: DataType::Timestamp,
        }],
        time: None,
        kind: StreamDedupKind::Keys,
    });
    let chain = lowered(twice, typed(micros()), vec![0]).unwrap();
    let stages = chain.stateful();
    assert_eq!(stages.len(), 2);
    assert_ne!(stages[0].lineage, stages[1].lineage);
    let states: Vec<_> = stages.iter().map(|s| s.states.len()).collect();
    assert_eq!(states.iter().sum::<usize>(), 3);
}

/// `dropDuplicates([])`: a stage without state that lets the query start and fails its first batch.
#[test]
fn a_deduplication_without_keys_fails_its_first_batch() {
    let dedup = PhysNode::StreamDedup(StreamDedupPlan {
        operator_id: krishiv_exec::physical::OperatorId(7),
        input: Box::new(leaf()),
        keys: Vec::new(),
        time: None,
        kind: StreamDedupKind::Keys,
    });
    let query = lowered(dedup, abc(), vec![0]).unwrap();
    assert!(query.stateful().is_empty());
    let Some(StagePlan::Stateless(stage)) = query.stages.last() else {
        panic!("the stage keeps no state");
    };
    let run = task_run();
    let ctx = TaskContext::for_stream(run.query, run.executor, OperatorId(7), "StreamDedup");
    let mut local = stage.local_state(&ctx).unwrap();
    let rows = RecordBatch::new_empty(Arc::clone(query.schema()));
    let error = stage.execute(&Batch::new(rows), &mut local).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_STREAM_KEYS_EMPTY");
}
