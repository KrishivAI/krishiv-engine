// SPDX-License-Identifier: Apache-2.0
//! Streaming reads (`PlanNode::StreamScan`): which plans are streaming, how one prints, and what the
//! analyzer keeps, asks and refuses.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_types::DataType;

use super::dsl::{asc, c, count_star, eq, f, int};
use crate::analyzer::testing::{block_on, context};
use crate::analyzer::{
    AnalysisError, AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, OutputMode,
    ResolutionConf, StreamingRules, TableColumn, check_batch, check_streaming,
    refuse_kept_for_stream,
};
use crate::{
    AttrId, BoundColumn, Expr, ExprNode, GroupStateTimeout, InitialState, JoinCondition, JoinKind,
    Literal, LogicalPlan, Origin, Plan, PlanNode, PythonEvalType, PythonUdfRef, ReadSource,
    SetOperation, StatefulKind, StatefulMap, StreamScan, SubqueryKind, TimeMode,
};

fn stream_of(source: ReadSource) -> LogicalPlan {
    LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source,
        output: vec![BoundColumn {
            id: AttrId(70),
            name: "value".to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }],
    }))
}

fn rate() -> LogicalPlan {
    stream_of(ReadSource::files("rate", Vec::new(), BTreeMap::new()))
}

fn run(plan: LogicalPlan) -> Result<AnalyzedPlan, AnalysisError> {
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![TableColumn {
            name: "value".to_owned(),
            data_type: DataType::Long,
            nullable: true,
            char_varchar: None,
        }],
        None,
    );
    let plan = Plan::try_new(plan).map_err(|error| AnalysisError {
        error,
        origin: Origin::UNKNOWN,
    })?;
    block_on(DefaultAnalyzer.analyze(&plan, &context(catalog, ResolutionConf::default())))
}

#[test]
fn a_plan_is_streaming_when_any_part_of_it_reads_a_stream() {
    assert!(rate().is_streaming());
    assert!(
        rate()
            .filter(c("value"))
            .project(vec![c("value")])
            .is_streaming()
    );
    // Spark: a filter that keeps nothing is still a stream; the flag comes before any optimizer rule.
    assert!(
        rate()
            .filter(Expr::literal(Literal::Boolean(false)))
            .is_streaming()
    );
    let joined = LogicalPlan::table(["t"]).join(rate(), JoinKind::Inner, JoinCondition::None);
    assert!(joined.is_streaming());
    let sub = Expr::subquery(SubqueryKind::Exists, rate());
    assert!(LogicalPlan::table(["t"]).filter(sub).is_streaming());

    assert!(!LogicalPlan::table(["t"]).is_streaming());
    let sub = Expr::subquery(SubqueryKind::Exists, LogicalPlan::table(["t"]));
    assert!(!LogicalPlan::table(["t"]).filter(sub).is_streaming());
}

#[test]
fn analysis_keeps_the_stream_and_its_column_ids() {
    let analyzed = run(rate().project(vec![c("value")])).unwrap();
    assert!(analyzed.plan.root().is_streaming());
    assert_eq!(analyzed.output[0].id, AttrId(70));
    assert_eq!(analyzed.output[0].data_type, DataType::Long);
    let text = analyzed.plan.root().to_string();
    assert!(text.contains("StreamScan"), "{text}");
    assert!(text.contains("value#70"), "{text}");
}

#[test]
fn a_streaming_table_is_looked_up_in_the_catalog() {
    let found = run(stream_of(ReadSource::table(
        vec!["t".to_owned()],
        BTreeMap::new(),
    )))
    .unwrap();
    assert!(
        !found.securables.is_empty(),
        "the table's read was asked about"
    );
    let missing = run(stream_of(ReadSource::table(
        vec!["absent".to_owned()],
        BTreeMap::new(),
    )))
    .unwrap_err();
    assert_eq!(missing.error.error_class(), ErrorClass::TableOrViewNotFound);
}

#[test]
fn a_stream_and_a_table_of_one_name_encode_apart() {
    let stream = stream_of(ReadSource::table(vec!["t".to_owned()], BTreeMap::new()));
    let PlanNode::StreamScan(StreamScan { source, output }) = &stream.node else {
        panic!("not a stream")
    };
    let table = LogicalPlan::new(PlanNode::Scan(crate::Scan {
        source: source.clone(),
        output: output.clone(),
        version: None,
        variant_requests: Vec::new(),
    }));
    assert_ne!(stream, table);
    let hash = |p: LogicalPlan| Plan::try_new(p).unwrap().structural_hash();
    assert_ne!(hash(stream), hash(table));
}

/// A second stream, with column ids of its own.
fn other() -> LogicalPlan {
    LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::files("rate", Vec::new(), BTreeMap::new()),
        output: vec![BoundColumn {
            id: AttrId(80),
            name: "value".to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }],
    }))
}

fn batch() -> LogicalPlan {
    LogicalPlan::table(["t"])
}

fn set_op(left: LogicalPlan, right: LogicalPlan, op: SetOperation, all: bool) -> LogicalPlan {
    LogicalPlan::new(PlanNode::SetOp {
        left: Arc::new(left),
        right: Arc::new(right),
        op,
        all,
    })
}

fn distinct(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Distinct {
        input: Arc::new(input),
    })
}

fn union(inputs: Vec<LogicalPlan>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Union {
        inputs: inputs.into_iter().map(Arc::new).collect(),
        by_name: false,
        allow_missing_columns: false,
    })
}

fn counted(input: LogicalPlan) -> LogicalPlan {
    input.aggregate(vec![c("value")], vec![c("value"), count_star()])
}

/// The error of starting `plan`, analyzed first, in `mode`; `None` when it may start.
fn refusal(plan: LogicalPlan, mode: OutputMode, rules: StreamingRules) -> Option<AnalysisError> {
    let analyzed = match run(plan) {
        Ok(a) => a,
        Err(e) => return Some(e),
    };
    check_streaming(analyzed.plan.root(), mode, rules).err()
}

/// Asserts what starting `plan` answers: a part of Spark's text (goldens `streaming/refusals`), or no error.
#[track_caller]
fn starts(plan: LogicalPlan, mode: OutputMode, expected: Option<&str>) {
    let got = refusal(plan, mode, StreamingRules::default()).map(|e| e.error.message().to_string());
    match (got, expected) {
        (None, None) => {}
        (Some(got), Some(want)) if got.contains(want) => {}
        (got, want) => panic!("expected {want:?}, got {got:?}"),
    }
}

const SORT: &str = "Sorting is not supported on streaming DataFrames/Datasets";

#[test]
fn the_output_mode_must_fit_the_aggregates() {
    use OutputMode::{Append, Complete, Update};
    starts(rate(), Append, None);
    starts(rate(), Update, None);
    starts(rate(), Complete, Some("no streaming aggregations"));
    starts(counted(rate()), Append, Some("without watermark"));
    starts(counted(rate()), Update, None);
    starts(counted(rate()), Complete, None);
    starts(distinct(rate()), Append, Some("without watermark"));
    starts(distinct(rate()), Update, None);
    starts(distinct(rate()), Complete, None);
}

#[test]
fn sorts_limits_and_offsets_follow_the_mode() {
    use OutputMode::{Append, Complete, Update};
    let sorted = |p: LogicalPlan| p.sort(vec![asc(c("value"))]);
    starts(sorted(rate()), Append, Some(SORT));
    starts(sorted(counted(rate())), Complete, None);
    starts(sorted(counted(rate())), Update, Some(SORT));
    // `DISTINCT` is not an aggregate to this rule.
    starts(sorted(distinct(rate())), Complete, Some(SORT));
    starts(rate().limit(int(3)), Append, None);
    starts(
        rate().limit(int(3)),
        Update,
        Some("Limits are not supported"),
    );
    starts(
        rate().offset(int(3)),
        Append,
        Some("Offset is not supported"),
    );
}

#[test]
fn set_operations_over_a_stream_keep_their_node() {
    use OutputMode::Append;
    let analyzed = run(set_op(rate(), batch(), SetOperation::Except, false)).unwrap();
    assert!(
        matches!(analyzed.plan.root().node, PlanNode::SetOp { .. }),
        "{}",
        analyzed.plan.root()
    );
    // A batch plan is rewritten as before.
    let analyzed = run(set_op(batch(), batch(), SetOperation::Except, false)).unwrap();
    assert!(!analyzed.plan.root().to_string().contains("SetOp"));

    for all in [false, true] {
        starts(
            set_op(rate(), batch(), SetOperation::Intersect, all),
            Append,
            Some("Intersect of streaming"),
        );
        starts(
            set_op(batch(), rate(), SetOperation::Except, all),
            Append,
            Some("Except on a streaming DataFrame/Dataset on the right"),
        );
        starts(
            set_op(rate(), batch(), SetOperation::Except, all),
            Append,
            None,
        );
    }
    starts(union(vec![rate(), other()]), Append, None);
    starts(
        union(vec![rate(), batch()]),
        Append,
        Some("Union between streaming and batch"),
    );
}

#[test]
fn a_distinct_over_a_streaming_definition_is_kept() {
    let with = LogicalPlan::new(PlanNode::WithCte {
        input: Arc::new(distinct(LogicalPlan::table(["d"])).sort(vec![asc(c("value"))])),
        ctes: vec![crate::Cte {
            name: "d".to_owned(),
            plan: Arc::new(rate()),
        }],
    });
    starts(with, OutputMode::Complete, Some(SORT));
}

#[test]
fn a_kept_node_analyzes_to_itself_again() {
    for plan in [
        distinct(rate()),
        set_op(rate(), batch(), SetOperation::Except, true),
    ] {
        let once = run(plan).unwrap();
        let twice = run(LogicalPlan::clone(once.plan.root())).unwrap();
        assert_eq!(once.plan.root(), twice.plan.root());
        assert_eq!(once.output, twice.output);
    }
}

#[test]
fn joins_follow_their_type_and_sides() {
    use OutputMode::{Append, Complete, Update};
    let join = |l: LogicalPlan, r: LogicalPlan, kind| {
        l.alias("a").join(
            r.alias("b"),
            kind,
            JoinCondition::On(Arc::new(eq(c("a.value"), c("b.value")))),
        )
    };
    starts(join(rate(), other(), JoinKind::Inner), Append, None);
    starts(
        counted(join(rate(), other(), JoinKind::Inner).project(vec![c("a.value")])),
        Complete,
        Some("Inner join between two streaming"),
    );
    starts(
        join(rate(), other(), JoinKind::LeftOuter),
        Append,
        Some("Stream-stream LeftOuter join"),
    );
    starts(
        join(rate(), other(), JoinKind::FullOuter),
        Update,
        Some("FullOuter join between two streaming"),
    );
    starts(join(rate(), batch(), JoinKind::LeftOuter), Append, None);
    starts(
        join(rate(), batch(), JoinKind::RightOuter),
        Append,
        Some("RightOuter join with a streaming DataFrame/Dataset on the left"),
    );
    starts(
        join(batch(), rate(), JoinKind::LeftOuter),
        Append,
        Some("LeftOuter join with a streaming DataFrame/Dataset on the right"),
    );
    starts(
        join(batch(), rate(), JoinKind::LeftAnti),
        Append,
        Some("LeftAnti joins with a streaming"),
    );
}

#[test]
fn a_subquery_may_not_read_a_stream() {
    let exists = |p| Expr::subquery(SubqueryKind::Exists, p);
    let e = run(rate().filter(exists(other()))).unwrap_err();
    assert_eq!(
        e.error.message(),
        "Invalid subquery: Streaming query is not allowed in subquery expressions."
    );
    assert!(run(batch().filter(exists(rate()))).is_err());
    starts(rate().filter(exists(batch())), OutputMode::Append, None);
}

#[test]
fn a_shared_stream_may_meet_itself() {
    let shared = Arc::new(rate().alias("s"));
    let twice = LogicalPlan::new(PlanNode::Union {
        inputs: vec![Arc::clone(&shared), shared],
        by_name: false,
        allow_missing_columns: false,
    });
    starts(twice, OutputMode::Append, None);
}

#[test]
fn window_functions_and_row_ids_are_refused() {
    let row_number = Expr::new(ExprNode::Window(crate::WindowExpr {
        function: Arc::new(Expr::function("row_number", vec![])),
        window: crate::WindowSpecRef::Spec(crate::WindowSpec {
            partition_by: Vec::new(),
            order_by: vec![asc(c("value"))],
            frame: None,
        }),
    }));
    starts(
        rate().project(vec![row_number.alias("rn")]),
        OutputMode::Append,
        Some("Window function is not supported in ROW_NUMBER() (as column `rn`)"),
    );
    // The window's columns carry their relation, a computed one none; `rank` holds the order expressions. Goldens: `streaming/refusals`.
    let rank = Expr::new(ExprNode::Window(crate::WindowExpr {
        function: Arc::new(Expr::function("rank", vec![])),
        window: crate::WindowSpecRef::Spec(crate::WindowSpec {
            partition_by: Vec::new(),
            order_by: vec![asc(c("value"))],
            frame: None,
        }),
    }));
    let computed = rate()
        .alias("s")
        .project(vec![f("abs", vec![c("value")]).alias("value")]);
    for (input, column) in [(rate().alias("s"), "S.VALUE"), (computed, "VALUE")] {
        let e = refusal(
            input.project(vec![rank.clone().alias("r")]),
            OutputMode::Append,
            StreamingRules::default(),
        )
        .unwrap();
        let parameters: BTreeMap<_, _> = e.error.message_parameters().iter().cloned().collect();
        assert_eq!(parameters["windowFunc"], "RANK(VALUE)");
        assert_eq!(
            parameters["windowSpec"],
            format!(
                "(ORDER BY {column} ASC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
            )
        );
    }
    starts(
        rate().project(vec![f("monotonically_increasing_id", vec![])]),
        OutputMode::Append,
        Some("monotonically_increasing_id() is not supported"),
    );
}

#[test]
fn a_second_aggregate_is_a_correctness_error_unless_unchecked() {
    let twice = || counted(counted(rate()).project(vec![c("value")]));
    starts(twice(), OutputMode::Update, Some("'correctness' issue"));
    let warned = StreamingRules {
        correctness: false,
        ..StreamingRules::default()
    };
    assert!(refusal(twice(), OutputMode::Update, warned).is_none());
}

#[test]
fn the_avro_state_format_is_refused_by_operator() {
    let avro = StreamingRules {
        avro_state: true,
        ..StreamingRules::default()
    };
    let text = |p| refusal(p, OutputMode::Update, avro).map(|e| e.error.message().to_string());
    assert!(text(rate()).is_none());
    assert!(
        text(counted(rate()))
            .unwrap()
            .contains("operator=aggregation")
    );
    assert!(
        text(distinct(rate()))
            .unwrap()
            .contains("operator=distinct")
    );
}

fn stateful(input: LogicalPlan, own: OutputMode, kind: StatefulKind) -> StatefulMap {
    StatefulMap {
        input: Arc::new(input),
        keys: vec![Arc::new(c("value"))],
        initial_state: None,
        udf: PythonUdfRef {
            name: "f".to_owned(),
            version: 1,
            eval_type: match kind {
                StatefulKind::GroupState { .. } => PythonEvalType::GroupedMapPandasWithState,
                StatefulKind::TransformWithState(_) => PythonEvalType::TransformWithStatePandas,
            },
            thread_safe: true,
            deterministic: true,
        },
        output: vec![BoundColumn {
            id: AttrId(80),
            name: "value".to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }],
        output_mode: own,
        kind,
    }
}

/// `input.groupBy("value").applyInPandasWithState(..)`.
fn group_state(input: LogicalPlan, own: OutputMode, timeout: GroupStateTimeout) -> LogicalPlan {
    let state = DataType::Struct(krishiv_types::StructType::new([
        krishiv_types::StructField::new("n", DataType::Long, true),
    ]));
    let kind = StatefulKind::GroupState { state, timeout };
    LogicalPlan::new(PlanNode::StatefulMap(Box::new(stateful(input, own, kind))))
}

/// `input.groupBy("value").transformWithStateInPandas(..)`.
fn transform(input: LogicalPlan, own: OutputMode) -> LogicalPlan {
    let kind = StatefulKind::TransformWithState(TimeMode::ProcessingTime);
    LogicalPlan::new(PlanNode::StatefulMap(Box::new(stateful(input, own, kind))))
}

/// The conditions of Spark's `UnsupportedOperationChecker` for `FlatMapGroupsInPandasWithState` (4.2.0, L227-236 and
/// L428-475).
#[test]
fn apply_in_pandas_with_state_follows_the_modes_and_the_aggregates() {
    use GroupStateTimeout::{EventTime, None as Never, ProcessingTime};
    use OutputMode::{Append, Complete, Update};
    let one = |own| group_state(rate(), own, Never);
    starts(one(Append), Append, None);
    starts(one(Update), Update, None);
    starts(group_state(rate(), Update, ProcessingTime), Update, None);
    starts(
        one(Update),
        Append,
        Some(
            "in update mode is not supported with Append output mode on a streaming DataFrame/Dataset",
        ),
    );
    starts(
        one(Append),
        Update,
        Some(
            "in append mode is not supported with Update output mode on a streaming DataFrame/Dataset",
        ),
    );
    starts(one(Append), Complete, Some("no streaming aggregations"));
    starts(counted(one(Append)), Complete, None);
    starts(
        counted(one(Update)),
        Update,
        Some("in update mode is not supported with aggregation on a streaming DataFrame/Dataset"),
    );
    starts(
        group_state(counted(rate()), Append, Never),
        Update,
        Some("in append mode is not supported after aggregation on a streaming DataFrame/Dataset"),
    );
    let several = Some("Multiple applyInPandasWithStates are not supported");
    starts(group_state(one(Append), Append, Never), Append, several);
    // One shared relation used twice is two operators.
    let shared = Arc::new(one(Append));
    let twice = LogicalPlan::new(PlanNode::Union {
        inputs: vec![Arc::clone(&shared), shared],
        by_name: false,
        allow_missing_columns: false,
    });
    starts(twice, Append, several);
    starts(
        group_state(rate(), Append, EventTime),
        Append,
        Some("Event-time timeout not supported without watermark"),
    );
}

/// The same checker, L73-84 and L467-478 of 4.2.0: an event-time timeout needs a watermark on a column of the input,
/// and in every mode no stateful operator may follow.
#[test]
fn an_event_time_timeout_reads_the_watermark_of_its_input() {
    use OutputMode::{Append, Update};
    let timed = || {
        let PlanNode::StreamScan(mut scan) = rate().node else {
            unreachable!("rate() is a stream scan")
        };
        scan.output[0].data_type = DataType::Timestamp;
        LogicalPlan::new(PlanNode::EventTimeWatermark {
            input: Arc::new(LogicalPlan::new(PlanNode::StreamScan(scan))),
            column: Arc::new(c("value")),
            delay_ms: 10_000,
        })
    };
    let one = |own| group_state(timed(), own, GroupStateTimeout::EventTime);
    starts(one(Append), Append, None);
    starts(one(Update), Update, None);
    let late = Some("possible 'correctness' issue");
    starts(transform(one(Append), Append), Append, late);
    starts(transform(one(Update), Update), Update, late);
    // Without the event-time timeout its rows are not late.
    let never = group_state(timed(), Append, GroupStateTimeout::None);
    starts(transform(never, Append), Append, None);
}

#[test]
fn transform_with_state_runs_in_every_mode_but_complete() {
    use OutputMode::{Append, Complete, Update};
    for own in [Append, Update] {
        starts(transform(rate(), own), Append, None);
        starts(transform(rate(), own), Update, None);
    }
    starts(
        transform(rate(), Append),
        Complete,
        Some("no streaming aggregations"),
    );
    // A stateful operator over an aggregate is Spark's correctness case.
    starts(
        transform(counted(rate()), Append),
        Update,
        Some("possible 'correctness' issue"),
    );
}

#[test]
fn the_avro_state_format_is_allowed_for_transform_with_state_only() {
    let avro = StreamingRules {
        avro_state: true,
        ..StreamingRules::default()
    };
    let append = OutputMode::Append;
    assert!(refusal(transform(rate(), append), append, avro).is_none());
    let e = refusal(
        group_state(rate(), append, GroupStateTimeout::None),
        append,
        avro,
    )
    .unwrap();
    assert!(
        e.error
            .message()
            .contains("operator=applyInPandasWithState"),
        "{}",
        e.error
    );
}

#[test]
fn an_initial_state_may_not_stream() {
    let with = |state: LogicalPlan| {
        let mut m = stateful(
            rate(),
            OutputMode::Append,
            StatefulKind::TransformWithState(TimeMode::None),
        );
        m.initial_state = Some(InitialState {
            input: Arc::new(state),
            keys: vec![Arc::new(c("value"))],
        });
        LogicalPlan::new(PlanNode::StatefulMap(Box::new(m)))
    };
    starts(with(batch()), OutputMode::Append, None);
    starts(
        with(rate()),
        OutputMode::Append,
        Some("StatefulMap in a streaming query"),
    );
}

#[test]
fn a_batch_action_refuses_a_stream_and_a_streaming_start_a_batch_plan() {
    let stream = run(rate()).unwrap();
    let e = check_batch(stream.plan.root()).unwrap_err();
    assert!(e.error.message().contains("writeStream.start()"));
    let table = run(batch()).unwrap();
    assert!(check_batch(table.plan.root()).is_ok());
    starts(
        batch(),
        OutputMode::Append,
        Some("Queries without streaming sources"),
    );
}

#[test]
fn output_modes_parse_in_any_case() {
    assert_eq!(OutputMode::parse("APPEND").unwrap(), OutputMode::Append);
    assert_eq!(OutputMode::Complete.name(), "complete");
    assert_eq!(OutputMode::Update.to_string(), "Update");
    let e = OutputMode::parse("foo").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::StreamingOutputModeInvalid);
}

/// `Distinct` and `SetOp` stay as written over a stream, so they are refused by name before the optimizer, which
/// takes neither.
#[test]
fn a_relation_kept_for_a_stream_is_refused_before_the_optimizer() {
    let distinct = LogicalPlan::new(PlanNode::Distinct {
        input: Arc::new(rate()),
    });
    let except = set_op(rate(), batch(), SetOperation::Except, false);
    for (plan, name) in [(distinct, "Distinct"), (except, "SetOp")] {
        let e = refuse_kept_for_stream(&plan.filter(c("value"))).unwrap_err();
        assert_eq!(e.error.error_class(), ErrorClass::KrishivUnsupportedFeature);
        let message = e.error.message().to_string();
        let want = format!("{name} in a streaming query");
        assert!(message.contains(&want), "{name}: {message}");
    }
    assert!(refuse_kept_for_stream(&rate()).is_ok());
}

/// What Spark would start but Krishiv has no streaming form for is refused by name, also when Spark's own checks are
/// off. `streaming::allowed` has no wildcard arm, so every relation is placed; this pins what a refusal says.
#[test]
fn a_relation_without_a_streaming_form_is_refused_by_name() {
    let unchecked = StreamingRules {
        unsupported_operations: false,
        ..StreamingRules::default()
    };
    let zip = LogicalPlan::new(PlanNode::Zip {
        left: Arc::new(rate()),
        right: Arc::new(other()),
    });
    for (plan, name) in [
        (zip, "Zip"),
        (rate().offset(int(1)), "Offset"),
        (
            set_op(rate(), other(), SetOperation::Intersect, false),
            "SetOp",
        ),
    ] {
        let e = check_streaming(&plan, OutputMode::Append, unchecked).unwrap_err();
        let message = e.error.message().to_string();
        let want = format!("{name} in a streaming query");
        assert!(message.contains(&want), "{name}: {message}");
        // Below an allowed relation too.
        let above = plan.filter(c("value"));
        assert!(check_streaming(&above, OutputMode::Append, unchecked).is_err());
    }
    // A batch plan holds any of them.
    let mixed = union(vec![batch().offset(int(1)), rate()]);
    assert!(check_streaming(&mixed, OutputMode::Append, unchecked).is_ok());
}
