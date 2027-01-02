// SPDX-License-Identifier: Apache-2.0
//! Stateful Python planned and run over the fake runtime of `python_relations` (design 0.4-T033): the
//! grouped map of a batch query, its initial state first, and the plan of a streaming query.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::physical::{PhysNode, PythonInitialState, PythonStatefulPlan};
use krishiv_exec::python_relation::StatefulCall;
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::{
    BoundColumn, GroupStateTimeout, InitialState, LogicalPlan, Plan, PlanNode, PythonEvalType,
    ReadSource, StatefulKind, StatefulMap, StreamScan, TimeMode,
};
use krishiv_types::{DataType, StructField, StructType};

use super::python_relations::{Runtime, bound, col, counted, input, lines, log_of, run_with, udf};
use super::{Env, env};

const PROCESSOR: StatefulKind = StatefulKind::TransformWithState(TimeMode::ProcessingTime);

/// `count` of `rows` grouped by its first column, starting from `initial` grouped by its own first.
fn stateful(
    rows: (Arc<LogicalPlan>, Vec<BoundColumn>),
    initial: Option<(Arc<LogicalPlan>, Vec<BoundColumn>)>,
    kind: StatefulKind,
) -> LogicalPlan {
    let eval_type = match (&kind, &initial) {
        (StatefulKind::GroupState { .. }, _) => PythonEvalType::GroupedMapPandasWithState,
        (_, None) => PythonEvalType::TransformWithStatePandas,
        (_, Some(_)) => PythonEvalType::TransformWithStatePandasInitState,
    };
    LogicalPlan::new(PlanNode::StatefulMap(Box::new(StatefulMap {
        keys: vec![col(&rows.1[0])],
        input: rows.0,
        initial_state: initial.map(|(input, cols)| InitialState {
            input,
            keys: vec![col(&cols[0])],
        }),
        udf: udf("count", eval_type),
        output: counted(),
        output_mode: OutputMode::Update,
        kind,
    })))
}

fn group_state() -> StatefulKind {
    StatefulKind::GroupState {
        state: DataType::Struct(StructType::new([StructField::new(
            "n",
            DataType::Long,
            true,
        )])),
        timeout: GroupStateTimeout::None,
    }
}

/// A stream of `(a INT, b BIGINT)`.
fn stream(first_id: u64) -> (Arc<LogicalPlan>, Vec<BoundColumn>) {
    let output = vec![
        bound(first_id, "a", DataType::Integer),
        bound(first_id + 1, "b", DataType::Long),
    ];
    let scan = StreamScan {
        source: ReadSource::files("parquet", Vec::new(), BTreeMap::new()),
        output: output.clone(),
    };
    let plan = LogicalPlan::new(PlanNode::StreamScan(scan));
    (Arc::new(plan), output)
}

/// The physical plan of `node`, a stateful one at its root, and its `EXPLAIN`.
fn planned(env: &Env, node: LogicalPlan) -> Result<(PythonStatefulPlan, String), KrishivError> {
    let plan = krishiv_optimizer::optimize(&Plan::try_new(node)?)?;
    let physical = krishiv_exec::planner::PhysicalPlanner::plan(
        &krishiv_exec::planner::DefaultPlanner,
        &plan,
        &env.cx(),
    )?;
    let text = physical.to_string();
    match physical.root() {
        PhysNode::PythonStateful(s) => Ok((s.as_ref().clone(), text)),
        other => panic!("not a stateful node: {other:?}"),
    }
}

#[test]
fn a_batch_query_calls_the_processor_once_per_key() {
    let env = env();
    let rows = input(&env, "SELECT a, b FROM t");
    let rt = Arc::new(Runtime::default());
    let out = run_with(&env, stateful(rows, None, PROCESSOR), Some(Arc::clone(&rt))).unwrap();
    let groups = log_of(&rt).iter().filter(|e| *e == "G").count();
    // A quarter of the keys is NULL, which is one group.
    assert_eq!(lines(&out).len(), groups);
    let mut keys = rt.keys.lock().unwrap().clone();
    let frames = keys.len();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), frames, "a key came twice: {keys:?}");
    let specs = rt.specs.lock().unwrap();
    assert_eq!(specs[0].input_names, [["a", "a", "b"]]);
    assert_eq!((specs[0].key_count, specs[0].arity), (1, 2));
    assert_eq!(
        specs[0].stateful,
        Some(StatefulCall {
            kind: PROCESSOR,
            event_time_ttl: false,
            output_mode: OutputMode::Update,
        })
    );
}

#[test]
fn a_batch_querys_initial_state_comes_before_the_rows_of_its_key() {
    let env = env();
    let rows = input(&env, "SELECT a, b FROM t WHERE a < 3");
    // Key 1 is on both sides, 0 and 2 have rows only, 100 has a state only.
    let initial = input(
        &env,
        "SELECT CASE WHEN b = 10 THEN 1 ELSE 100 END AS k, s FROM t WHERE b IN (10, 20)",
    );
    let rt = Arc::new(Runtime::default());
    let node = stateful(rows, Some(initial), PROCESSOR);
    let out = run_with(&env, node, Some(Arc::clone(&rt))).unwrap();
    assert_eq!(lines(&out), ["1", "1", "1", "2"]);
    for own in rt.per_task.lock().unwrap().iter() {
        let own = own.lock().unwrap();
        for group in own
            .split(|e| e == "G")
            .filter(|g| *g != ["E"] && !g.is_empty())
        {
            assert!(group[0].starts_with("B0"), "{own:?}");
            assert!(group.last().unwrap().starts_with("B1"), "{own:?}");
        }
    }
    let mut keys = rt.keys.lock().unwrap().clone();
    keys.retain(|k| !k.ends_with(":0"));
    keys.sort();
    assert_eq!(keys, ["0:100:1", "0:1:1", "1:0:1", "1:1:1", "1:2:1"]);
    let specs = rt.specs.lock().unwrap();
    assert_eq!(
        specs[0].input_names,
        [vec!["k", "k", "s"], vec!["a", "a", "b"]]
    );
}

#[test]
fn a_batch_query_matches_collated_keys_by_their_collation() {
    let env = env();
    let rows = input(
        &env,
        "SELECT 'K' COLLATE UTF8_LCASE AS k, b FROM t WHERE b < 30",
    );
    let initial = input(
        &env,
        "SELECT 'k' COLLATE UTF8_LCASE AS c, s FROM t WHERE b = 80",
    );
    let rt = Arc::new(Runtime::default());
    let node = stateful(rows, Some(initial), PROCESSOR);
    let out = run_with(&env, node, Some(Arc::clone(&rt))).unwrap();
    assert_eq!(lines(&out), ["4"]);
}

#[test]
fn group_state_in_a_batch_query_is_refused_as_spark_does() {
    let env = env();
    let rows = input(&env, "SELECT a, b FROM t");
    let node = stateful(rows, None, group_state());
    let err = run_with(&env, node, Some(Arc::new(Runtime::default()))).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::LegacyErrorTemp3176);
    assert!(
        err.to_string()
            .contains("applyInPandasWithState is unsupported in batch query"),
        "{err}"
    );
}

#[test]
fn an_initial_state_with_keys_of_another_type_is_refused() {
    let env = env();
    for rows in [input(&env, "SELECT a, b FROM t"), stream(700)] {
        let initial = input(&env, "SELECT s, a FROM t");
        let err = planned(&env, stateful(rows, Some(initial), PROCESSOR)).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
        assert!(err.to_string().contains("keys of other types"), "{err}");
    }
}

#[test]
fn a_streaming_query_reads_its_input_without_an_exchange_or_a_sort() {
    let env = env();
    for kind in [PROCESSOR, group_state()] {
        let (plan, text) = planned(&env, stateful(stream(700), None, kind.clone())).unwrap();
        assert!(
            matches!(*plan.input, PhysNode::StreamSource(_)),
            "{:?}",
            plan.input
        );
        assert_eq!(plan.keys, [0]);
        assert_eq!(plan.initial_state, None);
        assert_eq!(plan.kind, kind);
        assert_eq!(plan.udf.sides.len(), 1);
        assert!(text.contains("PythonStateful"), "{text}");
        assert!(text.contains(kind.name()), "{text}");
    }
}

#[test]
fn a_streaming_querys_initial_state_is_a_plan_of_its_own() {
    let env = env();
    let initial = input(&env, "SELECT a AS k, s FROM t");
    let node = stateful(stream(700), Some(initial), PROCESSOR);
    let (plan, text) = planned(&env, node).unwrap();
    assert!(matches!(*plan.input, PhysNode::StreamSource(_)));
    let Some(PythonInitialState::Apart {
        input,
        keys,
        schema,
    }) = &plan.initial_state
    else {
        panic!("{:?}", plan.initial_state);
    };
    assert_eq!(keys, &[0]);
    assert_eq!(schema.field(0).name(), "k");
    assert!(!matches!(**input, PhysNode::StreamSource(_)), "{input:?}");
    // The initial state's frames come first, as in a batch query.
    assert_eq!(plan.udf.sides.len(), 2);
    let node = PhysNode::PythonStateful(Box::new(plan.clone()));
    assert_eq!(node.children().len(), 2);
    assert!(
        !text.contains("Exchange") && !text.contains("Sort"),
        "{text}"
    );
}

#[test]
fn a_streaming_plan_does_not_run_as_a_batch() {
    let env = env();
    let initial = input(&env, "SELECT a AS k, s FROM t");
    let node = stateful(stream(700), Some(initial), PROCESSOR);
    let err = run_with(&env, node, Some(Arc::new(Runtime::default()))).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
}

#[test]
fn the_event_time_is_the_column_with_the_watermark() {
    let env = env();
    let kind = StatefulKind::TransformWithState(TimeMode::EventTime);
    let output = vec![
        bound(700, "a", DataType::Integer),
        bound(701, "b", DataType::Long),
        bound(702, "at", DataType::Timestamp),
    ];
    let scan = Arc::new(LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::files("parquet", Vec::new(), BTreeMap::new()),
        output: output.clone(),
    })));
    let marked = Arc::new(LogicalPlan::new(PlanNode::EventTimeWatermark {
        input: Arc::clone(&scan),
        column: col(&output[2]),
        delay_ms: 5_000,
    }));
    let of = |input| {
        let node = stateful((input, output.clone()), None, kind.clone());
        planned(&env, node).unwrap().0
    };
    let plan = of(marked);
    assert!(
        matches!(*plan.input, PhysNode::StreamWatermark(_)),
        "{:?}",
        plan.input
    );
    assert_eq!(plan.event_time, Some(2));
    assert_eq!(of(scan).event_time, None);
}
