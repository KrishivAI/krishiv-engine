// SPDX-License-Identifier: Apache-2.0
//! `dropDuplicates` and `dropDuplicatesWithinWatermark` over a stream are one stateful operator: its key columns, its
//! event time and how long it remembers a key.

use std::sync::Arc;

use krishiv_exec::physical::{
    OperatorId, PhysNode, StreamDedupKey, StreamDedupKind, StreamDedupPlan, StreamDedupTime,
};
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{ColumnNamesOp, LogicalPlan, Plan, PlanNode};
use krishiv_types::DataType;

use super::env;
use super::stream_aggregate::planned_stream;
use super::stream_watermark::marked;

/// `a` and the event time `ts`, 10 seconds late at most.
const TIMED: &str = "SELECT * FROM (SELECT a, timestamp_seconds(b) AS ts FROM t) AS w";

fn plain(subset: &[&str]) -> ColumnNamesOp {
    let subset = subset.iter().map(|&n| n.to_owned()).collect();
    ColumnNamesOp::Deduplicate { subset }
}

fn within(subset: &[&str]) -> ColumnNamesOp {
    let subset = Some(subset.iter().map(|&n| n.to_owned()).collect());
    ColumnNamesOp::DeduplicateWithinWatermark { subset }
}

/// The physical plan of `ops`, one after the other, over the stream query `sql`.
fn planned(sql: &str, ops: Vec<ColumnNamesOp>) -> Result<PhysNode, String> {
    let env = env();
    let mut root = Arc::clone(marked(&env, sql, 10_000).root());
    for op in ops {
        root = Arc::new(LogicalPlan::new(PlanNode::ColumnNames { input: root, op }));
    }
    let plan = Plan::try_new(root).map_err(|e| e.to_string())?;
    let analyzed =
        block_on(DefaultAnalyzer.analyze(&plan, &env.ctx)).map_err(|e| e.error.to_string())?;
    planned_stream(&env, &analyzed.plan).map_err(|e| e.to_string())
}

/// The deduplications of a plan, the top one first.
fn dedups(root: &PhysNode) -> Vec<&StreamDedupPlan> {
    let (mut found, mut pending) = (Vec::new(), vec![root]);
    while let Some(node) = pending.pop() {
        if let PhysNode::StreamDedup(d) = node {
            assert_eq!(d.fault(), None);
            found.push(d);
        }
        pending.extend(node.children().into_iter().rev());
    }
    found
}

fn key(column: usize, field: Option<usize>, data_type: DataType) -> StreamDedupKey {
    StreamDedupKey {
        column,
        field,
        data_type,
    }
}

#[test]
fn keys_without_the_event_time_are_kept_and_the_event_time_is_known() {
    let plan = planned(TIMED, vec![plain(&["ts"])]).unwrap();
    let [d] = &dedups(&plan)[..] else {
        panic!("one deduplication: {plan:?}")
    };
    assert_eq!(d.operator_id, OperatorId(1));
    assert_eq!(d.keys, [key(1, None, DataType::Timestamp)]);
    let time = StreamDedupTime {
        column: 1,
        window: false,
    };
    assert_eq!((d.time, d.kind), (Some(time), StreamDedupKind::Keys));
}

#[test]
fn within_the_watermark_the_delay_is_in_microseconds() {
    let plan = planned(TIMED, vec![within(&["a"])]).unwrap();
    let found = dedups(&plan);
    assert_eq!(found.len(), 1);
    assert_eq!(
        found[0].kind,
        StreamDedupKind::WithinWatermark {
            delay_us: 10_000_000
        }
    );
    assert_eq!(found[0].time.as_ref().map(|t| t.column), Some(1));
    assert_eq!(found[0].keys.len(), 1);
    assert_eq!(found[0].keys[0].column, 0);
}

/// The window that is the event time is keyed by its two ends; any other struct is one key.
#[test]
fn a_window_is_two_keys_and_another_struct_is_one() {
    let sql = "SELECT window(ts, '10 seconds') AS w, named_struct('x', a, 'y', a) AS s \
               FROM (SELECT a, timestamp_seconds(b) AS ts FROM t) AS w";
    let plan = planned(sql, vec![plain(&["w", "s"])]).unwrap();
    let found = dedups(&plan);
    assert_eq!(found.len(), 1);
    let parts: Vec<_> = found[0].keys.iter().map(|k| (k.column, k.field)).collect();
    assert_eq!(parts, [(0, Some(0)), (0, Some(1)), (1, None)]);
    let time = StreamDedupTime {
        column: 0,
        window: true,
    };
    assert_eq!(found[0].time, Some(time));
}

#[test]
fn stateful_operators_are_numbered_from_the_source() {
    let plan = planned(TIMED, vec![plain(&["a", "ts"]), plain(&["ts"])]).unwrap();
    let ids: Vec<_> = dedups(&plan).iter().map(|d| d.operator_id).collect();
    assert_eq!(ids, [OperatorId(2), OperatorId(1)]);
}

/// Starts in Spark 4.2.0 and fails in its first batch with `STREAM_FAILED`: the plan is made, and has a fault.
#[test]
fn a_deduplication_by_no_columns_is_planned_without_a_key() {
    let plan = planned(TIMED, vec![plain(&[])]).unwrap();
    let PhysNode::StreamDedup(dedup) = &plan else {
        panic!("{plan:?}");
    };
    assert!(dedup.keys.is_empty());
    assert_eq!(dedup.fault(), Some("a stream deduplication without a key"));
}

/// Starts in Spark 4.2.0 and fails in its first batch with `STREAM_FAILED`; here it does not start.
#[test]
fn a_deduplication_over_two_event_times_is_refused() {
    let env = env();
    let two = marked(
        &env,
        "SELECT x.ts AS ts, x.ts AS other FROM (SELECT timestamp_seconds(b) AS ts FROM t) AS x",
        1_000,
    );
    let op = plain(&["ts"]);
    let input = Arc::clone(two.root());
    let root = LogicalPlan::new(PlanNode::ColumnNames { input, op });
    let analyzed =
        block_on(DefaultAnalyzer.analyze(&Plan::try_new(Arc::new(root)).unwrap(), &env.ctx))
            .unwrap();
    let e = planned_stream(&env, &analyzed.plan)
        .unwrap_err()
        .to_string();
    assert!(e.contains("more than one event time column"), "{e}");
    // The operator is refused over the two columns, not the columns alone.
    assert!(planned_stream(&env, &two).is_ok());
}
