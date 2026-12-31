// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY session_window(..)` over a stream: one operator that reads each row with its own window and merges them.
//! The window functions that make the sessions of a batch query see one batch of a stream only, so none may be left.

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{OperatorId, PhysNode, StreamSessionPlan};
use krishiv_plan::Plan;

use super::env;
use super::stream_aggregate::planned_stream;
use super::stream_watermark::marked;

const FROM: &str = "FROM (SELECT a, b, timestamp_seconds(b) AS ts FROM t) AS w";

/// The plan of a query over a stream with a watermark on `ts`.
fn planned(sql: &str) -> Result<PhysNode, KrishivError> {
    let env = env();
    planned_stream(&env, &marked(&env, sql, 1_000))
}

/// The filters above the one session aggregate of `root`, the aggregate, and the filters below it.
fn session(root: &PhysNode) -> (Vec<&PhysNode>, &StreamSessionPlan, Vec<&PhysNode>) {
    let (mut above, mut below, mut found) = (Vec::new(), Vec::new(), None);
    let mut node = root;
    loop {
        match node {
            PhysNode::StreamSessionAggregate(a) => {
                assert!(found.replace(a).is_none(), "two session aggregates");
            }
            PhysNode::Filter { .. } if found.is_none() => above.push(node),
            PhysNode::Filter { .. } => below.push(node),
            PhysNode::Window { .. } => panic!("a window function over one batch: {root:?}"),
            _ => {}
        }
        match node.children()[..] {
            [input] => node = input,
            [] => break,
            _ => panic!("one input: {node:?}"),
        }
    }
    (above, found.expect("a session aggregate"), below)
}

fn refusal(sql: &str) -> String {
    planned(sql).unwrap_err().to_string()
}

#[test]
fn a_session_window_of_a_stream_is_one_operator_over_each_rows_own_window() {
    for keys in [
        "a, session_window(ts, '5 seconds')",
        "session_window(ts, '5 seconds'), a",
        "session_window(ts, CASE WHEN a = 1 THEN '5 seconds' ELSE '1 minute' END), a",
    ] {
        let root = planned(&format!(
            "SELECT {keys}, count(*), sum(b) {FROM} GROUP BY {keys}"
        ));
        let root = root.unwrap_or_else(|e| panic!("{keys}: {e}"));
        let (above, plan, below) = session(&root);
        assert_eq!(plan.fault(), None, "{keys}");
        assert_eq!(plan.operator_id, OperatorId(1), "{keys}");
        assert_eq!(plan.aggregate.group_by.len(), 2, "{keys}");
        assert_eq!(plan.aggregate.aggregates.len(), 2, "{keys}");
        assert!(plan.watermark, "{keys}");
        // The one filter drops the rows without a time or with an empty window.
        assert_eq!((above.len(), below.len()), (0, 1), "{keys}: {root:?}");
    }
}

#[test]
fn a_session_window_without_a_watermark_is_planned_as_never_closing() {
    let env = env();
    let sql = "SELECT a, session_window(timestamp_seconds(b), '5 seconds') AS s, count(*) FROM t \
               GROUP BY a, session_window(timestamp_seconds(b), '5 seconds')";
    let root = planned_stream(&env, &env.analyze(sql)).unwrap();
    assert!(!session(&root).1.watermark);
}

/// The optimizer pushes a filter on a grouping key below the aggregate. Below the operator the window is the row's
/// own, so a filter on the session must stay above, and one on another key may go down.
#[test]
fn a_filter_on_the_session_stays_above_the_operator() {
    let window = "session_window(ts, '5 seconds')";
    for (having, up, down) in [
        (format!("{window}.start > timestamp_seconds(10)"), 1, 1),
        (format!("{window}.end > timestamp_seconds(10)"), 1, 1),
        ("a > 1".to_owned(), 0, 2),
        (
            format!("a > 1 AND {window}.start > timestamp_seconds(10)"),
            1,
            2,
        ),
        (format!("{window}.start > timestamp_seconds(a)"), 1, 1),
    ] {
        let sql = format!(
            "SELECT a, {window} AS s, count(*) AS n {FROM} GROUP BY a, {window} HAVING {having}"
        );
        let root = planned(&sql).unwrap_or_else(|e| panic!("{having}: {e}"));
        let (above, _, below) = session(&root);
        assert_eq!(above.len(), up, "{having}: {root:?}");
        assert!(below.len() <= down, "{having}: {root:?}");
    }
}

/// Spark merges sessions per key and has no plan for a stream without one.
#[test]
fn a_session_window_alone_is_refused() {
    let e = refusal(&format!(
        "SELECT session_window(ts, '5 seconds'), count(*) {FROM} GROUP BY session_window(ts, '5 seconds')"
    ));
    assert!(e.contains("Global aggregation with session window"), "{e}");
}

/// The session of a row is known only after the merge, which the arguments do not see.
#[test]
fn an_aggregate_function_over_the_session_is_refused() {
    let window = "session_window(ts, '5 seconds')";
    let e = refusal(&format!(
        "SELECT a, {window}, max({window}.end) {FROM} GROUP BY a, {window}"
    ));
    assert!(e.contains("session window"), "{e}");
}

/// Sessions that a query numbers itself follow the query's own rule: they are not the operator's.
#[test]
fn window_functions_below_a_streaming_aggregate_are_refused() {
    let env = env();
    let sql = "SELECT a, r, count(*) FROM (SELECT a, max(b) OVER (PARTITION BY a ORDER BY b) AS r FROM t) \
               GROUP BY a, r";
    let query: Plan = env.analyze(sql);
    let e = planned_stream(&env, &query).unwrap_err().to_string();
    assert!(e.contains("window function"), "{e}");
}
