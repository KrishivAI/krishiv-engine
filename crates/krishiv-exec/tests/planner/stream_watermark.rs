// SPDX-License-Identifier: Apache-2.0
//! `withWatermark` over a stream is a node of the physical plan that names the event-time column by its position.

use std::convert::Infallible;
use std::sync::Arc;

use krishiv_exec::physical::{OperatorId, PhysNode, StreamDedupTime, StreamWatermarkPlan};
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{AttrId, Expr, LogicalPlan, Plan, PlanNode, ReadSource, SourceId, StreamScan};
use krishiv_types::stream::WatermarkId;

use super::stream_aggregate::{aggregates, planned_stream};
use super::{Env, env};

fn lowered(sql: &str) -> Plan {
    krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0)).unwrap()
}

/// The table `t` read as a stream. Every read of it takes the attributes after those of the last one.
fn stream(env: &Env, next: &mut u64) -> Arc<LogicalPlan> {
    let table = block_on(DefaultAnalyzer.analyze(&lowered("SELECT * FROM t"), &env.ctx)).unwrap();
    let mut pending = vec![Arc::clone(table.plan.root())];
    while let Some(p) = pending.pop() {
        if let PlanNode::Scan(scan) = &p.node {
            let mut output = scan.output.clone();
            for column in &mut output {
                column.id = AttrId(*next);
                *next += 1;
            }
            return Arc::new(LogicalPlan::new(PlanNode::StreamScan(StreamScan {
                source: scan.source.clone(),
                output,
            })));
        }
        p.for_each_child(&mut |c| pending.push(Arc::clone(c)));
    }
    panic!("no scan of t:\n{}", table.plan)
}

/// `sql` over the stream `t`, analyzed with a watermark of `delay_ms` on the column `ts` of each subquery
/// with an alias. The table is a stream before the analysis: over a batch input the analyzer drops the watermark.
pub(super) fn marked(env: &Env, sql: &str, delay_ms: i64) -> Plan {
    let mut next = 9_000;
    let root = Arc::clone(lowered(sql).root())
        .transform_up(&mut |p: Arc<LogicalPlan>| {
            if let PlanNode::Read(ReadSource::Table { .. }) = &p.node {
                return Ok(stream(env, &mut next));
            }
            // A subquery without an alias has a generated one.
            let marks = matches!(&p.node, PlanNode::SubqueryAlias { alias, .. } if !alias.starts_with("__"));
            if !marks {
                return Ok::<_, Infallible>(p);
            }
            p.map_children(&mut |input| {
                Ok(Arc::new(LogicalPlan::new(PlanNode::EventTimeWatermark {
                    input,
                    column: Arc::new(Expr::column(["ts"])),
                    delay_ms,
                })))
            })
        })
        .unwrap();
    let plan = Plan::try_new(root).unwrap();
    block_on(DefaultAnalyzer.analyze(&plan, &env.ctx))
        .unwrap()
        .plan
}

/// The watermarks and the stateful operators under the plan of `sql`, the top one first.
fn found(sql: &str, delay_ms: i64) -> (Vec<StreamWatermarkPlan>, Vec<OperatorId>) {
    let env = env();
    let root = planned_stream(&env, &marked(&env, sql, delay_ms)).unwrap();
    let (mut watermarks, mut stateful) = (Vec::new(), Vec::new());
    let mut pending = vec![&root];
    while let Some(node) = pending.pop() {
        match node {
            PhysNode::StreamWatermark(w) => watermarks.push(w.clone()),
            PhysNode::StreamIncAggregate(a) => stateful.push(a.operator_id),
            _ => {}
        }
        pending.extend(node.children().into_iter().rev());
    }
    (watermarks, stateful)
}

#[test]
fn a_watermark_names_its_column_and_its_delay_in_microseconds() {
    let sql = "SELECT * FROM (SELECT a, timestamp_seconds(b) AS ts FROM t) AS w";
    let (watermarks, stateful) = found(sql, 10_000);
    let [w] = &watermarks[..] else {
        panic!("one watermark: {watermarks:?}")
    };
    assert_eq!(
        (w.id, w.column, w.delay_us),
        (WatermarkId(0), 1, 10_000_000)
    );
    assert_eq!(w.fault(), None);
    assert_eq!(stateful, []);
}

#[test]
fn an_aggregate_above_a_watermark_is_still_one_stateful_operator() {
    let sql =
        "SELECT ts, count(*) FROM (SELECT timestamp_seconds(b) AS ts FROM t) AS w GROUP BY ts";
    let (watermarks, stateful) = found(sql, 0);
    assert_eq!(watermarks.len(), 1);
    assert_eq!(watermarks[0].delay_us, 0);
    assert_eq!(stateful, [OperatorId(1)]);
}

#[test]
fn the_watermarks_of_a_query_are_numbered_from_zero() {
    let one = "SELECT timestamp_seconds(b) AS ts FROM t";
    let sql = format!("SELECT * FROM ({one}) AS x UNION ALL SELECT * FROM ({one}) AS y");
    let (watermarks, _) = found(&sql, 1_000);
    let ids: Vec<_> = watermarks.iter().map(|w| w.id).collect();
    assert_eq!(ids, [WatermarkId(0), WatermarkId(1)]);
}

#[test]
fn a_delay_that_does_not_fit_in_microseconds_is_an_error() {
    let env = env();
    let sql = "SELECT * FROM (SELECT timestamp_seconds(b) AS ts FROM t) AS w";
    let e = planned_stream(&env, &marked(&env, sql, i64::MAX)).unwrap_err();
    assert!(e.to_string().contains("microseconds"), "{e}");
}

/// The event times of the aggregates in the plan of `sql`, with the grouping keys they are among.
fn times(sql: &str) -> Vec<(Option<StreamDedupTime>, Vec<usize>)> {
    let env = env();
    let root = planned_stream(&env, &marked(&env, sql, 1_000)).unwrap();
    (aggregates(&root).into_iter())
        .map(|a| (a.time, a.aggregate.group_by))
        .collect()
}

#[test]
fn an_aggregate_names_the_grouping_key_with_the_watermark() {
    let from = "FROM (SELECT a, timestamp_seconds(b) AS ts FROM t) AS w";
    for (key, window) in [
        ("ts", false),
        ("window(ts, '10 seconds')", true),
        ("window(ts, '10 seconds', '5 seconds')", true),
    ] {
        let sql = format!("SELECT a, {key}, count(*) {from} GROUP BY a, {key}");
        let found = times(&sql);
        let [(Some(time), keys)] = &found[..] else {
            panic!("one aggregate by an event time: {found:?}")
        };
        assert_eq!(time.window, window, "{sql}");
        assert_eq!(keys[1], time.column, "{sql}");
    }

    let by_a = times(&format!("SELECT a, count(*) {from} GROUP BY a"));
    assert_eq!(by_a[0].0, None, "the watermark is on no key");
}

/// The window of an aggregate's rows still has the watermark, itself and as `window_time`, so both aggregates are by
/// event time.
#[test]
fn an_aggregate_over_the_windows_of_another_one_names_its_event_time() {
    for time in ["window_time(win)", "win"] {
        let sql = format!(
            "SELECT window({time}, '20 seconds'), sum(c) FROM (\
             SELECT window(ts, '10 seconds') AS win, count(*) AS c \
             FROM (SELECT timestamp_seconds(b) AS ts FROM t) AS w GROUP BY window(ts, '10 seconds')) \
             GROUP BY window({time}, '20 seconds')"
        );
        let found = times(&sql);
        assert_eq!(found.len(), 2, "{sql}: {found:?}");
        for (time, keys) in found {
            let time = time.expect("both have an event time");
            assert!(time.window, "{sql}");
            assert_eq!(keys, [time.column], "{sql}");
        }
    }
}

#[test]
fn an_aggregate_by_two_event_times_is_refused() {
    let env = env();
    let sql = "SELECT ts, window(ts, '10 seconds'), count(*) \
               FROM (SELECT timestamp_seconds(b) AS ts FROM t) AS w GROUP BY ts, window(ts, '10 seconds')";
    let e = planned_stream(&env, &marked(&env, sql, 0)).unwrap_err();
    assert!(e.to_string().contains("more than one event time"), "{e}");
}

/// Session windows need an operator of their own, which merges them.
#[test]
fn a_session_window_over_a_stream_is_refused() {
    let env = env();
    let sql = "SELECT a, session_window(ts, '5 seconds'), count(*) \
               FROM (SELECT a, timestamp_seconds(b) AS ts FROM t) AS w \
               GROUP BY a, session_window(ts, '5 seconds')";
    let e = planned_stream(&env, &marked(&env, sql, 0)).unwrap_err();
    assert!(e.to_string().contains("a session window"), "{e}");
}
