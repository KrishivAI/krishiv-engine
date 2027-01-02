// SPDX-License-Identifier: Apache-2.0
//! An aggregate over a stream is planned as one stateful operator, with no
//! partial phase and no exchange: the task that owns a key group holds its
//! state.

use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{OperatorId, PhysNode, StreamAggregatePlan};
use krishiv_exec::planner::{DefaultPlanner, PhysicalPlanner as _};
use krishiv_plan::{LogicalPlan, Plan, PlanNode, StreamScan};

use super::{Env, env};

/// The plan of `sql` with its table read as a stream.
fn planned(sql: &str) -> Result<PhysNode, KrishivError> {
    let env = env();
    planned_stream(&env, &env.analyze(sql))
}

/// The physical plan of the analyzed `query` with its tables read as streams.
pub(crate) fn planned_stream(env: &Env, query: &Plan) -> Result<PhysNode, KrishivError> {
    let query = Plan::try_new(as_stream(query)).unwrap();
    let optimized = krishiv_optimizer::optimize_stream(&query).unwrap();
    let plan = DefaultPlanner.plan(&optimized, &env.cx())?;
    Ok(plan.root().clone())
}

/// The analyzed `query` with its tables read as streams.
pub(crate) fn as_stream(query: &Plan) -> Arc<LogicalPlan> {
    Arc::clone(query.root())
        .transform_up(&mut |p: Arc<LogicalPlan>| {
            let PlanNode::Scan(scan) = &p.node else {
                return Ok::<_, Infallible>(p);
            };
            Ok(Arc::new(LogicalPlan::new(PlanNode::StreamScan(
                StreamScan {
                    source: scan.source.clone(),
                    output: scan.output.clone(),
                },
            ))))
        })
        .unwrap()
}

/// The streaming aggregates under `node`, the top one first.
pub(crate) fn aggregates(node: &PhysNode) -> Vec<StreamAggregatePlan> {
    let mut found = Vec::new();
    let mut pending = vec![node];
    while let Some(node) = pending.pop() {
        match node {
            PhysNode::StreamIncAggregate(a) => found.push(a.clone()),
            PhysNode::Aggregate { .. } | PhysNode::Exchange(_) => {
                panic!("a batch operator in a streaming plan: {node:?}")
            }
            _ => {}
        }
        pending.extend(node.children());
    }
    found
}

#[test]
fn an_aggregate_over_a_stream_is_one_stateful_operator() {
    for sql in [
        "SELECT a, sum(b) FROM t GROUP BY a",
        "SELECT a + 1, count(*), avg(b) + 1 FROM t WHERE b > 10 GROUP BY a + 1",
        "SELECT count(*) FROM t",
    ] {
        let found = aggregates(&planned(sql).unwrap());
        assert_eq!(found.len(), 1, "{sql}");
        assert_eq!(found[0].operator_id, OperatorId(1), "{sql}");
        assert_eq!(found[0].aggregate.output, AggregateOutput::Final, "{sql}");
        assert_eq!(found[0].aggregate.sorted_key, None, "{sql}");
    }
}

#[test]
fn stacked_aggregates_are_numbered_from_the_source() {
    let sql = "SELECT n, count(*) FROM (SELECT a, count(*) AS n FROM t GROUP BY a) GROUP BY n";
    let ids: Vec<_> = aggregates(&planned(sql).unwrap())
        .iter()
        .map(|a| a.operator_id)
        .collect();
    assert_eq!(ids, [OperatorId(2), OperatorId(1)]);
}

#[test]
fn a_distinct_aggregate_over_a_stream_is_refused() {
    let e = planned("SELECT a, count(DISTINCT b) FROM t GROUP BY a").unwrap_err();
    assert!(e.to_string().contains("DISTINCT"), "{e}");
}
