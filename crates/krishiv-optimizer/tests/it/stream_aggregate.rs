// SPDX-License-Identifier: Apache-2.0
//! The columns an aggregate over a stream reads: with a watermark below it the event time too, on which a state TTL
//! (`krishiv.stream.stateTtl`) may be measured.

use std::sync::Arc;

use krishiv_optimizer::optimize;
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{Expr, LogicalPlan, Plan, PlanNode};

use super::event_time_watermark::{marked, stream};
use super::support::ctx;

/// The names of the columns the aggregate of `SELECT max(n) GROUP BY keys` over `input` reads.
fn read(input: &Arc<LogicalPlan>, keys: &[&str]) -> Vec<String> {
    let keys = keys.iter().map(|&key| Expr::column([key])).collect();
    let max = Expr::function("max", vec![Expr::column(["n"])]);
    let plan = Plan::try_new(LogicalPlan::clone(input).aggregate(keys, vec![max])).unwrap();
    let resolved = block_on(DefaultAnalyzer.analyze(&plan, &ctx())).unwrap();
    let optimized = optimize(&resolved.plan).unwrap();
    let mut pending = vec![Arc::clone(optimized.root())];
    while let Some(p) = pending.pop() {
        if let PlanNode::Aggregate { input, .. } = &p.node {
            let output = input.resolved_output().unwrap();
            return output.iter().map(|c| c.name.clone()).collect();
        }
        p.for_each_child(&mut |c| pending.push(Arc::clone(c)));
    }
    panic!("no aggregate:\n{}", optimized.root());
}

#[test]
fn a_grouped_aggregate_over_a_watermark_reads_the_event_time() {
    let marked = marked(Arc::new(stream()));
    assert_eq!(read(&marked, &["k"]), ["k", "ts", "n"]);
    assert_eq!(read(&marked, &["ts"]), ["ts", "n"]);
    // Its one group does not expire.
    assert_eq!(read(&marked, &[]), ["n"]);
}

#[test]
fn without_a_watermark_it_reads_its_keys_and_arguments() {
    // A projection above the scan, which itself keeps its columns.
    assert_eq!(read(&Arc::new(stream()), &["k"]), ["k", "n"]);
}
