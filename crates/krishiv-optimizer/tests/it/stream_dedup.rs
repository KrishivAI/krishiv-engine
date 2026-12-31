// SPDX-License-Identifier: Apache-2.0
//! What the optimizer may do around a deduplication over a stream, as recorded from the plans of a real Spark 4.2.0
//! run: a filter above one never moves below it, where it would change which row is the first of its key, and the
//! columns it reads are its keys, with the event time only under `dropDuplicatesWithinWatermark`.

use std::sync::Arc;

use krishiv_optimizer::optimize;
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer};
use krishiv_plan::{ColumnNamesOp, Expr, LogicalPlan, Plan, PlanNode};

use super::event_time_watermark::{marked, stream};
use super::support::ctx;

fn plain(subset: &[&str]) -> ColumnNamesOp {
    let subset = subset.iter().map(|&n| n.to_owned()).collect();
    ColumnNamesOp::Deduplicate { subset }
}

fn within(subset: &[&str]) -> ColumnNamesOp {
    let subset = Some(subset.iter().map(|&n| n.to_owned()).collect());
    ColumnNamesOp::DeduplicateWithinWatermark { subset }
}

/// The optimized plan of `above` over `op` over the marked stream.
fn optimized(op: ColumnNamesOp, above: impl Fn(LogicalPlan) -> LogicalPlan) -> Arc<LogicalPlan> {
    let input = marked(Arc::new(stream()));
    let plan = above(LogicalPlan::new(PlanNode::ColumnNames { input, op }));
    let plan = Plan::try_new(plan).unwrap();
    let resolved = block_on(DefaultAnalyzer.analyze(&plan, &ctx())).unwrap();
    Arc::clone(optimize(&resolved.plan).unwrap().root())
}

/// The names of the columns the deduplication of `plan` reads, and whether a filter is below it.
fn below_dedup(plan: &Arc<LogicalPlan>) -> (Vec<String>, bool) {
    let mut pending = vec![(Arc::clone(plan), false)];
    let (mut read, mut filtered) = (None, false);
    while let Some((p, below)) = pending.pop() {
        if let PlanNode::StreamDeduplicate { input, .. } = &p.node {
            let output = input.resolved_output().unwrap();
            read = Some(output.iter().map(|c| c.name.clone()).collect());
        }
        filtered |= below && matches!(p.node, PlanNode::Filter { .. });
        let below = below || matches!(p.node, PlanNode::StreamDeduplicate { .. });
        p.for_each_child(&mut |c| pending.push((Arc::clone(c), below)));
    }
    (
        read.unwrap_or_else(|| panic!("no deduplication:\n{plan}")),
        filtered,
    )
}

#[test]
fn a_filter_stays_above() {
    for op in [plain(&["k"]), within(&["k"])] {
        for column in ["k", "n"] {
            let plan = optimized(op.clone(), |p| {
                p.filter(Expr::function("isnotnull", vec![Expr::column([column])]))
            });
            assert!(!below_dedup(&plan).1, "{column}:\n{plan}");
        }
    }
}

#[test]
fn only_the_form_within_the_watermark_reads_an_event_time_nobody_asked_for() {
    let k_only = |p: LogicalPlan| p.project(vec![Expr::column(["k"])]);
    let (read, _) = below_dedup(&optimized(plain(&["k"]), k_only));
    assert_eq!(read, ["k"]);
    let (read, _) = below_dedup(&optimized(within(&["k"]), k_only));
    assert_eq!(read, ["k", "ts"]);
}
