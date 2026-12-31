// SPDX-License-Identifier: Apache-2.0
//! What a catalog restricts of a table (`TableMeta::restriction`) on every read, on every Spark profile, and through
//! the prefix cache. `analyzer/restriction/tests.rs` has the shape of the filter and masks, and their refusals.

use super::*;
use crate::analyzer::{ColumnMask, PredicateOp, ReadRestriction, RowPredicate};

/// The rows with `a > n`, and `b` as NULL.
fn above(n: i32) -> ReadRestriction {
    ReadRestriction {
        row_filter: Some(RowPredicate::Compare {
            op: PredicateOp::Gt,
            column: "a".to_owned(),
            value: Literal::Integer(n),
        }),
        masks: [("b".to_owned(), ColumnMask::Null)].into(),
    }
}

/// `ctx` with the table `t` under `r`.
fn restrict(mut ctx: AnalysisContext, r: ReadRestriction) -> AnalysisContext {
    ctx.catalogs = Arc::new(crate::analyzer::testing::OneCatalog(
        Arc::new(catalog().with_restriction(&["default"], "t", r)),
        vec!["default".to_owned()],
    ));
    ctx
}

/// The operators of the resolved plan, outermost first: the barrier hides what is below it from
/// the plan's text, so they are read from the nodes.
fn operators(a: &AnalyzedPlan) -> Vec<&'static str> {
    let mut out = Vec::new();
    let _ = visit_distinct(Node::Plan(a.plan.root()), |n| {
        if let Node::Plan(p) = n {
            out.push(match &p.node {
                PlanNode::SecurityBarrier { .. } => "barrier",
                PlanNode::Filter { .. } => "filter",
                PlanNode::Project { .. } => "project",
                PlanNode::Scan(_) => "scan",
                _ => "other",
            });
        }
        ControlFlow::Continue(())
    });
    out
}

#[test]
fn a_catalogs_restriction_guards_every_read() {
    let ctx = restrict(ctx(), above(1));
    let t = || LogicalPlan::table(["t"]);
    let a = run(t(), &ctx).unwrap();
    assert_eq!(operators(&a), ["barrier", "project", "filter", "scan"]);

    let joined = run(t().join(t(), JoinKind::Cross, JoinCondition::None), &ctx).unwrap();
    let ops = operators(&joined);
    let count = |what| ops.iter().filter(|o| **o == what).count();
    assert!(
        count("barrier") >= 1 && count("barrier") == count("scan"),
        "{ops:?}"
    );
}

#[test]
fn a_restriction_applies_on_every_profile() {
    for profile in [
        SparkProfile::V3_5,
        SparkProfile::V4_0,
        SparkProfile::V4_1,
        SparkProfile::V4_2,
        SparkProfile::V4_3,
    ] {
        let mut ctx = restrict(ctx(), above(1));
        ctx.profile = profile;
        let a = run(LogicalPlan::table(["t"]), &ctx).unwrap();
        assert_eq!(
            operators(&a),
            ["barrier", "project", "filter", "scan"],
            "{profile:?}"
        );
    }
}

#[test]
fn a_warm_prefix_does_not_outlive_a_change_of_the_restriction() {
    let cache = crate::analyzer::CachingAnalyzer::new();
    let plan = Plan::try_new(LogicalPlan::table(["t"])).unwrap();
    let mut seen = Vec::new();
    for ctx in [
        ctx(),
        restrict(ctx(), above(1)),
        restrict(ctx(), above(2)),
        ctx(),
    ] {
        let warm = block_on(cache.analyze(&plan, &ctx)).unwrap();
        let cold = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).unwrap();
        assert!(warm.plan.structurally_eq(&cold.plan));
        seen.push(warm.plan);
    }
    // The three answers differ, so a stale one would have shown.
    assert!(!seen[0].structurally_eq(&seen[1]));
    assert!(!seen[1].structurally_eq(&seen[2]));
    assert!(seen[0].structurally_eq(&seen[3]));
}
