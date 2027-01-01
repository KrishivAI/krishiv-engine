// SPDX-License-Identifier: Apache-2.0
//! What a catalog restricts of a table (`TableMeta::restriction`) on every read, on every Spark profile, and through
//! the prefix cache. `analyzer/restriction/tests.rs` has the shape of the filter and masks, and their refusals.

use super::*;
use crate::PolicyRef;
use crate::analyzer::{ColumnMask, PredicateOp, ReadRestriction, RowPredicate, TableIdent};
use crate::tests::dsl::exists;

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

/// Decides columns: every read is allowed but the column `a`. `.0` puts a row policy on `t`.
struct NotA(bool);

impl AccessPolicy for NotA {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match securable {
            Securable::Column { column, .. } if column == "a" => AccessDecision::Deny {
                reason: "not a".to_owned(),
            },
            Securable::Table(t) if self.0 && t.name == "t" => {
                AccessDecision::AllowWith(RowColumnPolicy {
                    row_filter: Some(Arc::new(gt(c("a"), int(1)))),
                    ..RowColumnPolicy::default()
                })
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }

    fn column_level(&self) -> bool {
        true
    }
}

/// The filter a policy or a catalog puts under its barrier is not the query's read. The
/// expressions under a barrier the plan came with are, whatever guards the table itself.
#[test]
fn only_the_analyzers_own_barrier_hides_a_column_read() {
    let t = || LogicalPlan::table(["t"]);
    let barrier = |p: LogicalPlan| {
        p.security_barrier(PolicyRef::new(
            Securable::Table(TableIdent {
                catalog: "spark_catalog".to_owned(),
                namespace: vec!["default".to_owned()],
                name: "t".to_owned(),
            }),
            krishiv_common::PrincipalKey::of(&ctx().principal),
            1,
        ))
    };
    let with_a = || gt(c("a"), int(1));
    let refused = "KRISHIV_INSUFFICIENT_PERMISSIONS";
    for (restricted, policy) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut ctx = ctx();
        if restricted {
            ctx = restrict(ctx, above(1));
        }
        ctx.policy = Arc::new(NotA(policy));
        let class = |p: LogicalPlan| class(&run(p.project(vec![c("c")]), &ctx));
        let of = format!("restricted {restricted}, policy {policy}");
        assert_eq!(class(t()), "OK", "{of}");
        assert_eq!(class(barrier(t())), "OK", "{of}");
        assert_eq!(class(t().filter(with_a())), refused, "{of}");
        assert_eq!(class(barrier(t().filter(with_a()))), refused, "{of}");
        let twice = barrier(barrier(t().filter(with_a())));
        assert_eq!(class(twice), refused, "{of}");
        let computed = t().project(vec![c("c"), with_a()]);
        assert_eq!(class(barrier(computed)), refused, "{of}");
        let subquery = t().filter(exists(t().filter(with_a())));
        assert_eq!(class(barrier(subquery)), refused, "{of}");
    }
}
