// SPDX-License-Identifier: Apache-2.0
//! What a catalog restricts of a table (`TableMeta::restrictions`): applied to every read by the
//! analyzer, with the session policy's answer, on every Spark profile, and never shown.

use super::*;
use crate::analyzer::{Catalog, NameForm, TableIdent, TableMeta, TableRestrictions};

/// The fixture's tables, each under `policy`.
struct Restricted(MemoryCatalog, RowColumnPolicy);

impl Catalog for Restricted {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn epoch(&self) -> u64 {
        self.0.epoch()
    }

    fn load_table<'a>(
        &'a self,
        ident: &'a TableIdent,
        read: crate::TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            let meta = self.0.load_table(ident, read, form).await?;
            Ok(meta.map(|m| TableMeta {
                restrictions: Some(TableRestrictions::new(self.1.clone())),
                ..m
            }))
        })
    }
}

fn policy(filter: Option<Expr>, masks: Vec<(&str, Expr)>) -> RowColumnPolicy {
    RowColumnPolicy {
        row_filter: filter.map(Arc::new),
        column_masks: masks
            .into_iter()
            .map(|(c, e)| (c.to_owned(), Arc::new(e)))
            .collect(),
    }
}

/// `ctx` with the tables under `policy`.
fn restrict(mut ctx: AnalysisContext, policy: RowColumnPolicy) -> AnalysisContext {
    ctx.catalogs = Arc::new(crate::analyzer::testing::OneCatalog(
        Arc::new(Restricted(catalog(), policy)),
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

const REFUSED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";

#[test]
fn a_catalogs_restrictions_guard_every_read() {
    let both = policy(Some(gt(c("a"), int(1))), vec![("b", s("hidden"))]);
    let a = run(LogicalPlan::table(["t"]), &restrict(ctx(), both.clone())).unwrap();
    assert_eq!(operators(&a), ["barrier", "project", "filter", "scan"]);

    let ctx = restrict(ctx(), both);
    let t = || LogicalPlan::table(["t"]);
    let joined = run(t().join(t(), JoinKind::Cross, JoinCondition::None), &ctx).unwrap();
    let ops = operators(&joined);
    let count = |what| ops.iter().filter(|o| **o == what).count();
    assert!(
        count("barrier") >= 1 && count("barrier") == count("scan"),
        "{ops:?}"
    );

    // Restrictions that hold nothing still put the barrier there: the catalog named this reader.
    let empty = restrict(super::ctx(), RowColumnPolicy::default());
    let a = run(LogicalPlan::table(["t"]), &empty).unwrap();
    assert_eq!(operators(&a), ["barrier", "scan"]);
}

#[test]
fn restrictions_apply_on_every_profile() {
    for profile in [
        SparkProfile::V3_5,
        SparkProfile::V4_0,
        SparkProfile::V4_1,
        SparkProfile::V4_2,
        SparkProfile::V4_3,
    ] {
        let mut ctx = restrict(
            ctx(),
            policy(Some(f("isnotnull", vec![c("a")])), vec![("b", s("hidden"))]),
        );
        ctx.profile = profile;
        let a = run(LogicalPlan::table(["t"]), &ctx).unwrap();
        assert_eq!(
            operators(&a),
            ["barrier", "project", "filter", "scan"],
            "{profile:?}"
        );
        // A query's own `system.builtin` call resolves as it did.
        let mut call = f("abs", vec![c("a")]);
        if let ExprNode::Function(call) = &mut call.node {
            call.qualifier = vec!["system".to_owned(), "builtin".to_owned()];
        }
        let r = run(LogicalPlan::table(["t"]).project(vec![call]), &ctx);
        assert_eq!(r.is_ok(), profile >= SparkProfile::V4_2, "{profile:?}");
    }
}

#[test]
fn the_catalog_and_the_session_policy_narrow_together() {
    let theirs = policy(Some(gt(c("a"), int(1))), vec![("b", s("hidden"))]);
    let with = |ours: RowColumnPolicy| {
        let (ctx, _) = with_policy(Ok(AccessDecision::AllowWith(ours)));
        run(LogicalPlan::table(["t"]), &restrict(ctx, theirs.clone()))
    };
    // One barrier over one filter that holds both conditions, and both masks.
    let a = with(policy(Some(lt(c("a"), int(9))), vec![("a", int(0))])).unwrap();
    assert_eq!(operators(&a), ["barrier", "project", "filter", "scan"]);
    let mut literals = Vec::new();
    let _ = visit_distinct(Node::Plan(a.plan.root()), |n| {
        if let Node::Expr(e) = n
            && matches!(e.node, ExprNode::Literal(_))
        {
            literals.push(e.to_string());
        }
        ControlFlow::Continue(())
    });
    for held in ["1", "9", "0", "hidden"] {
        assert!(
            literals.iter().any(|l| l.trim_matches('\'') == held),
            "{held} not in {literals:?}"
        );
    }
    // The same mask twice is one mask; two different ones refuse the read.
    assert!(with(policy(None, vec![("b", s("hidden"))])).is_ok());
    assert_eq!(class(&with(policy(None, vec![("b", s("other"))]))), REFUSED);
}

#[test]
fn restrictions_that_cannot_be_applied_refuse_without_their_text() {
    for (what, bad) in [
        (
            "no such column",
            policy(None, vec![("nosuch", s("Canary"))]),
        ),
        ("another type", policy(None, vec![("a", s("Canary"))])),
        ("not boolean", policy(Some(s("Canary")), vec![])),
        (
            "no such function",
            policy(Some(f("Canary", vec![c("a")])), vec![]),
        ),
        (
            "nondeterministic",
            policy(Some(gt(f("rand", vec![]), int(0))), vec![]),
        ),
    ] {
        let r = run(LogicalPlan::table(["t"]), &restrict(ctx(), bad));
        assert_eq!(class(&r), REFUSED, "{what}");
        let e = r.unwrap_err();
        assert!(!format!("{e} {e:?}").contains("Canary"), "{what}: {e:?}");
    }
}

#[test]
fn a_scan_resolved_without_restrictions_is_refused_under_them() {
    let open = run(LogicalPlan::table(["t"]), &ctx()).unwrap().plan;
    let restricted = restrict(ctx(), policy(None, vec![("b", s("hidden"))]));
    assert_eq!(
        class(&block_on(DefaultAnalyzer.analyze(&open, &restricted))),
        REFUSED
    );
}

#[test]
fn a_warm_prefix_does_not_outlive_a_change_of_the_restrictions() {
    let cache = crate::analyzer::CachingAnalyzer::new();
    let plan = Plan::try_new(LogicalPlan::table(["t"])).unwrap();
    let under = |mask: &str| restrict(ctx(), policy(None, vec![("b", s(mask))]));
    for ctx in [ctx(), under("one"), under("two"), ctx()] {
        let warm = block_on(cache.analyze(&plan, &ctx)).unwrap();
        let cold = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).unwrap();
        assert!(warm.plan.structurally_eq(&cold.plan));
    }
}

#[test]
fn debug_text_of_a_table_shows_no_restriction() {
    let r = TableRestrictions::new(policy(
        Some(eq(c("b"), s("Canary"))),
        vec![("b", s("Canary"))],
    ));
    assert!(!format!("{r:?}").contains("Canary"));
}
