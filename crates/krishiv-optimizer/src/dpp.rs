// SPDX-License-Identifier: Apache-2.0
//! Spark's dynamic partition pruning test of a join's filtering side
//! (`PartitionPruning.hasSelectivePredicate`, Spark v4.3.0): whether the
//! side holds a `Filter` whose condition is likely selective
//! (`PredicateHelper.isLikelySelective`). The physical planner marks a
//! runtime filter as Spark's DPP only when it holds (VS-1 note §4 item 2).

use krishiv_plan::{
    Builtin, Expr, ExprNode, FunctionId, LogicalPlan, PlanNode, ReadSource, ResolvedExpr,
    has_subquery, is_deterministic,
};

use crate::expr::builtin;

/// Whether `plan` holds a `Filter` whose condition is likely selective
/// ([`is_likely_selective`]), as Spark's `plan.exists`: through every child
/// relation, not into subquery expressions. A `WITH` reference is not
/// looked into (Spark has inlined it by then; here it is a named
/// divergence: no mark). A filter over a local relation is not one: Spark's
/// `ConvertToLocalRelation` folds it into the relation first (Spark 4.2.0:
/// a hinted broadcast of a filtered `VALUES` plans no DPP).
#[must_use]
pub fn has_selective_predicate(plan: &LogicalPlan) -> bool {
    search(plan, &mut std::collections::HashSet::new())
}

/// [`has_selective_predicate`] over `plan`, visiting each relation once: a subtree shared by
/// several parents (the plan is a DAG) that held no selective filter on its first visit holds
/// none on a later one, and a first visit that found one already ended the search.
fn search(plan: &LogicalPlan, seen: &mut std::collections::HashSet<*const LogicalPlan>) -> bool {
    if !seen.insert(std::ptr::from_ref(plan)) {
        return false;
    }
    if folds_to_local_relation(plan) {
        return false;
    }
    // A policy's filter is not the query's: nothing below a security barrier is looked at, and
    // the barrier notes the filters of the query that moved into it.
    if let PlanNode::SecurityBarrier { query_filters, .. } = &plan.node {
        return query_filters.iter().any(|f| is_likely_selective(f));
    }
    if let PlanNode::Filter { predicate, .. } = &plan.node
        && is_likely_selective(predicate)
    {
        return true;
    }
    let mut found = false;
    plan.for_each_child(&mut |c| found = found || search(c, seen));
    found
}

/// Whether Spark's optimizer turns `plan` into a `LocalRelation`
/// (`ConvertToLocalRelation`, with `EvalInlineTables` and constant folding
/// before it): a local relation (`VALUES`, rows from the client, a
/// `SELECT` without `FROM`), under deterministic projections and filters
/// without subqueries and under aliases.
fn folds_to_local_relation(plan: &LogicalPlan) -> bool {
    let pure = |e: &Expr| is_deterministic(e) && !has_subquery(e);
    match &plan.node {
        PlanNode::OneRowRelation => true,
        PlanNode::Scan(scan) => matches!(scan.source, ReadSource::Local(_)),
        PlanNode::Expand {
            input, projections, ..
        } => {
            matches!(input.node, PlanNode::OneRowRelation)
                && projections.iter().flatten().all(|e| pure(e))
        }
        PlanNode::Project { input, exprs } => {
            exprs.iter().all(|e| pure(e)) && folds_to_local_relation(input)
        }
        PlanNode::Filter { input, predicate } => pure(predicate) && folds_to_local_relation(input),
        PlanNode::SubqueryAlias { input, .. } => folds_to_local_relation(input),
        _ => false,
    }
}

/// Spark's `isLikelySelective`: `NOT x` is `x`; `AND` either side, `OR`
/// both; a comparison (`<=>` too), `IN`, `BETWEEN` (Spark's is a
/// comparison pair), `LIKE`/`ILIKE`/`RLIKE` and their `ANY`/`ALL` forms,
/// and `contains`/`startswith`/`endswith` are; anything else is not.
#[must_use]
pub fn is_likely_selective(e: &Expr) -> bool {
    if let Some((op, args, _)) = builtin(e) {
        return match (op, args) {
            (Builtin::Not, [x]) => is_likely_selective(x),
            (Builtin::And, [a, b]) => is_likely_selective(a) || is_likely_selective(b),
            (Builtin::Or, [a, b]) => is_likely_selective(a) && is_likely_selective(b),
            (
                Builtin::Eq
                | Builtin::EqNullSafe
                | Builtin::Lt
                | Builtin::LtEq
                | Builtin::Gt
                | Builtin::GtEq
                | Builtin::In
                | Builtin::Between
                | Builtin::Like
                | Builtin::ILike
                | Builtin::RLike
                | Builtin::LikeAny
                | Builtin::LikeAll
                | Builtin::NotLikeAny
                | Builtin::NotLikeAll
                | Builtin::ILikeAny
                | Builtin::ILikeAll
                | Builtin::NotILikeAny
                | Builtin::NotILikeAll,
                _,
            ) => true,
            _ => false,
        };
    }
    matches!(
        &e.node,
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if matches!(&f.id, FunctionId::Registry { name, .. }
                if matches!(name.as_str(), "contains" | "startswith" | "endswith"))
    )
}
