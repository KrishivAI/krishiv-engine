// SPDX-License-Identifier: Apache-2.0
//! Spark's dynamic partition pruning test of a join's filtering side
//! (`PartitionPruning.hasSelectivePredicate`, Spark v4.3.0): whether the
//! side holds a `Filter` whose condition is likely selective
//! (`PredicateHelper.isLikelySelective`). The physical planner marks a
//! runtime filter as Spark's DPP only when it holds (VS-1 note §4 item 2).

use krishiv_plan::{Builtin, Expr, ExprNode, FunctionId, LogicalPlan, PlanNode, ResolvedExpr};

use crate::expr::builtin;

/// Whether `plan` holds a `Filter` whose condition is likely selective
/// ([`is_likely_selective`]), as Spark's `plan.exists`: through every child
/// relation, not into subquery expressions. A `WITH` reference is not
/// looked into (Spark has inlined it by then; here it is a named
/// divergence: no mark).
#[must_use]
pub fn has_selective_predicate(plan: &LogicalPlan) -> bool {
    if let PlanNode::Filter { predicate, .. } = &plan.node
        && is_likely_selective(predicate)
    {
        return true;
    }
    let mut found = false;
    plan.for_each_child(&mut |c| found = found || has_selective_predicate(c));
    found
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
