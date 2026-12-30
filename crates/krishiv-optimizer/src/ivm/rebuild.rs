// SPDX-License-Identifier: Apache-2.0
//! Whose lost state may be computed again from the sources (design `0.4-ivm-fallbacks.md` §3).
//!
//! The view already shows what the lost state gave, and a rebuild emits nothing. So a rebuild is allowed only when
//! the sources at the recorded versions can give no other state. [`state_is_rebuildable`] is an allow-list: an
//! operator, an aggregate or a type that it does not name is refused, and the view is recomputed.

use krishiv_plan::ivm::reason::RecomputeCause;
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{
    Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, PlanNode, ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;

use super::classify::{grouping_exprs, is_clock};
use crate::expr::{self, AddrSet};

/// Whether running `node` again from an empty state, over its sources at the versions a refresh recorded, gives the
/// state that refresh left. `node` is an operator of ΔQ that keeps state; for a join it answers for the
/// arrangements of its inputs too.
///
/// The rebuild must run ΔQ's own operators: a batch aggregate may overflow on a partial sum where the incremental
/// one gives the exact value.
#[must_use]
pub fn state_is_rebuildable(node: &IvmPlan) -> bool {
    let mut allowed = true;
    node.walk(&mut |n| allowed = allowed && keeps_one_state(n));
    allowed && krishiv_plan::plan_is_deterministic(node.of()) && !reads_clock(node.of())
}

/// Whether the state and the output of `node` follow from the rows of its inputs, in whatever order they came.
fn keeps_one_state(node: &IvmPlan) -> bool {
    match node.op() {
        // Rows, and multisets of rows.
        IvmOp::DeltaScan { .. }
        | IvmOp::Constant
        | IvmOp::Linear
        | IvmOp::Arrange { .. }
        | IvmOp::DeltaJoin
        | IvmOp::DeltaThetaJoin
        | IvmOp::DeltaMatchJoin
        | IvmOp::ServeIndex { .. } => true,
        IvmOp::IncDistinct => match &node.of().node {
            PlanNode::Distinct { input } => input
                .resolved_output()
                .is_some_and(|out| out.iter().all(|c| !c.data_type.contains_collation())),
            _ => aggregate_is_exact(node.of()),
        },
        IvmOp::IncAggregate | IvmOp::RecomputeGroups(RecomputeCause::NonLinearAggregate) => {
            aggregate_is_exact(node.of())
        }
        // Float folds, order-dependent aggregates, and windows, which choose between ties.
        IvmOp::RecomputeGroups(_)
        // A choice between ties.
        | IvmOp::TopN { .. }
        | IvmOp::DeltaAsOf
        // The round a row is found in.
        | IvmOp::DeltaLoop
        | IvmOp::LoopDelta => false,
    }
}

/// Whether every group key and every aggregate call of `plan` has one value whatever the order of the rows.
fn aggregate_is_exact(plan: &LogicalPlan) -> bool {
    let PlanNode::Aggregate {
        grouping,
        aggregates,
        ..
    } = &plan.node
    else {
        return false;
    };
    let Some(mut keys) = grouping_exprs(grouping) else {
        return false;
    };
    // The key a collated group shows is the spelling that came first.
    if keys.any(holds_collation) {
        return false;
    }
    let mut stack: Vec<&Expr> = aggregates.iter().map(AsRef::as_ref).collect();
    while let Some(e) = stack.pop() {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate => {
                if !call_is_exact(f) {
                    return false;
                }
            }
            _ => e.for_each_child(&mut |c| stack.push(c)),
        }
    }
    true
}

fn holds_collation(e: &Expr) -> bool {
    let mut stack = vec![e];
    while let Some(x) = stack.pop() {
        if expr::data_type(x).is_some_and(|t| t.contains_collation()) {
            return true;
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    false
}

fn call_is_exact(f: &ResolvedFunction) -> bool {
    if !matches!(f.id, FunctionId::Registry { .. } | FunctionId::Builtin(_)) {
        return false;
    }
    let arg = f.args.first().and_then(|a| expr::data_type(a));
    match f.id.name().to_ascii_lowercase().as_str() {
        // Of distinct values too: how many there are does not depend on the spelling kept.
        "count" | "count_if" | "regr_count" | "bit_and" | "bit_or" | "bit_xor" | "bool_and"
        | "bool_or" | "every" | "some" | "any" => true,
        "sum" | "try_sum" => arg.is_some_and(|t| is_integral(&t) || is_decimal(&t)),
        "avg" | "mean" | "try_avg" => arg.is_some_and(|t| is_decimal(&t)),
        "min" | "max" => arg.is_some_and(|t| equal_is_same(&t)),
        _ => false,
    }
}

const fn is_integral(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    )
}

const fn is_decimal(t: &DataType) -> bool {
    matches!(t, DataType::Decimal(_))
}

/// Whether two values of `t` that compare equal are the same value. `-0.0` and `0.0` are not, nor are two spellings
/// of a collated string.
const fn equal_is_same(t: &DataType) -> bool {
    is_integral(t)
        || is_decimal(t)
        || matches!(
            t,
            DataType::Boolean
                | DataType::String
                | DataType::Binary
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
        )
}

/// Whether an expression of `plan` reads the clock: the rebuild runs at another time. A subquery counts as one, as
/// ΔQ has none.
fn reads_clock(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let mut seen: AddrSet<LogicalPlan> = AddrSet::default();
    let mut plans = vec![plan];
    while let Some(p) = plans.pop() {
        if !seen.insert(std::ptr::from_ref(p)) {
            continue;
        }
        p.for_each_expr(&mut |root| {
            let mut stack: Vec<&Expr> = vec![root];
            while let Some(e) = stack.pop() {
                found |= match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f)) => is_clock(f),
                    ExprNode::Subquery { .. } => true,
                    _ => false,
                };
                e.for_each_child(&mut |c| stack.push(c));
            }
        });
        p.for_each_child(&mut |c| plans.push(c));
    }
    found
}
