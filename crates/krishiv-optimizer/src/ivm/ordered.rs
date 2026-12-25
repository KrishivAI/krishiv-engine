// SPDX-License-Identifier: Apache-2.0
//! The ordered shapes a view maintains incrementally: `ORDER BY` under a `LIMIT`/`OFFSET` ([`top_n`]) and as-of
//! joins ([`maintains_as_of`]), and the total order a limit needs ([`total_order`]).
//!
//! `ORDER BY a LIMIT 3` does not say which of the rows tied on `a` it returns, so a refresh from changes and a
//! recompute could keep different ones. Both therefore run the plan [`total_order`] returns: the sort under a limit
//! also orders by the remaining columns of its input, ascending with nulls first. Rows still tied then hold the same
//! values, but for the sign of a floating-point zero and the payload of a NaN, which compare equal.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{AsOfDirection, BoundColumn, LogicalPlan, PlanNode, SortOrder};
use krishiv_types::DataType;

use crate::dag;
use crate::expr::{column, data_type, output_of, strip_alias};
use crate::limit::limit_value;

/// A global sort under a chain of `LIMIT` and `OFFSET`, and the rows of it the chain keeps.
#[derive(Debug, Clone, Copy)]
pub(super) struct TopN<'a> {
    /// The [`PlanNode::Sort`].
    pub sort: &'a Arc<LogicalPlan>,
    /// The first rows left out.
    pub offset: u64,
    /// The most rows kept after them; `None` for an `OFFSET` alone.
    pub limit: Option<u64>,
}

/// The input of a node a limit's rows pass one by one, in order.
pub(super) fn below_limit(node: &PlanNode) -> Option<&Arc<LogicalPlan>> {
    match node {
        PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::SubqueryAlias { input, .. } => Some(input),
        _ => None,
    }
}

/// The [`TopN`] that `plan`, a `LIMIT` or an `OFFSET`, is: every bound of the chain a literal, the sort global and
/// its order extendable to a total one. `None` for any other plan, and for one the view recomputes in full.
pub(super) fn top_n(plan: &LogicalPlan) -> Option<TopN<'_>> {
    if !matches!(plan.node, PlanNode::Limit { .. } | PlanNode::Offset { .. }) {
        return None;
    }
    // Outermost first; the range composes from the sort up.
    let mut bounds = Vec::new();
    let mut at = plan;
    let sort = loop {
        match &at.node {
            PlanNode::Limit { limit, .. } => bounds.push(Bound::Limit(limit_value(limit)?)),
            PlanNode::Offset { offset, .. } => bounds.push(Bound::Offset(limit_value(offset)?)),
            _ => {}
        }
        let input = below_limit(&at.node)?;
        if matches!(input.node, PlanNode::Sort { .. }) {
            break input;
        }
        at = input;
    };
    let (order, input) = global_sort(sort)?;
    remaining(order, input)?;
    let (mut offset, mut limit) = (0_u64, None::<u64>);
    for bound in bounds.into_iter().rev() {
        match bound {
            Bound::Offset(n) => {
                offset = offset.saturating_add(n);
                limit = limit.map(|l| l.saturating_sub(n));
            }
            Bound::Limit(n) => limit = Some(limit.map_or(n, |l| l.min(n))),
        }
    }
    Some(TopN {
        sort,
        offset,
        limit,
    })
}

/// One step of a limit chain.
enum Bound {
    Limit(u64),
    Offset(u64),
}

/// `plan` with the sort under each `LIMIT`/`OFFSET` ordering by every column of its input, so the rows the limit
/// keeps are a function of the input's rows alone. A refresh from changes and a full recompute of the view must both
/// run the plan this returns, made from the same optimized plan.
///
/// The tree keeps its shape: only the sort's order grows. A sort whose order cannot be made total (a remaining
/// column of a type without an order, or of a collated string, whose equal values differ in bytes) stays as it is;
/// such a view refreshes in full. The same `Arc` comes back when nothing changes, also for a plan already rewritten.
///
/// # Errors
/// Those of the plan walk.
pub fn total_order(plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
    // A lowering: it moves no predicate and drops no row, so it also runs inside a security barrier.
    dag::rewrite_up_lowering(Arc::clone(plan), &mut |p| {
        Ok(match p.node {
            PlanNode::Limit { .. } | PlanNode::Offset { .. } => extended(&p).unwrap_or(p),
            _ => p,
        })
    })
}

/// The limit chain `top` over its sort with a total order; `None` when there is nothing to add.
fn extended(top: &Arc<LogicalPlan>) -> Option<Arc<LogicalPlan>> {
    let mut chain = vec![top];
    let mut at = below_limit(&top.node)?;
    while !matches!(at.node, PlanNode::Sort { .. }) {
        chain.push(at);
        at = below_limit(&at.node)?;
    }
    let (order, input) = global_sort(at)?;
    let rest = remaining(order, input)?;
    if rest.is_empty() {
        return None;
    }
    let order = order
        .iter()
        .cloned()
        .chain(rest.iter().map(|c| SortOrder::asc(column(c))))
        .collect();
    let mut sort = LogicalPlan::clone(at);
    sort.node = PlanNode::Sort {
        input: Arc::clone(input),
        order,
        global: true,
    };
    let below = Arc::new(sort);
    Some(
        chain
            .into_iter()
            .rev()
            .fold(below, |input, node| dag::with_input(node, input)),
    )
}

/// The order and the input of a global sort.
fn global_sort(plan: &LogicalPlan) -> Option<(&[SortOrder], &Arc<LogicalPlan>)> {
    match &plan.node {
        PlanNode::Sort {
            input,
            order,
            global: true,
        } => Some((order, input)),
        _ => None,
    }
}

/// The columns of `input` that `order` does not already sort by; `None` when `order` followed by them is no total
/// order the state can keep.
fn remaining(order: &[SortOrder], input: &LogicalPlan) -> Option<Vec<BoundColumn>> {
    let output = input.resolved_output()?;
    for o in order {
        if !keeps_order(&data_type(&o.expr)?) {
            return None;
        }
    }
    if !output.iter().all(|c| keeps_order(&c.data_type)) {
        return None;
    }
    let sorted: Vec<_> = order
        .iter()
        .filter_map(|o| output_of(strip_alias(&o.expr)))
        .map(|c| c.id)
        .collect();
    let mut rest: Vec<BoundColumn> = Vec::new();
    for c in output {
        if !sorted.contains(&c.id) && !rest.iter().any(|r| r.id == c.id) {
            rest.push(c);
        }
    }
    // By id, not by place: join ordering reads statistics in a full refresh only, so the two refreshes may give the
    // sort its columns in different places.
    rest.sort_by_key(|c| c.id);
    Some(rest)
}

/// Whether the ordered state keeps values of `t` in Spark's order with equal values alike: Spark's
/// `TypeUtils.isOrderable`, less collated strings.
fn keeps_order(t: &DataType) -> bool {
    !t.contains_collation() && orderable(t)
}

/// Spark's `TypeUtils.isOrderable`.
fn orderable(t: &DataType) -> bool {
    match t {
        DataType::Map(_)
        | DataType::CalendarInterval
        | DataType::Geometry { .. }
        | DataType::Geography { .. }
        | DataType::Variant => false,
        DataType::Array(a) => orderable(a.element_type()),
        DataType::Struct(s) => s.fields().iter().all(|f| orderable(f.data_type())),
        _ => true,
    }
}

/// Whether the as-of state maintains `node`, an as-of join: a backward or forward match on two values of one type
/// that sort as they compare. A nearest match, a tolerance and a distance (Spark evaluates it on the rows it passes,
/// where it can raise) need the whole right side, so those joins are recomputed.
pub(super) fn maintains_as_of(node: &PlanNode) -> bool {
    let PlanNode::AsOfJoin { as_of, .. } = node else {
        return false;
    };
    matches!(
        as_of.direction,
        AsOfDirection::Backward | AsOfDirection::Forward
    ) && as_of.tolerance.is_none()
        && as_of.distance.is_none()
        && !as_of.distance_on_every_pair
        && as_of.sort.is_none()
        && match (data_type(&as_of.left), data_type(&as_of.right)) {
            (Some(l), Some(r)) => l == r && keeps_order(&l),
            _ => false,
        }
}
