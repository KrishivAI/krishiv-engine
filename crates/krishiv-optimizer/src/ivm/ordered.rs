// SPDX-License-Identifier: Apache-2.0
//! The ordered shapes a view maintains incrementally: `ORDER BY` under a `LIMIT`/`OFFSET` ([`top_n`]) and as-of
//! joins ([`maintains_as_of`]), and the total order both need ([`total_order`]).
//!
//! `ORDER BY a LIMIT 3` does not say which of the rows tied on `a` it returns, so a refresh from changes and a
//! recompute could keep different ones. Both therefore run the plan [`total_order`] returns: the sort under a limit
//! also orders by the remaining columns of its input, ascending with nulls first. Rows still tied then hold the same
//! values, but for the sign of a floating-point zero and the payload of a NaN, which compare equal.
//!
//! An as-of join has the same choice among right rows of one as-of value: the nearest one in the order of the right
//! input wins, and that order is the input's own. [`total_order`] makes its right side sort by the value and then by
//! its remaining columns ([`as_of_ties`]), so the last of them matches going backward and the first going forward.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{
    AsOfDirection, AsOfMatch, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind,
    JoinCondition, Literal, LogicalPlan, PlanNode, ResolvedExpr, ResolvedFunction, SortOrder,
    conjuncts, decimal_never_raises, may_raise,
};
use krishiv_types::{DataType, StructField, StructType};

use super::classify::{attrs, is_equi};
use crate::collation_keys::registry;
use crate::dag;
use crate::expr::{builtin, column, data_type, nullable, output_of, same, strip_alias};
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
/// An as-of join a view maintains gets the order of its tied right rows the same way ([`as_of_ties`]).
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
            PlanNode::AsOfJoin { .. } => match with_ties(&p)? {
                Some(ordered) => Arc::new(ordered),
                None => p,
            },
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

/// The `named_struct` a right side sorts by once [`total_order`] ordered its ties: the as-of value, then the columns
/// that order the rows of one value.
const TIES: &str = "named_struct";

/// The right columns `as_of` orders rows of one as-of value by, in order: what [`total_order`] gave it, and nothing
/// for a right side without another column. `None` when the join sorts by other operands than its values, as one
/// whose comparison casts them.
#[must_use]
pub fn as_of_ties(as_of: &AsOfMatch) -> Option<Vec<Arc<Expr>>> {
    let Some((left, right)) = &as_of.sort else {
        return Some(Vec::new());
    };
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &right.node else {
        return None;
    };
    let ties = matches!(f.id, FunctionId::Registry { .. }) && f.id.name() == TIES;
    // Name and value in turn; the value is first. A comparison of structs the analyzer rebuilt has the as-of value
    // of the whole struct, never that of its first field.
    (ties && same(left, &as_of.left) && f.args.get(1).is_some_and(|v| same(v, &as_of.right)))
        .then(|| f.args.iter().skip(3).step_by(2).cloned().collect())
}

/// `join`, an as-of join a view maintains, with its tied right rows in a total order; `None` when it is none, or has
/// that order.
fn with_ties(join: &LogicalPlan) -> Result<Option<LogicalPlan>, KrishivError> {
    if !maintains_as_of(&join.node) {
        return Ok(None);
    }
    let mut out = join.clone();
    let PlanNode::AsOfJoin { right, as_of, .. } = &mut out.node else {
        return Ok(None);
    };
    if as_of.sort.is_some() {
        return Ok(None);
    }
    let Some(ties) = remaining(&[SortOrder::asc(Arc::clone(&as_of.right))], right) else {
        return Ok(None);
    };
    if ties.is_empty() {
        return Ok(None);
    }
    let values = std::iter::once(Arc::clone(&as_of.right)).chain(ties.iter().map(column));
    let (mut args, mut fields) = (Vec::new(), Vec::new());
    for (i, value) in values.enumerate() {
        let Some(t) = data_type(&value) else {
            return Ok(None);
        };
        let name = format!("col{}", i + 1);
        fields.push(StructField::new(name.clone(), t, nullable(&value)));
        args.extend([Arc::new(Expr::literal(Literal::String(name))), value]);
    }
    let order = Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: registry(TIES)?,
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Struct(StructType::new(fields)),
            nullable: false,
            deterministic: true,
        },
    )));
    let left = Arc::clone(&as_of.left);
    Arc::make_mut(as_of).sort = Some((left, Arc::new(order)));
    Ok(Some(out))
}

/// Whether every conjunct of `condition` that is no key of the join of `left` and `right` raises on no pair of rows.
/// Only `=` is a key of the as-of state: it evaluates `<=>` with the rest of the condition, until the first match.
fn residual_never_raises(
    left: &LogicalPlan,
    right: &LogicalPlan,
    condition: &JoinCondition,
) -> bool {
    let on = match condition {
        JoinCondition::On(on) => on,
        JoinCondition::None => return true,
        _ => return false,
    };
    let (Some(l), Some(r)) = (attrs(left), attrs(right)) else {
        return false;
    };
    let is_key = |c: &Expr| matches!(builtin(c), Some((Builtin::Eq, _, _))) && is_equi(c, &l, &r);
    conjuncts(on)
        .into_iter()
        .all(|c| is_key(c) || decimal_never_raises(c) || !may_raise(c, true))
}

/// Whether the as-of state maintains `node`, an as-of join: a backward or forward match on two values of one type
/// that sort as they compare, over a right side whose tied rows have a total order. A nearest match, a tolerance and
/// a distance (Spark evaluates it on the rows it passes, where it can raise) need the whole right side, so those
/// joins are recomputed. SQL gives every forward match on values it subtracts (numbers, dates, times) a distance, so
/// a forward match is maintained on strings, binary and booleans; on nested values the engine runs none.
/// A condition besides the key equalities must raise on no row: a batch join evaluates it on every pair of a key, the
/// state only until the first match, so an error of a later pair would be seen by one of them.
pub(super) fn maintains_as_of(node: &PlanNode) -> bool {
    let PlanNode::AsOfJoin {
        left,
        right,
        condition,
        as_of,
        ..
    } = node
    else {
        return false;
    };
    matches!(
        as_of.direction,
        AsOfDirection::Backward | AsOfDirection::Forward
    ) && as_of.tolerance.is_none()
        && as_of.distance.is_none()
        && !as_of.distance_on_every_pair
        && as_of_ties(as_of).is_some()
        && residual_never_raises(left, right, condition)
        && right
            .resolved_output()
            .is_some_and(|columns| columns.iter().all(|c| keeps_order(&c.data_type)))
        && match (data_type(&as_of.left), data_type(&as_of.right)) {
            (Some(l), Some(r)) => {
                l == r
                    && keeps_order(&l)
                    && !(as_of.direction == AsOfDirection::Forward && l.is_nested())
            }
            _ => false,
        }
}
