// SPDX-License-Identifier: Apache-2.0
//! Uncorrelated scalar subqueries as joins: `WHERE x > (SELECT max(y) FROM u)` keeps both the rows of `x` and the
//! one row of the subquery, so the view refreshes as a cross join with that row ([`scalar_joins`]).
//!
//! Only a subquery that always gives exactly one row is one ([`joinable`]): an aggregate with no `GROUP BY`, under
//! projections and aliases. Any other scalar subquery gives NULL over no row and raises over two, which a cross
//! join does not, so the view recomputes in full.
//!
//! The batch plan keeps its subqueries (they run once, before the query); this rewrite is only on the way to ΔQ.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::may_raise;
use krishiv_plan::{
    BoundColumn, Expr, ExprNode, Grouping, JoinCondition, JoinKind, LogicalPlan, PlanNode,
    SubqueryKind,
};

use crate::dag;
use crate::expr::{self, column};

/// Whether `subquery`, an uncorrelated scalar subquery in an expression of `node`, becomes a cross join below `node`:
/// it always gives one row, and `node` is a filter, a projection or an inner join.
pub(super) fn joinable(node: &LogicalPlan, subquery: &LogicalPlan) -> bool {
    let inputs = match &node.node {
        PlanNode::Filter { input, .. } | PlanNode::Project { input, .. } => vec![input],
        PlanNode::Join {
            left,
            right,
            kind: JoinKind::Inner | JoinKind::Cross,
            condition: JoinCondition::On(_),
        } => vec![left, right],
        _ => return false,
    };
    let Some(value) = one_value(subquery) else {
        return false;
    };
    // The subquery's column is read next to the input's: one id must not name both.
    inputs.into_iter().all(|input| {
        input
            .resolved_output()
            .is_some_and(|out| out.iter().all(|c| c.id != value.id))
    })
}

/// The one output column of a plan that always gives exactly one row.
fn one_value(subquery: &LogicalPlan) -> Option<BoundColumn> {
    let mut at = subquery;
    loop {
        match &at.node {
            PlanNode::Project { input, .. } | PlanNode::SubqueryAlias { input, .. } => at = input,
            PlanNode::Aggregate {
                grouping: Grouping::GroupBy(keys),
                ..
            } if keys.is_empty() => break,
            _ => return None,
        }
    }
    let [value] = <[BoundColumn; 1]>::try_from(subquery.resolved_output()?).ok()?;
    Some(value)
}

/// `plan` with every [`joinable`] scalar subquery read from a cross join with its row; `plan` itself when it holds
/// none.
pub(super) fn scalar_joins(plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
    // A lowering: the subquery's value is the one the predicate read before, and no predicate that may raise moves
    // below another, so it also runs inside a security barrier.
    dag::rewrite_up_lowering(Arc::clone(plan), &mut |p| Ok(joined(&p)?.unwrap_or(p)))
}

/// `p` over cross joins with its scalar subqueries; `None` when it holds no joinable one.
fn joined(p: &Arc<LogicalPlan>) -> Result<Option<Arc<LogicalPlan>>, KrishivError> {
    let mut values = Values {
        node: p,
        found: Vec::new(),
    };
    let node = match &p.node {
        PlanNode::Project { input, exprs } => {
            let exprs = exprs
                .iter()
                .map(|e| values.take(e))
                .collect::<Result<Vec<_>, _>>()?;
            if values.found.is_empty() {
                return Ok(None);
            }
            PlanNode::Project {
                input: values.join(p, Arc::clone(input)),
                exprs,
            }
        }
        PlanNode::Filter { input, predicate } => {
            let predicate = values.take(predicate)?;
            return Ok(values.filtered(p, Arc::clone(input), predicate));
        }
        PlanNode::Join {
            left,
            right,
            kind: kind @ (JoinKind::Inner | JoinKind::Cross),
            condition: JoinCondition::On(on),
        } => {
            // The conjuncts that read a subquery go above the join, and so do the later ones that may raise: in
            // the join they would run before a subquery that hides the row from them. The others stay, so the
            // join keeps its equalities as keys.
            let mut subquery = false;
            let (above, on): (Vec<_>, Vec<_>) = expr::conjuncts(on).into_iter().partition(|c| {
                let reads = expr::has_subquery(c);
                subquery |= reads;
                reads || (subquery && may_raise(c, true))
            });
            let Some(above) = expr::and_all(above) else {
                return Ok(None);
            };
            let above = values.take(&above)?;
            let join = with_node(
                p,
                PlanNode::Join {
                    left: Arc::clone(left),
                    right: Arc::clone(right),
                    kind: *kind,
                    condition: expr::and_all(on).map_or(JoinCondition::None, JoinCondition::On),
                },
            );
            return Ok(values.filtered(p, join, above));
        }
        _ => return Ok(None),
    };
    Ok(Some(with_node(p, node)))
}

/// The scalar subqueries taken out of one node's expressions.
struct Values<'a> {
    node: &'a LogicalPlan,
    /// Each subquery with its column, once.
    found: Vec<(BoundColumn, Arc<LogicalPlan>)>,
}

impl Values<'_> {
    /// `e` reading the value of each joinable scalar subquery as a column.
    fn take(&mut self, e: &Arc<Expr>) -> Result<Arc<Expr>, KrishivError> {
        if !expr::has_subquery(e) {
            return Ok(Arc::clone(e));
        }
        Arc::clone(e).transform_up(&mut |x| {
            let ExprNode::Subquery {
                kind: SubqueryKind::Scalar,
                plan,
            } = &x.node
            else {
                return Ok(x);
            };
            if expr::has_outer_reference(&x) || !joinable(self.node, plan) {
                return Ok(x);
            }
            let Some(value) = one_value(plan) else {
                return Ok(x);
            };
            match self.found.iter().find(|(c, _)| c.id == value.id) {
                // One subquery read twice is joined once; another plan under its id stays a subquery.
                Some((_, same)) if Arc::ptr_eq(same, plan) || same == plan => {}
                Some(_) => return Ok(x),
                None => self.found.push((value.clone(), Arc::clone(plan))),
            }
            Ok(column(&value))
        })
    }

    /// `input` cross joined with each subquery found.
    fn join(&self, at: &LogicalPlan, input: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        self.found.iter().fold(input, |left, (_, plan)| {
            with_node(
                at,
                PlanNode::Join {
                    left,
                    right: Arc::clone(plan),
                    kind: JoinKind::Cross,
                    condition: JoinCondition::None,
                },
            )
        })
    }

    /// The rows of `input` that pass `predicate`, without the subqueries' columns; `None` when none was found.
    fn filtered(
        &self,
        at: &LogicalPlan,
        input: Arc<LogicalPlan>,
        predicate: Arc<Expr>,
    ) -> Option<Arc<LogicalPlan>> {
        if self.found.is_empty() {
            return None;
        }
        let exprs = input.resolved_output()?.iter().map(column).collect();
        let filter = PlanNode::Filter {
            input: self.join(at, input),
            predicate,
        };
        Some(with_node(
            at,
            PlanNode::Project {
                input: with_node(at, filter),
                exprs,
            },
        ))
    }
}

/// `node` at the place of `at` in the query text.
fn with_node(at: &LogicalPlan, node: PlanNode) -> Arc<LogicalPlan> {
    let mut plan = LogicalPlan::clone(at);
    plan.node = node;
    Arc::new(plan)
}
