// SPDX-License-Identifier: Apache-2.0
//! Limit pushdown and top-N detection.
//!
//! A limit merges with a limit below it, moves below a deterministic
//! projection (so `LIMIT` over `ORDER BY` meets its sort), and is copied
//! onto the preserved side of an outer join, which needs at most that many
//! of its rows. [`TopN::detect`] finds the `LIMIT` over a total sort that the
//! physical planner runs as one top-N operator.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_plan::{Expr, ExprNode, Grouping, JoinKind, Literal, LogicalPlan, PlanNode, SortOrder};

use crate::dag::with_input;
use crate::expr::is_deterministic;

/// A `LIMIT n` directly over a total `ORDER BY`.
#[derive(Debug, Clone, Copy)]
pub struct TopN<'a> {
    /// The sort keys, most significant first.
    pub order: &'a [SortOrder],
    /// The row count.
    pub limit: u64,
    /// The sorted relation.
    pub input: &'a Arc<LogicalPlan>,
}

impl<'a> TopN<'a> {
    /// The top-N `plan` computes, when it is a literal `LIMIT` directly over
    /// a global sort.
    #[must_use]
    pub fn detect(plan: &'a LogicalPlan) -> Option<Self> {
        let PlanNode::Limit { input, limit } = &plan.node else {
            return None;
        };
        let PlanNode::Sort {
            input,
            order,
            global: true,
        } = &input.node
        else {
            return None;
        };
        Some(Self {
            order,
            limit: limit_value(limit)?,
            input,
        })
    }
}

/// The value of a literal, non-negative row count.
pub(crate) fn limit_value(e: &Expr) -> Option<u64> {
    match &e.node {
        ExprNode::Literal(Literal::Integer(v)) => u64::try_from(*v).ok(),
        _ => None,
    }
}

/// The most rows `plan` can return, when bounded.
pub(crate) fn max_rows(plan: &LogicalPlan) -> Option<u64> {
    rows_bound(plan, &mut HashMap::new())
}

/// [`max_rows`] with the bound of each shared subtree computed once (a DAG of
/// unions reads one node through many parents: without the memo the walk is
/// exponential in the depth).
fn rows_bound(
    plan: &LogicalPlan,
    memo: &mut HashMap<*const LogicalPlan, Option<u64>>,
) -> Option<u64> {
    let key = std::ptr::from_ref(plan);
    if let Some(known) = memo.get(&key) {
        return *known;
    }
    let bound = rows_bound_of(plan, memo);
    memo.insert(key, bound);
    bound
}

fn rows_bound_of(
    plan: &LogicalPlan,
    memo: &mut HashMap<*const LogicalPlan, Option<u64>>,
) -> Option<u64> {
    match &plan.node {
        PlanNode::Limit { input, limit } | PlanNode::Tail { input, limit } => {
            let n = limit_value(limit)?;
            Some(rows_bound(input, memo).map_or(n, |m| m.min(n)))
        }
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::SubqueryAlias { input, .. }
        | PlanNode::WithCte { input, .. }
        | PlanNode::Shift { input, .. }
        | PlanNode::Window { input, .. }
        | PlanNode::SecurityBarrier { input, .. }
        | PlanNode::JoinHint { input, .. }
        | PlanNode::Sample { input, .. }
        | PlanNode::CollectMetrics { input, .. }
        | PlanNode::Repartition { input, .. } => rows_bound(input, memo),
        PlanNode::VectorSearch { input, search } => {
            let n = u64::from(search.top_k);
            Some(rows_bound(input, memo).map_or(n, |m| m.min(n)))
        }
        PlanNode::KeywordSearch { input, search } => {
            let n = u64::from(search.top_k);
            Some(rows_bound(input, memo).map_or(n, |m| m.min(n)))
        }
        PlanNode::Union { inputs, .. } => inputs
            .iter()
            .try_fold(0_u64, |n, i| n.checked_add(rows_bound(i, memo)?)),
        PlanNode::Aggregate {
            grouping: Grouping::GroupBy(keys),
            ..
        } if keys.is_empty() => Some(1),
        PlanNode::Join {
            left,
            kind: JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::Existence(_),
            ..
        } => rows_bound(left, memo),
        _ => None,
    }
}

/// The rule at a `Limit`.
pub(crate) fn push_limit(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let PlanNode::Limit { input, limit } = &node.node else {
        return node;
    };
    let Some(n) = limit_value(limit) else {
        return node;
    };
    match &input.node {
        PlanNode::Limit {
            input: below,
            limit: inner,
        } => match limit_value(inner) {
            Some(m) => {
                let keep = if m <= n { inner } else { limit };
                limited(&node, below, Arc::clone(keep))
            }
            None => node,
        },
        PlanNode::Project { exprs, .. } if exprs.iter().all(|e| is_deterministic(e)) => {
            // Below the whole run of deterministic projections at once.
            let mut chain = vec![input];
            while let PlanNode::Project { input: next, .. } = &chain[chain.len() - 1].node {
                match &next.node {
                    PlanNode::Project { exprs, .. }
                        if exprs.iter().all(|e| is_deterministic(e)) =>
                    {
                        chain.push(next);
                    }
                    _ => break,
                }
            }
            let PlanNode::Project { input: below, .. } = &chain[chain.len() - 1].node else {
                return node;
            };
            let limited = limited(&node, below, Arc::clone(limit));
            chain
                .into_iter()
                .rev()
                .fold(limited, |acc, p| with_input(p, acc))
        }
        PlanNode::Join {
            left,
            right,
            kind: kind @ (JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::Existence(_)),
            condition,
        } => {
            let side = if *kind != JoinKind::RightOuter {
                left
            } else {
                right
            };
            if max_rows(side).is_some_and(|m| m <= n) {
                return node;
            }
            let side = limited(&node, side, Arc::clone(limit));
            let (left, right) = if *kind != JoinKind::RightOuter {
                (side, Arc::clone(right))
            } else {
                (Arc::clone(left), side)
            };
            let join = Arc::new(LogicalPlan {
                node: PlanNode::Join {
                    left,
                    right,
                    kind: *kind,
                    condition: condition.clone(),
                },
                origin: input.origin,
            });
            with_input(&node, join)
        }
        _ => node,
    }
}

/// `LIMIT limit` over `input`, with `like`'s origin.
fn limited(like: &LogicalPlan, input: &Arc<LogicalPlan>, limit: Arc<Expr>) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan {
        node: PlanNode::Limit {
            input: Arc::clone(input),
            limit,
        },
        origin: like.origin,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A union whose two inputs are one shared node, `depth` levels deep: the
    /// bound is read once per node, not once per path.
    #[test]
    fn the_row_bound_of_a_shared_union_dag_is_not_exponential() {
        let mut plan = Arc::new(LogicalPlan::new(PlanNode::Limit {
            input: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
            limit: Arc::new(Expr::new(ExprNode::Literal(Literal::Integer(1)))),
        }));
        for _ in 0..64 {
            plan = Arc::new(LogicalPlan::new(PlanNode::Union {
                inputs: vec![Arc::clone(&plan), Arc::clone(&plan)],
                by_name: false,
                allow_missing_columns: false,
            }));
        }
        // 2^64 overflows u64: the bound is unknown, and it is found at once.
        assert_eq!(max_rows(&plan), None);
    }
}
