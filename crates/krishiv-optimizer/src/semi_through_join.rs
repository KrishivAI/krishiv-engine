// SPDX-License-Identifier: Apache-2.0
//! `SemiJoinThroughJoin`: a `LEFT SEMI` or `LEFT ANTI` join whose condition reads one side of
//! an inner join below it moves to that side, when statistics say the side holds fewer rows
//! (perf lever EA1, TPC-DS q70; `krishiv.optimizer.semiJoinThroughJoin`, on).
//!
//! ```text
//! Semi(Join(A, B, c), R, s)   =>  Join(Semi(A, R, s), B, c)      s reads only A (and R)
//! ```
//!
//! A semi or anti join keeps or drops each row of its left input by that row's own columns: a
//! row of the inner join survives exactly when its `A` part does, whatever it matched in `B`. So
//! the join may run on `A` instead, through any number of inner and cross joins (either side), the
//! preserved side of an outer join (`LEFT OUTER`: left, `RIGHT OUTER`: right: a dropped preserved
//! row takes its null-extended row with it) and projections that pass the condition's columns
//! through unchanged. Spark reaches the same plans: `PushLeftSemiLeftAntiThroughJoin` for a semi
//! join written as one, and `PushPredicateThroughJoin` moving an `IN`/`EXISTS` filter (null-aware
//! `NOT IN` included) to the side it reads before `RewritePredicateSubquery` turns it into a join
//! (checked on Spark 4.2.0: TPC-DS q70's `s_state IN (...)` runs on `store`). The rule is the same
//! at Spark 3.5.0, 4.0.0, 4.1.0 and 4.2.0.
//!
//! Spark moves the join wherever it may; Krishiv moves it only where it pays, because a semi join
//! over a large input that the joins above reduce (TPC-H q21's `EXISTS` on `lineitem`, which the
//! join with one nation's suppliers cuts 25 times) would probe more rows below them, not fewer.
//! Of the nodes the join may move to, it takes the one with the fewest estimated rows, and only
//! when that is at most [`MAX_KEPT`] of its current input and every estimate on the way comes
//! from statistics. Below that node nothing on the path changes, so a second optimization finds
//! the same place: the plan stays a fixed point.
//!
//! When it applies (anything else stays where it is):
//! - the condition is deterministic, raises on no row ([`runs_on_any_row`], under ANSI: below the
//!   joins it sees rows they would have dropped) and reads at least one column of the left input;
//! - every node it moves through is deterministic, read by no other parent (rebuilding a shared
//!   subtree would copy it) and not a security barrier;
//! - a projection passes each column the condition reads as a bare column (an alias would need
//!   the condition rewritten, which the rule does not do);
//! - it never moves through another semi, anti or existence join (`SemiAntiOrder` sorts those
//!   stacks) nor through a filter;
//! - a semi join stays where it is when an inner join of the tree below it equates a column its
//!   condition reads with another column: above that join its runtime filter reaches the scans
//!   of both columns through the equality (`krishiv-exec` equated sites; TPC-H q18's
//!   `o_orderkey IN (...)` filters `lineitem` through `l_orderkey = o_orderkey`), below it only
//!   the side it moved to. The whole tree is read, not only the path: which joins the path
//!   crosses depends on join order, and a refusal that did would not be a fixed point;
//! - a semi or anti join directly under a distinct (`INTERSECT`, `EXCEPT`) stays for eager
//!   aggregation, which runs the distinct on both of its inputs (K5, TPC-DS q14/q38/q87): it then
//!   probes the distinct keys, fewer than any input the walk would find below.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::runs_on_any_row;
use krishiv_plan::{ExprNode, JoinCondition, JoinKind, LogicalPlan, PlanNode, ResolvedExpr};

use crate::dag;
use crate::estimate::Estimator;
use crate::expr::{AddrSet, Attrs, conjuncts, equality, is_deterministic, references};
use crate::late_payload::shared_nodes;
use crate::stats::Statistics;

/// The target's estimated rows must be below this fraction of the join's current input.
pub(crate) const MAX_KEPT: f64 = 0.5;

/// The most nodes one walk down from a semi join visits.
const MAX_WALK: usize = 64;

/// Moves every movable semi and anti join of `root` (subquery plans included) to the input below
/// it with the fewest estimated rows. The estimates are its own: join ordering's memo is keyed by
/// address, and estimating this pass's candidates into it changed a later ordering's choices.
pub(crate) fn rewrite(
    root: Arc<LogicalPlan>,
    stats: &dyn Statistics,
    propagate: bool,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    // Shared in the input plan; a rebuilt node (a child below it changed) stays shared, so its
    // new address is added as the walk meets it (children first: before any join above it).
    let mut shared = shared_nodes(&root);
    let under_distinct = under_distinct(&root);
    let mut kept: Vec<Arc<LogicalPlan>> = Vec::new();
    let mut est = Estimator::with_propagation(stats, propagate);
    est.plan(&root);
    dag::rewrite_up_traced(root, &mut |original, p| {
        if !Arc::ptr_eq(original, &p) && shared.contains(&Arc::as_ptr(original)) {
            shared.insert(Arc::as_ptr(&p));
            // Kept alive so the address is never reused while the set holds it.
            kept.push(Arc::clone(&p));
        }
        if under_distinct.contains(&Arc::as_ptr(original)) {
            return Ok(p);
        }
        Ok(sink(p, &shared, &mut est))
    })
}

/// The semi and anti joins of `root` directly under a distinct (`eager::distinct_over_semi`),
/// by their address in `root` (subquery plans not entered, as [`shared_nodes`]).
fn under_distinct(root: &Arc<LogicalPlan>) -> AddrSet<LogicalPlan> {
    let mut out = AddrSet::default();
    let mut seen = AddrSet::default();
    let mut stack = vec![Arc::clone(root)];
    while let Some(p) = stack.pop() {
        if !seen.insert(Arc::as_ptr(&p)) {
            continue;
        }
        if let PlanNode::Aggregate { input, .. } = &p.node
            && crate::eager::distinct_over_semi(&p)
        {
            out.insert(Arc::as_ptr(input));
        }
        p.for_each_child(&mut |c| stack.push(Arc::clone(c)));
    }
    out
}

/// One step down from a node: the child the join moves into.
struct Step {
    node: Arc<LogicalPlan>,
    /// Which child (0 left, 1 right).
    child: usize,
}

/// `p` with its semi or anti join moved down, or `p` itself.
fn sink(
    p: Arc<LogicalPlan>,
    shared: &AddrSet<LogicalPlan>,
    est: &mut Estimator<'_>,
) -> Arc<LogicalPlan> {
    let PlanNode::Join {
        left,
        kind: JoinKind::LeftSemi | JoinKind::LeftAnti,
        condition: JoinCondition::On(cond),
        ..
    } = &p.node
    else {
        return p;
    };
    if !is_deterministic(cond) || !runs_on_any_row(cond, true) {
        return p;
    }
    let Some(left_out) = left.resolved_output() else {
        return p;
    };
    let refs = references(cond);
    let needed: Attrs = left_out
        .iter()
        .map(|c| c.id)
        .filter(|id| refs.contains(id))
        .collect();
    if needed.is_empty() {
        return p;
    }
    if matches!(
        &p.node,
        PlanNode::Join {
            kind: JoinKind::LeftSemi,
            ..
        }
    ) && anchored(left, &needed, shared)
    {
        return p;
    }
    let here = est.plan(left);
    if !here.from_statistics {
        return p;
    }
    // Walk down, remembering the path; the best target is the node with the fewest rows.
    let mut path: Vec<Step> = Vec::new();
    let mut at = Arc::clone(left);
    let mut best: Option<(usize, f64)> = None;
    for _ in 0..MAX_WALK {
        if shared.contains(&Arc::as_ptr(&at)) {
            break;
        }
        let Some(child) = next(&at, &needed) else {
            break;
        };
        let Some(below) = child_of(&at, child) else {
            break;
        };
        path.push(Step {
            node: Arc::clone(&at),
            child,
        });
        let e = est.plan(&below);
        if !e.from_statistics {
            break;
        }
        // A target is an input of a join the walk crossed: moving through projections alone
        // changes no row count.
        let crossed = matches!(at.node, PlanNode::Join { .. });
        if crossed && best.is_none_or(|(_, rows)| e.rows < rows) {
            best = Some((path.len(), e.rows));
        }
        at = below;
    }
    let Some((depth, rows)) = best else {
        return p;
    };
    // Strictly fewer: an estimate of no rows on both sides is no reason to move.
    if rows.partial_cmp(&(here.rows * MAX_KEPT)) != Some(std::cmp::Ordering::Less) {
        return p;
    }
    path.truncate(depth);
    // Rebuild bottom up: the semi join over the target, then each node of the path over it.
    let target = match path.last() {
        Some(s) => child_of(&s.node, s.child),
        None => return p,
    };
    let Some(target) = target else {
        return p;
    };
    let mut built = with_left(&p, target);
    for s in path.iter().rev() {
        built = with_child(&s.node, s.child, built);
    }
    built
}

/// Which child of `at` the join may move into: a projection's input when it passes `needed`
/// through as bare columns, the side of an inner or cross join holding `needed`, an outer join's
/// preserved side when it holds them.
fn next(at: &LogicalPlan, needed: &Attrs) -> Option<usize> {
    match &at.node {
        PlanNode::Project { exprs, .. } => {
            let passes = needed.iter().all(|id| {
                exprs.iter().any(|e| {
                    matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == *id)
                })
            });
            (passes && exprs.iter().all(|e| is_deterministic(e))).then_some(0)
        }
        PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } => {
            match condition {
                JoinCondition::On(c) if !is_deterministic(c) => return None,
                JoinCondition::On(_) | JoinCondition::None => {}
                _ => return None,
            }
            let holds = |side: &Arc<LogicalPlan>| {
                side.resolved_output()
                    .is_some_and(|out| needed.iter().all(|id| out.iter().any(|c| c.id == *id)))
            };
            let (to_left, to_right) = match kind {
                JoinKind::Inner | JoinKind::Cross => (true, true),
                JoinKind::LeftOuter => (true, false),
                JoinKind::RightOuter => (false, true),
                _ => (false, false),
            };
            if to_left && holds(left) {
                Some(0)
            } else if to_right && holds(right) {
                Some(1)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether an inner or cross join of the tree under `left` (through what the walk may enter:
/// projections, inner and cross joins on both sides, an outer join's preserved side) equates a
/// column of `needed` with another column (module docs).
fn anchored(left: &Arc<LogicalPlan>, needed: &Attrs, shared: &AddrSet<LogicalPlan>) -> bool {
    let mut stack = vec![Arc::clone(left)];
    let mut seen = 0;
    while let Some(at) = stack.pop() {
        seen += 1;
        if seen > MAX_WALK || shared.contains(&Arc::as_ptr(&at)) {
            continue;
        }
        match &at.node {
            PlanNode::Project { input, .. } => stack.push(Arc::clone(input)),
            PlanNode::Join {
                left,
                right,
                kind,
                condition,
            } => {
                if let (JoinKind::Inner | JoinKind::Cross, JoinCondition::On(c)) = (kind, condition)
                    && equates(c, needed)
                {
                    return true;
                }
                match kind {
                    JoinKind::Inner | JoinKind::Cross => {
                        stack.push(Arc::clone(left));
                        stack.push(Arc::clone(right));
                    }
                    JoinKind::LeftOuter => stack.push(Arc::clone(left)),
                    JoinKind::RightOuter => stack.push(Arc::clone(right)),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    false
}

/// Whether a conjunct of `cond` is an equality of a column in `needed` and one outside it.
fn equates(cond: &Arc<krishiv_plan::Expr>, needed: &Attrs) -> bool {
    conjuncts(cond)
        .iter()
        .any(|c| equality(c).is_some_and(|[a, b]| needed.contains(&a.id) != needed.contains(&b.id)))
}

fn child_of(p: &LogicalPlan, child: usize) -> Option<Arc<LogicalPlan>> {
    match (&p.node, child) {
        (PlanNode::Project { input, .. } | PlanNode::Join { left: input, .. }, 0) => {
            Some(Arc::clone(input))
        }
        (PlanNode::Join { right, .. }, 1) => Some(Arc::clone(right)),
        _ => None,
    }
}

/// `p` (a projection or join) with child `child` replaced.
fn with_child(p: &Arc<LogicalPlan>, child: usize, to: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let mut out = LogicalPlan::clone(p);
    match (&mut out.node, child) {
        (PlanNode::Project { input: slot, .. } | PlanNode::Join { left: slot, .. }, 0)
        | (PlanNode::Join { right: slot, .. }, 1) => *slot = to,
        _ => return Arc::clone(p),
    }
    Arc::new(out)
}

/// `join` over `input` as its left input.
fn with_left(join: &Arc<LogicalPlan>, input: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    with_child(join, 0, input)
}
