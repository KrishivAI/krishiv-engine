// SPDX-License-Identifier: Apache-2.0
//! Which window calls of one node are the same call when their columns name DataFrames (`df["ts"]`).
//!
//! Spark compares the calls after it resolved their columns, so `df["ts"]` and `df.filter(..)["ts"]` are one window
//! and the two sides of a join are two. The rewrite runs before columns are resolved. It compares the calls without
//! their DataFrames ([`key`]), and [`kept_call`] then checks what the DataFrames are. The rules are those of a run
//! of Spark 4.2.0 over Connect on 2027-01-02.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::{CannotResolveDataframeColumn, LegacyErrorTemp1039};
use krishiv_types::equals_ignore_case;

use super::super::AnalysisError;
use super::is_window_call;
use crate::{
    ColumnNamesOp, ColumnRef, Expr, ExprNode, JoinCondition, JoinKind, LogicalPlan, Plan, PlanId,
    PlanNode,
};

/// The structural identity of an expression, without origins and without the DataFrames its columns name.
pub(super) fn key(
    e: &Arc<Expr>,
    origin: crate::Origin,
) -> Result<crate::StructuralHash, AnalysisError> {
    let plain = Arc::clone(e).transform_up(&mut |x: Arc<Expr>| {
        Ok::<_, Infallible>(match &x.node {
            ExprNode::Column(c) if c.plan_id.is_some() => {
                let mut c = c.clone();
                c.plan_id = None;
                Arc::new(Expr::new(ExprNode::Column(c)).with_origin(x.origin))
            }
            _ => x,
        })
    });
    let plain = plain.unwrap_or_else(|never| match never {});
    let plan = LogicalPlan::new(PlanNode::OneRowRelation).project(vec![(*plain).clone()]);
    Plan::try_new(plan)
        .map(|p| p.structural_hash())
        .map_err(|err| AnalysisError::new(err, origin))
}

/// The call to read the window from, of the calls in `found` with the key `wkey`. They must all read the same
/// columns of `base`. It is the one over the outermost DataFrame: the analyzer resolves its columns, which shows
/// that each name is there once.
pub(super) fn kept_call(
    base: &Arc<LogicalPlan>,
    found: &[Arc<Expr>],
    wkey: crate::StructuralHash,
    origin: crate::Origin,
) -> Result<Option<Arc<Expr>>, AnalysisError> {
    let mut kept: Option<&Arc<Expr>> = None;
    for call in found {
        if !is_window_call(call) || key(call, origin)? != wkey {
            continue;
        }
        kept = Some(match kept {
            Some(first) if !kept_over(base, first, call, origin)? => call,
            Some(first) => first,
            None => call,
        });
    }
    Ok(kept.cloned())
}

/// Whether `a` stays the kept call beside `b`, which reads the same columns; `false` when `b` takes its place.
fn kept_over(
    base: &Arc<LogicalPlan>,
    a: &Arc<Expr>,
    b: &Arc<Expr>,
    origin: crate::Origin,
) -> Result<bool, AnalysisError> {
    let (mut of_a, mut of_b) = (Vec::new(), Vec::new());
    columns(a, &mut of_a);
    columns(b, &mut of_b);
    let mut stays = None;
    for (&(x, _), &(y, at)) in of_a.iter().zip(&of_b) {
        if x.plan_id == y.plan_id {
            continue;
        }
        let x_stays = outer(base, x, y, at, origin)?;
        if stays.is_some_and(|s| s != x_stays) {
            return Err(several(origin));
        }
        stays = Some(x_stays);
    }
    Ok(stays.unwrap_or(true))
}

/// The column references of `e`, in the order written.
fn columns<'a>(e: &'a Arc<Expr>, out: &mut Vec<(&'a ColumnRef, crate::Origin)>) {
    if let ExprNode::Column(c) = &e.node {
        out.push((c, e.origin));
    }
    e.for_each_child(&mut |c| columns(c, out));
}

/// `x` and `y` have one name and two DataFrames: whether `x`'s is the outer one. They must be the same column.
fn outer(
    base: &Arc<LogicalPlan>,
    x: &ColumnRef,
    y: &ColumnRef,
    at: crate::Origin,
    origin: crate::Origin,
) -> Result<bool, AnalysisError> {
    let unresolved = |c: &ColumnRef| {
        let at = match (at.plan_id, c.plan_id) {
            (None, Some(id)) => at.with_plan_id(id),
            _ => at,
        };
        let name = format!("\"{}\"", c.name.join("."));
        AnalysisError::new(CannotResolveDataframeColumn { name }, at)
    };
    // A name without a DataFrame is a column of the node's input.
    let relation = |c: &ColumnRef| match c.plan_id {
        Some(id) => carrier(base, id).ok_or_else(|| unresolved(c)),
        None => Ok(base),
    };
    let (of_x, of_y) = (relation(x)?, relation(y)?);
    for (top, inner, x_is_outer) in [(of_x, y, true), (of_y, x, false)] {
        let Some(id) = inner.plan_id else { continue };
        if carrier(top, id).is_none() {
            continue;
        }
        return match reach(top, id, name_of(inner), &mut HashMap::new()) {
            Reach::Same => Ok(x_is_outer),
            Reach::Other => Err(several(origin)),
            Reach::Gone => Err(unresolved(inner)),
        };
    }
    // Neither holds the other: two columns, if both are there.
    for c in [x, y] {
        if let Some(id) = c.plan_id
            && reach(base, id, name_of(c), &mut HashMap::new()) == Reach::Gone
        {
            return Err(unresolved(c));
        }
    }
    Err(several(origin))
}

fn several(origin: crate::Origin) -> AnalysisError {
    AnalysisError::new(LegacyErrorTemp1039 {}, origin)
}

fn name_of(c: &ColumnRef) -> &str {
    c.name.first().map_or("", String::as_str)
}

/// The relation in `p` that is the DataFrame `id`.
fn carrier(p: &Arc<LogicalPlan>, id: PlanId) -> Option<&Arc<LogicalPlan>> {
    let mut seen = HashSet::new();
    let mut stack = vec![p];
    while let Some(p) = stack.pop() {
        if p.origin.plan_id == Some(id) {
            return Some(p);
        }
        if seen.insert(Arc::as_ptr(p)) {
            p.for_each_child(&mut |c| stack.push(c));
        }
    }
    None
}

/// How a column of a relation below shows in a relation's output.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// The same column, under its name.
    Same,
    /// It is there, but Spark tells it from the output column of that name: an aliased relation's column, or
    /// the key of a `USING` join's other side.
    Other,
    /// Not there.
    Gone,
}

/// How the column `name` of the DataFrame `id` shows in the output of `p`. `done` holds the relations seen: a plan
/// may share them.
fn reach(
    p: &Arc<LogicalPlan>,
    id: PlanId,
    name: &str,
    done: &mut HashMap<*const LogicalPlan, Reach>,
) -> Reach {
    if p.origin.plan_id == Some(id) {
        return Reach::Same;
    }
    if let Some(r) = done.get(&Arc::as_ptr(p)) {
        return *r;
    }
    let is_name = |n: &String| equals_ignore_case(n, name);
    let r = match &p.node {
        // From Spark 4.0 a union's inputs are out of reach of a DataFrame reference.
        PlanNode::Union { .. } | PlanNode::SetOp { .. } => Reach::Gone,
        PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } => {
            let using = matches!(condition, JoinCondition::Using(keys) if keys.iter().any(is_name));
            let side = |r, merged_away| match r {
                Reach::Same if using && merged_away => Reach::Other,
                r => r,
            };
            let full = matches!(kind, JoinKind::FullOuter);
            let from_right = matches!(kind, JoinKind::RightOuter);
            let l = side(reach(left, id, name, done), full || from_right);
            if l != Reach::Gone || matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
                l
            } else {
                side(reach(right, id, name, done), full || !from_right)
            }
        }
        PlanNode::SubqueryAlias { input, .. } => match reach(input, id, name, done) {
            Reach::Same => Reach::Other,
            r => r,
        },
        PlanNode::Project { input, exprs }
        | PlanNode::Aggregate {
            input,
            aggregates: exprs,
            ..
        } => {
            let below = reach(input, id, name, done);
            // An alias makes a new column. A qualified name or star may mean another side of a join, or a field.
            let shown = |e: &Arc<Expr>| match &e.node {
                ExprNode::Star(s)
                    if s.except.iter().flatten().any(is_name)
                        || s.replace.iter().any(|(n, _)| is_name(n)) =>
                {
                    Reach::Gone
                }
                ExprNode::Star(s) if s.plan_id == Some(id) => below,
                ExprNode::Star(s)
                    if s.qualifier.is_empty()
                        && s.plan_id.is_none()
                        && s.regex.is_none()
                        && s.position.is_none() =>
                {
                    below
                }
                ExprNode::Star(_) => Reach::Other,
                ExprNode::Column(c) if !c.name.last().is_some_and(is_name) => Reach::Gone,
                ExprNode::Column(c) if c.name.len() > 1 => Reach::Other,
                ExprNode::Column(c) if reads(input, c, id) => below,
                _ => Reach::Gone,
            };
            let mut shown = exprs.iter().map(shown);
            match below {
                Reach::Gone => Reach::Gone,
                _ => shown.find(|r| *r != Reach::Gone).unwrap_or(Reach::Gone),
            }
        }
        PlanNode::Unpivot { .. } => Reach::Gone,
        PlanNode::WithColumns { columns, .. } if columns.iter().any(|(n, _)| is_name(n)) => {
            Reach::Gone
        }
        PlanNode::ColumnNames { op, .. } if drops(op, name) => Reach::Gone,
        _ => {
            let mut kids = Vec::new();
            p.for_each_child(&mut |c| kids.push(c));
            let mut reached = kids.into_iter().map(|c| reach(c, id, name, done));
            reached.find(|r| *r != Reach::Gone).unwrap_or(Reach::Gone)
        }
    };
    done.insert(Arc::as_ptr(p), r);
    r
}

/// Whether the select item `c` over `input` is the column of that name of the DataFrame `id`.
fn reads(input: &Arc<LogicalPlan>, c: &ColumnRef, id: PlanId) -> bool {
    let Some(of) = c.plan_id.filter(|of| *of != id) else {
        return true;
    };
    let holds = |top: PlanId, below: PlanId| {
        carrier(input, top)
            .is_some_and(|top| reach(top, below, name_of(c), &mut HashMap::new()) == Reach::Same)
    };
    holds(of, id) || holds(id, of)
}

/// Whether the operation leaves out or renames the column `name`.
fn drops(op: &ColumnNamesOp, name: &str) -> bool {
    match op {
        ColumnNamesOp::ToDf(_) => true,
        ColumnNamesOp::Rename(pairs) => pairs.iter().any(|(old, _)| equals_ignore_case(old, name)),
        ColumnNamesOp::Drop { names, columns } => names
            .iter()
            .chain(columns)
            .any(|n| equals_ignore_case(n, name)),
        _ => false,
    }
}
