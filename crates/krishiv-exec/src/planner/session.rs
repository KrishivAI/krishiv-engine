// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY session_window(..)` of a stream: the input that the session operator reads.
//!
//! The analyzer writes a session window as three window functions over the rows in time order: the latest end before
//! a row, the number of its session, and the first start and last end of that session. That is right for all rows at
//! once and wrong for one batch of a stream. The operator merges the windows itself, so its input is each row with
//! its own window `[t, t + gap)`: [`Planner::own_windows`] replaces each step by a projection that keeps the step's
//! columns (and their attributes), computed from the row alone.
//!
//! The optimizer pushes a filter on the session (`HAVING session_window.start > ..`) down to the last step. There it
//! would now read the row's own window, so it is taken out and planned above the operator ([`SessionInput::above`]).
//!
//! An input of another shape is left alone: the aggregate then refuses the window functions it finds.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Expr, ExprNode, Literal, LogicalPlan, PlanNode, ResolvedExpr,
    ResolvedFunction, SortOrder, conjuncts,
};

use super::build::{Planner, internal, unsupported};
use crate::error::Result;

/// The input of an aggregate by session, each row with its own window.
#[derive(Debug)]
pub(super) struct SessionInput {
    /// The rewritten input.
    pub(super) input: Arc<LogicalPlan>,
    /// The columns of the last step: the session's start and end.
    start: AttrId,
    end: AttrId,
    /// Every column above the last step that reads one of those two, as an expression over them.
    reads: HashMap<AttrId, Arc<Expr>>,
    /// The filters on the session, over `start` and `end`.
    filters: Vec<Arc<Expr>>,
}

/// The steps the analyzer writes, by the columns that join them.
struct Steps<'a> {
    /// The projections and filters over the last step, the top one first.
    above: Vec<&'a Arc<LogicalPlan>>,
    /// From the last step to the first, with everything between them.
    chain: Vec<&'a Arc<LogicalPlan>>,
    start: AttrId,
    end: AttrId,
}

/// A step's expression: the column it makes, its function and that function's only argument.
struct Step<'a> {
    output: &'a BoundColumn,
    function: &'a str,
    arg: &'a Arc<Expr>,
}

fn step(e: &Expr) -> Option<Step<'_>> {
    let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) = &e.node else {
        return None;
    };
    let ExprNode::Window(window) = &expr.node else {
        return None;
    };
    let f = function(&window.function)?;
    let [arg] = f.args.as_slice() else {
        return None;
    };
    Some(Step {
        output,
        function: f.id.name(),
        arg,
    })
}

fn function(e: &Expr) -> Option<&ResolvedFunction> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(f),
        _ => None,
    }
}

/// The attribute of `e` when it is the column the analyzer named `name` (with `_` after it where the query has that
/// name too). The window functions of a query that numbers its sessions itself, maybe by another rule, read others.
fn named_attr(e: &Expr, name: &str) -> Option<AttrId> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            let rest = c.name.strip_prefix(name)?;
            rest.bytes().all(|b| b == b'_').then_some(c.id)
        }
        _ => None,
    }
}

/// The attribute of `e` when it is a plain column.
fn attr(e: &Expr) -> Option<AttrId> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    }
}

/// `e` under its aliases.
fn unaliased(mut e: &Arc<Expr>) -> &Arc<Expr> {
    while let ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) = &e.node {
        e = expr;
    }
    e
}

/// The next window below `at`, through projections and filters, which go to `passed`.
fn next_window<'a>(
    mut at: &'a Arc<LogicalPlan>,
    passed: &mut Vec<&'a Arc<LogicalPlan>>,
) -> Option<&'a Arc<LogicalPlan>> {
    loop {
        match &at.node {
            PlanNode::Window { .. } => return Some(at),
            PlanNode::Project { input, .. } | PlanNode::Filter { input, .. } => {
                passed.push(at);
                at = input;
            }
            _ => return None,
        }
    }
}

/// The attribute that `id` names below the projections `passed` (the top one first), where they only rename it.
fn renamed_from(mut id: AttrId, passed: &[&Arc<LogicalPlan>]) -> AttrId {
    for p in passed {
        let PlanNode::Project { exprs, .. } = &p.node else {
            continue;
        };
        let source = exprs.iter().find_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) if output.id == id => {
                attr(unaliased(expr))
            }
            _ => None,
        });
        id = source.unwrap_or(id);
    }
    id
}

/// The input, the calls, the partition keys and the order of a window step.
type WindowParts<'a> = (
    &'a Arc<LogicalPlan>,
    &'a [Arc<Expr>],
    &'a [Arc<Expr>],
    &'a [SortOrder],
);

/// The parts of a window step.
fn window_of(p: &LogicalPlan) -> Option<WindowParts<'_>> {
    match &p.node {
        PlanNode::Window {
            input,
            exprs,
            partition_by,
            order_by,
        } => Some((input, exprs, partition_by, order_by)),
        _ => None,
    }
}

/// The session steps of `input`, if it has exactly the analyzer's (`time_window.rs`, `session_input`).
fn steps(input: &Arc<LogicalPlan>) -> Option<Steps<'_>> {
    let mut above = Vec::new();
    let last = next_window(input, &mut above)?;
    let mut chain = vec![last];
    // The session's range: `min(start)`, `max(end)` over the session number.
    let (below, exprs, by, order) = window_of(last)?;
    let [a, b] = exprs else { return None };
    let (a, b) = (step(a)?, step(b)?);
    let (min, max) = match (a.function, b.function) {
        ("min", "max") => (a, b),
        ("max", "min") => (b, a),
        _ => return None,
    };
    let number = attr(by.last()?)?;
    let (own_start, own_end) = (
        named_attr(min.arg, "__sw_start")?,
        named_attr(max.arg, "__sw_end")?,
    );
    if !order.is_empty() {
        return None;
    }
    // The session number: a running sum in the order of the starts.
    let second = next_window(below, &mut chain)?;
    let number = renamed_from(number, &chain[1..]);
    chain.push(second);
    let (below, exprs, _, order) = window_of(second)?;
    let ([sum], [by_start]) = (exprs, order) else {
        return None;
    };
    let sum = step(sum)?;
    if sum.function != "sum" || sum.output.id != number || attr(&by_start.expr)? != own_start {
        return None;
    }
    // The latest end of the rows before.
    let first = next_window(below, &mut chain)?;
    chain.push(first);
    let (_, exprs, _, order) = window_of(first)?;
    let ([before], [by_start]) = (exprs, order) else {
        return None;
    };
    let before = step(before)?;
    if before.function != "max"
        || attr(before.arg)? != own_end
        || attr(&by_start.expr)? != own_start
    {
        return None;
    }
    Some(Steps {
        above,
        chain,
        start: min.output.id,
        end: max.output.id,
    })
}

/// `p` over `input` in place of its own input.
fn over(p: &LogicalPlan, input: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>> {
    let node = match &p.node {
        PlanNode::Project { exprs, .. } => PlanNode::Project {
            input,
            exprs: exprs.clone(),
        },
        PlanNode::Filter { predicate, .. } => PlanNode::Filter {
            input,
            predicate: Arc::clone(predicate),
        },
        // A step: the input's columns and the step's own, from the row alone.
        PlanNode::Window { exprs, .. } => {
            let columns = input
                .resolved_output()
                .ok_or_else(|| internal("a session step over an unresolved relation"))?;
            let mut items: Vec<Arc<Expr>> = columns.into_iter().map(column).collect();
            for e in exprs {
                let step = step(e).ok_or_else(|| internal("a session step without its call"))?;
                let value = match step.function {
                    // One row is one session.
                    "sum" => Arc::new(Expr::literal(Literal::Long(1))),
                    _ => Arc::clone(step.arg),
                };
                items.push(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Alias {
                        expr: value,
                        output: step.output.clone(),
                    },
                ))));
            }
            PlanNode::Project {
                input,
                exprs: items,
            }
        }
        _ => return Err(internal("another relation between the session steps")),
    };
    Ok(Arc::new(LogicalPlan::new(node)))
}

fn column(c: BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(c))))
}

/// Whether `e` reads a column of `reads`.
fn reads_any(e: &Expr, reads: &HashMap<AttrId, Arc<Expr>>) -> bool {
    let mut pending = vec![e];
    while let Some(e) = pending.pop() {
        if attr(e).is_some_and(|id| reads.contains_key(&id)) {
            return true;
        }
        e.for_each_child(&mut |c| pending.push(&**c));
    }
    false
}

/// `e` with every column of `with` replaced.
fn substitute(e: &Arc<Expr>, with: &HashMap<AttrId, Arc<Expr>>) -> Result<Arc<Expr>> {
    Arc::clone(e).transform_up(&mut |x: Arc<Expr>| {
        Ok(match attr(&x).and_then(|id| with.get(&id)) {
            Some(value) => Arc::clone(value),
            None => x,
        })
    })
}

impl Planner<'_> {
    /// The input of an aggregate with the session steps of a stream replaced by each row's own window; `None` when
    /// `input` reads no stream or has no session steps.
    pub(super) fn own_windows(&self, input: &Arc<LogicalPlan>) -> Result<Option<SessionInput>> {
        let Some(steps) = steps(input) else {
            return Ok(None);
        };
        let Some((source, ..)) = steps.chain.last().and_then(|p| window_of(p)) else {
            return Ok(None);
        };
        if !self.streams(source) {
            return Ok(None);
        }
        let mut plan = Arc::clone(source);
        for p in steps.chain.iter().rev() {
            plan = over(p, plan)?;
        }
        let mut reads = HashMap::new();
        for c in plan.resolved_output().unwrap_or_default() {
            if c.id == steps.start || c.id == steps.end {
                reads.insert(c.id, column(c));
            }
        }
        let mut filters = Vec::new();
        for p in steps.above.iter().rev() {
            if let PlanNode::Filter { predicate, .. } = &p.node
                && reads_any(predicate, &reads)
            {
                for e in conjuncts(predicate) {
                    let e = Arc::new(e.clone());
                    if reads_any(&e, &reads) {
                        filters.push(substitute(&e, &reads)?);
                    } else {
                        plan = Arc::new(LogicalPlan::new(PlanNode::Filter {
                            input: plan,
                            predicate: e,
                        }));
                    }
                }
                continue;
            }
            if let PlanNode::Project { exprs, .. } = &p.node {
                let mut made = Vec::new();
                for e in exprs {
                    if let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) = &e.node
                        && reads_any(expr, &reads)
                    {
                        made.push((output.id, substitute(expr, &reads)?));
                    }
                }
                reads.extend(made);
            }
            plan = over(p, plan)?;
        }
        Ok(Some(SessionInput {
            input: plan,
            start: steps.start,
            end: steps.end,
            reads,
            filters,
        }))
    }
}

impl SessionInput {
    /// Whether `e`, over the aggregate's input, reads the session.
    pub(super) fn read_by(&self, e: &Expr) -> bool {
        reads_any(e, &self.reads)
    }

    /// Which of the grouping `keys` is the session.
    ///
    /// # Errors
    /// No key or several read the session, or the one that does is not the window itself.
    pub(super) fn key(&self, keys: &[Arc<Expr>]) -> Result<usize> {
        let mut found = (keys.iter().enumerate()).filter(|(_, key)| self.read_by(key));
        if let (Some((at, key)), None) = (found.next(), found.next())
            && self.is_window(key)?
        {
            return Ok(at);
        }
        Err(unsupported(
            "a streaming aggregate by a value computed from its session window",
        ))
    }

    /// Whether `key` is `named_struct('start', start, 'end', end)`.
    fn is_window(&self, key: &Arc<Expr>) -> Result<bool> {
        let value = substitute(key, &self.reads)?;
        let Some(f) = function(unaliased(&value)) else {
            return Ok(false);
        };
        let named = |e: &Expr, name: &str| matches!(&e.node, ExprNode::Literal(Literal::String(s)) if s == name);
        Ok(match f.args.as_slice() {
            [a, start, b, end] => {
                f.id.name() == "named_struct"
                    && named(a, "start")
                    && named(b, "end")
                    && attr(unaliased(start)) == Some(self.start)
                    && attr(unaliased(end)) == Some(self.end)
            }
            _ => false,
        })
    }

    /// The filters on the session, over the aggregate's output: `session` is its session column, `columns` are all.
    ///
    /// # Errors
    /// A filter also reads a column that the aggregate does not output.
    pub(super) fn above(
        &self,
        session: &BoundColumn,
        columns: &[AttrId],
    ) -> Result<Vec<Arc<Expr>>> {
        let field = |id: AttrId, ordinal: usize, name: &str| {
            let Some(ExprNode::Resolved(ResolvedExpr::Column(of))) =
                self.reads.get(&id).map(|e| &e.node)
            else {
                return Err(internal("a session without its range"));
            };
            Ok((
                id,
                Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
                    base: column(session.clone()),
                    ordinal,
                    name: name.to_owned(),
                    data_type: of.data_type.clone(),
                    nullable: of.nullable,
                }))),
            ))
        };
        let range = [field(self.start, 0, "start")?, field(self.end, 1, "end")?];
        let range: HashMap<AttrId, Arc<Expr>> = range.into_iter().collect();
        let mut out = Vec::with_capacity(self.filters.len());
        for filter in &self.filters {
            let filter = substitute(filter, &range)?;
            let mut pending = vec![&*filter];
            while let Some(e) = pending.pop() {
                if attr(e).is_some_and(|id| !columns.contains(&id)) {
                    return Err(unsupported(
                        "a filter on a session window and a column that is no grouping key",
                    ));
                }
                e.for_each_child(&mut |c| pending.push(&**c));
            }
            out.push(filter);
        }
        Ok(out)
    }
}
