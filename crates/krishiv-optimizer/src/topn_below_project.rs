// SPDX-License-Identifier: Apache-2.0
//! `TopNBelowProject`: a small top-N runs below the projection that computes
//! its columns. A view that decodes a file's raw columns (ClickBench's `hits`:
//! `timestamp_seconds(EventTime) AS EventTime`) puts such a projection between
//! `ORDER BY .. LIMIT n` and the scan, which hides the scan from the
//! executor's late fetch and from the top-N's dynamic bound.
//!
//! ```text
//! Limit n(Sort[k](Project[f(a) AS k, g(b) AS x, c](below)))
//!   =>  Project[f(a) AS k, g(b) AS x, c](Limit n(Sort[a](below)))
//! ```
//!
//! # Why the rows are the same
//!
//! `f` is strictly increasing and maps NULL (and only NULL) to NULL, so
//! ordering by `a` and by `f(a)` is the same order with the same ties, in both
//! directions and with either placement of nulls. The projection then
//! computes its items for the `n` rows kept, on the values they had before.
//!
//! # When it applies
//!
//! - a literal `LIMIT` over a global sort, or over a literal `OFFSET` of one,
//!   that together keep at most `krishiv.exec.lateFetch.maxRows` rows: the
//!   top-N now carries the raw columns, which pays when few rows are kept;
//! - `below` is a scan, or filters over one, and at least one item is computed.
//!   Several projections over it (a computed column read twice) move together;
//! - every item is deterministic, holds no subquery or outer reference and
//!   cannot raise: it now runs on fewer rows, so an error of a row that is
//!   not kept would be lost. `timestamp_seconds` of a `BIGINT` column
//!   overflows for large values, so it needs the column's range from the
//!   table's statistics;
//! - every sort key is a column whose item is a column, or a strictly
//!   increasing function of one: a widening integer cast,
//!   `date_from_unix_date`, or `timestamp_seconds` of an integer.
//!
//! The result is a fixed point: no computed projection is left under the sort.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::may_raise;
use krishiv_plan::{
    BoundColumn, Expr, ExprNode, FunctionId, Literal, LogicalPlan, PlanNode, ResolvedExpr, Scan,
    SortOrder,
};
use krishiv_types::DataType;

use crate::expr::{self, AttrMap};
use crate::limit::limit_value;
use crate::stats::Statistics;
use crate::{dag, restrict};

/// What the rule reads besides the plan.
struct Context<'a> {
    stats: Option<&'a dyn Statistics>,
    ansi: bool,
    /// The most rows of a top-N that moves.
    max_rows: u64,
}

/// Moves every small top-N of `root` below the projection under it. Returns
/// `root` itself when nothing moved.
pub(crate) fn rewrite(
    root: Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
    ansi: bool,
    max_rows: u64,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let cx = Context {
        stats,
        ansi,
        max_rows,
    };
    dag::rewrite_up(root, &mut |p| Ok(moved(&p, &cx).unwrap_or(p)))
}

/// `plan` with its top-N below its projection, when the rule applies.
fn moved(plan: &Arc<LogicalPlan>, cx: &Context<'_>) -> Option<Arc<LogicalPlan>> {
    let PlanNode::Limit {
        input: under,
        limit,
    } = &plan.node
    else {
        return None;
    };
    // `LIMIT l OFFSET n` sorts for its first `l + n` rows.
    let (offset, sort, skipped) = match &under.node {
        PlanNode::Offset { input, offset } => (Some(under), input, limit_value(offset)?),
        _ => (None, under, 0),
    };
    let PlanNode::Sort {
        input: sorted,
        order,
        global: true,
    } = &sort.node
    else {
        return None;
    };
    if limit_value(limit)?.checked_add(skipped)? > cx.max_rows {
        return None;
    }
    // The projections under the sort, the topmost first. There are several
    // when a query reads a computed column twice: merging them would compute
    // it twice.
    let mut projects = Vec::new();
    let mut below = sorted;
    while let PlanNode::Project { input, exprs } = &below.node {
        projects.push((below, exprs));
        below = input;
    }
    let scan = scan_below(below)?;
    let mut items = projects.iter().flat_map(|(_, exprs)| exprs.iter());
    if !items.clone().any(|e| bare(e).is_none()) || !items.all(|e| movable(e, scan, cx)) {
        return None;
    }
    // Each projection's outputs that are increasing in a column of its input.
    let sources: Vec<AttrMap<&BoundColumn>> = projects
        .iter()
        .map(|(_, exprs)| {
            exprs
                .iter()
                .filter_map(|e| Some((expr::output_of(e)?.id, increasing_in(e)?)))
                .collect()
        })
        .collect();
    let order = order
        .iter()
        .map(|o| {
            let ExprNode::Resolved(ResolvedExpr::Column(key)) = &o.expr.node else {
                return None;
            };
            let source = sources
                .iter()
                .try_fold(key, |c, by_output| by_output.get(&c.id).copied())?;
            Some(SortOrder {
                expr: expr::column(source),
                direction: o.direction,
                nulls: o.nulls,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let sort = Arc::new(
        LogicalPlan::new(PlanNode::Sort {
            input: Arc::clone(below),
            order,
            global: true,
        })
        .with_origin(sort.origin),
    );
    let kept = match offset {
        Some(offset) => dag::with_input(plan, dag::with_input(offset, sort)),
        None => dag::with_input(plan, sort),
    };
    Some(
        projects
            .iter()
            .rev()
            .fold(kept, |input, (project, _)| dag::with_input(project, input)),
    )
}

/// The scan `plan` reads, through filters only.
fn scan_below(plan: &LogicalPlan) -> Option<&Scan> {
    match &plan.node {
        PlanNode::Scan(scan) => Some(scan),
        PlanNode::Filter { input, .. } => scan_below(input),
        _ => None,
    }
}

/// The column `e` is, an alias looked through.
fn bare(e: &Arc<Expr>) -> Option<&BoundColumn> {
    match &expr::strip_alias(e).node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        _ => None,
    }
}

/// Whether evaluating the item on the kept rows only changes nothing.
fn movable(e: &Arc<Expr>, scan: &Scan, cx: &Context<'_>) -> bool {
    let value = expr::strip_alias(e);
    expr::is_deterministic(value)
        && !expr::has_subquery(value)
        && !expr::has_outer_reference(value)
        && (!may_raise(value, cx.ansi) || seconds_in_range(value, scan, cx))
}

/// Whether `e` is `timestamp_seconds` of a `BIGINT` column of `scan` whose
/// whole range, from the table's statistics, fits a timestamp's microseconds.
fn seconds_in_range(e: &Expr, scan: &Scan, cx: &Context<'_>) -> bool {
    let Some(("timestamp_seconds", [arg])) = call(e) else {
        return false;
    };
    let ExprNode::Resolved(ResolvedExpr::Column(c)) = &arg.node else {
        return false;
    };
    // The statistics are keyed by name, so the name must be this column's only.
    let mut named = scan.output.iter().filter(|o| o.name == c.name);
    if named.next().is_none_or(|o| o.id != c.id) || named.next().is_some() {
        return false;
    }
    let Some(table) = cx.stats.and_then(|s| s.table(scan)) else {
        return false;
    };
    let fits = |bound: &Option<Literal>| matches!(bound, Some(Literal::Long(v)) if v.checked_mul(1_000_000).is_some());
    table
        .columns
        .get(&c.name)
        .is_some_and(|s| fits(&s.min) && fits(&s.max))
}

/// The name and arguments of a built-in function call.
fn call(e: &Expr) -> Option<(&str, &[Arc<Expr>])> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => match &f.id {
            FunctionId::Registry { name, .. } => Some((name.as_str(), f.args.as_slice())),
            _ => None,
        },
        _ => None,
    }
}

/// The column the item is a strictly increasing function of, NULL exactly
/// where the column is NULL.
fn increasing_in(e: &Arc<Expr>) -> Option<&BoundColumn> {
    let value = expr::strip_alias(e);
    let inner = match call(value) {
        Some(("timestamp_seconds" | "date_from_unix_date", [arg]))
            if matches!(
                expr::data_type(arg),
                Some(DataType::Byte | DataType::Short | DataType::Integer | DataType::Long)
            ) =>
        {
            arg
        }
        Some(_) => return None,
        None => value,
    };
    widened(inner)
}

/// The column under widening integer casts only.
fn widened(e: &Arc<Expr>) -> Option<&BoundColumn> {
    if !restrict::cannot_raise(e) {
        return None;
    }
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        ExprNode::Cast { expr, .. } => widened(expr),
        _ => None,
    }
}
