// SPDX-License-Identifier: Apache-2.0
//! The order a cached plan's rows are in, as Spark's logical `outputOrdering` reports it on
//! `InMemoryRelation` in `EXPLAIN FORMATTED`.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Cte, CteRef, Expr, ExprNode, LogicalPlan, NullOrdering, PlanNode,
    ResolvedExpr, SortDirection, SortOrder,
};

/// The keys `plan`'s rows are sorted by, most significant first, over its output attributes.
///
/// A sort or a range starts an ordering. Filters, aliases, offsets and CTE references keep it, and a
/// projection keeps it up to the first key it cannot express (Spark 4.2.0). Every other operator
/// has none.
pub(crate) fn output_ordering(plan: &LogicalPlan) -> Vec<SortOrder> {
    ordering(plan, &mut Vec::new())
}

fn ordering<'a>(mut plan: &'a LogicalPlan, ctes: &mut Vec<&'a Cte>) -> Vec<SortOrder> {
    // The projections above the node that orders the rows, outermost first.
    let mut projections = Vec::new();
    let mut keys = loop {
        match &plan.node {
            PlanNode::Filter { input, .. }
            | PlanNode::SubqueryAlias { input, .. }
            | PlanNode::Offset { input, .. } => plan = input,
            PlanNode::Project { input, exprs } => {
                projections.push(exprs);
                plan = input;
            }
            PlanNode::WithCte {
                input,
                ctes: defined,
            } => {
                ctes.extend(defined);
                plan = input;
            }
            PlanNode::CteRef(reference) => break referenced(reference, ctes),
            PlanNode::Sort { order, .. } => {
                break order
                    .iter()
                    .filter(|k| !constant(&k.expr))
                    .cloned()
                    .collect();
            }
            PlanNode::Range { step, output, .. } => break vec![range_key(*step, output)],
            _ => break Vec::new(),
        }
    };
    for exprs in projections.into_iter().rev() {
        keys = projected(keys, exprs);
    }
    keys
}

/// The ordering of the definition a CTE reference reads, over the reference's attributes.
fn referenced(reference: &CteRef, ctes: &[&Cte]) -> Vec<SortOrder> {
    let Some(at) = ctes.iter().rposition(|c| {
        c.name == reference.name
            && c.plan
                .resolved_output()
                .is_some_and(|o| o.iter().map(|c| c.id).eq(reference.source.iter().copied()))
    }) else {
        return Vec::new();
    };
    // A definition sees the definitions before it only.
    let keys = ordering(&ctes[at].plan, &mut ctes[..at].to_vec());
    let renamed = |id: AttrId| {
        let at = reference.source.iter().position(|s| *s == id)?;
        reference.output.get(at)
    };
    keys.into_iter()
        .map_while(|key| {
            let expr = Arc::clone(&key.expr).transform_up(&mut |e| {
                Ok::<_, Infallible>(match column_of(&e).and_then(|c| renamed(c.id)) {
                    Some(to) => column(to),
                    None => e,
                })
            });
            Some(SortOrder {
                expr: expr.ok()?,
                ..key
            })
        })
        .collect()
}

/// `keys` over the output of a projection of `exprs`, cut at the first key it does not produce.
/// An expression the projection renames reads as its last alias, also when it is kept as well.
fn projected(keys: Vec<SortOrder>, exprs: &[Arc<Expr>]) -> Vec<SortOrder> {
    let kept: HashSet<AttrId> = exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::Alias { output: c, .. }) => {
                Some(c.id)
            }
            _ => None,
        })
        .collect();
    keys.into_iter()
        .map_while(|key| {
            let expr = renamed(&key.expr, exprs);
            let mut produced = true;
            for_each_column(&expr, &mut |c| produced &= kept.contains(&c.id));
            produced.then_some(SortOrder { expr, ..key })
        })
        .collect()
}

/// `expr` with each part the projection names by an alias read through that alias.
fn renamed(expr: &Arc<Expr>, exprs: &[Arc<Expr>]) -> Arc<Expr> {
    let wanted = unplaced(expr);
    let alias = exprs.iter().rev().find_map(|e| match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr: of, output }) if unplaced(of) == wanted => {
            Some(output)
        }
        _ => None,
    });
    if let Some(output) = alias {
        return column(output);
    }
    Arc::clone(expr)
        .map_children(|child| Ok::<_, Infallible>(renamed(&child, exprs)))
        .unwrap_or_else(|never| match never {})
}

/// `expr` without where it was written, which `==` compares too.
fn unplaced(expr: &Arc<Expr>) -> Arc<Expr> {
    Arc::clone(expr)
        .transform_up(&mut |e| Ok::<_, Infallible>(Arc::new(Expr::new(e.node.clone()))))
        .unwrap_or_else(|never| match never {})
}

fn range_key(step: i64, output: &BoundColumn) -> SortOrder {
    let (direction, nulls) = if step > 0 {
        (SortDirection::Ascending, NullOrdering::NullsFirst)
    } else {
        (SortDirection::Descending, NullOrdering::NullsLast)
    };
    SortOrder {
        expr: column(output),
        direction,
        nulls,
    }
}

fn column(of: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        of.clone(),
    ))))
}

fn column_of(expr: &Expr) -> Option<&BoundColumn> {
    match &expr.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        _ => None,
    }
}

fn for_each_column(expr: &Expr, f: &mut impl FnMut(&BoundColumn)) {
    if let Some(c) = column_of(expr) {
        f(c);
    }
    expr.for_each_child(&mut |child| for_each_column(child, f));
}

/// Whether a sort key has one value for every row, which Spark's optimizer removes.
fn constant(expr: &Expr) -> bool {
    match &expr.node {
        ExprNode::Literal(_) => true,
        ExprNode::Resolved(ResolvedExpr::Function(f)) if !f.deterministic => false,
        ExprNode::Resolved(ResolvedExpr::Column(_) | ResolvedExpr::OuterColumn(_))
        | ExprNode::Subquery { .. } => false,
        _ => {
            let (mut children, mut all) = (0, true);
            expr.for_each_child(&mut |child| {
                children += 1;
                all &= constant(child);
            });
            children > 0 && all
        }
    }
}
