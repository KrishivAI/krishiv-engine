// SPDX-License-Identifier: Apache-2.0
//! Projection rules: adjacent projections collapse into one (also into an
//! aggregate below), and a projection that passes its input through
//! unchanged disappears, as does an alias that renames nothing.

use crate::expr::AddrSet;
use crate::expr::AttrMap;
use std::sync::Arc;

use krishiv_plan::{Expr, ExprNode, Grouping, LogicalPlan, PlanNode, ResolvedExpr};

use crate::expr::{has_subquery, is_deterministic, references, strip_alias, substitute};

/// The rule at a `SubqueryAlias` that renames nothing: the analyzer has
/// resolved every name, so it is gone (Spark's `EliminateSubqueryAliases`).
pub(crate) fn remove_alias(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    match &node.node {
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => Arc::clone(input),
        _ => node,
    }
}

/// The rule at a `Project`.
pub(crate) fn collapse(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let PlanNode::Project { input, exprs } = &node.node else {
        return node;
    };
    if let Some(out) = input.resolved_output()
        && exprs.len() == out.len()
        && exprs
            .iter()
            .zip(&out)
            .all(|(e, c)| matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Column(x)) if x == c))
    {
        return Arc::clone(input);
    }
    let rebuilt = match &input.node {
        PlanNode::Project {
            input: below,
            exprs: inner,
        } => inline(exprs, inner, false).map(|exprs| PlanNode::Project {
            input: Arc::clone(below),
            exprs,
        }),
        PlanNode::Aggregate {
            input: below,
            grouping: grouping @ Grouping::GroupBy(_),
            aggregates,
            unsorted_map_keys_from,
        } => inline(exprs, aggregates, true).map(|aggregates| PlanNode::Aggregate {
            input: Arc::clone(below),
            grouping: grouping.clone(),
            aggregates,
            unsorted_map_keys_from: *unsorted_map_keys_from,
        }),
        _ => None,
    };
    match rebuilt {
        Some(n) => Arc::new(LogicalPlan {
            node: n,
            origin: node.origin,
        }),
        None => node,
    }
}

/// `outer` with the aliases of `inner` inlined, when that evaluates nothing
/// more often than before: every inlined producer is deterministic and is
/// either cheap or used once. A subquery that reads an inlined alias, and
/// (into an aggregate) any subquery, blocks it, as does (into an aggregate)
/// an outer item holding a `FinalizeState` (F-C2b: it stands only in a
/// `Project`, and folding the `Project` would make it an aggregate item).
fn inline(outer: &[Arc<Expr>], inner: &[Arc<Expr>], aggregate: bool) -> Option<Vec<Arc<Expr>>> {
    if aggregate
        && outer
            .iter()
            .any(|e| krishiv_plan::contains_finalize_state(e))
    {
        return None;
    }
    let producers: AttrMap<Arc<Expr>> = inner
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
                Some((output.id, Arc::clone(strip_alias(e))))
            }
            _ => None,
        })
        .collect();
    let mut uses: AttrMap<usize> = AttrMap::default();
    let mut seen = AddrSet::default();
    for e in outer {
        let hits = references(e).iter().any(|id| producers.contains_key(id));
        if has_subquery(e) && (hits || aggregate) {
            return None;
        }
        count_uses(e, &mut uses, &mut seen);
    }
    for (id, n) in &uses {
        if let Some(p) = producers.get(id) {
            let cheap = matches!(
                p.node,
                ExprNode::Literal(_) | ExprNode::Resolved(ResolvedExpr::Column(_))
            );
            if !is_deterministic(p) || (!cheap && *n > 1) {
                return None;
            }
        }
    }
    Some(
        outer
            .iter()
            .map(|e| match &e.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) => match producers.get(&c.id) {
                    Some(p) => Arc::new(Expr {
                        node: ExprNode::Resolved(ResolvedExpr::Alias {
                            expr: Arc::clone(p),
                            output: c.clone(),
                        }),
                        origin: e.origin,
                    }),
                    None => Arc::clone(e),
                },
                _ => substitute(e, &producers),
            })
            .collect(),
    )
}

/// Adds to `uses` how often each column is read by `e`. A subexpression
/// shared through `Arc` is walked once; its columns then count as read
/// twice.
fn count_uses(e: &Arc<Expr>, uses: &mut AttrMap<usize>, seen: &mut AddrSet<Expr>) {
    let mut stack = vec![e];
    while let Some(x) = stack.pop() {
        if !seen.insert(Arc::as_ptr(x)) {
            for id in references(x) {
                *uses.entry(id).or_default() += 2;
            }
            continue;
        }
        if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &x.node {
            *uses.entry(c.id).or_default() += 1;
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use krishiv_plan::{
        AttrId, BoundColumn, Expr, ExprNode, FunctionId, FunctionKind, Grouping, LogicalPlan,
        PlanNode, ReadSource, ResolvedExpr, ResolvedFunction, Scan,
    };
    use krishiv_types::DataType;

    use super::collapse;
    use crate::expr::column;

    fn long(id: u64, name: &str) -> BoundColumn {
        BoundColumn {
            id: AttrId(id),
            name: name.to_owned(),
            data_type: DataType::Long,
            nullable: true,
        }
    }

    fn plan(node: PlanNode) -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::new(node))
    }

    fn alias(expr: Arc<Expr>, output: BoundColumn) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
            expr,
            output,
        })))
    }

    /// `Project[out := <top>] over Aggregate[GROUP BY s1, s2: s1, s2]` over
    /// a scan of the two state columns.
    fn project_over_aggregate(top: Arc<Expr>) -> Arc<LogicalPlan> {
        let (s1, s2) = (long(1, "sum_state"), long(2, "count_state"));
        let scan = plan(PlanNode::Scan(Scan {
            variant_requests: Vec::new(),
            approx_nearest: None,
            source: ReadSource::Table {
                time_travel: None,
                name: vec!["t".to_owned()],
                options: BTreeMap::new(),
            },
            output: vec![s1.clone(), s2.clone()],
            version: None,
        }));
        let keys = vec![column(&s1), column(&s2)];
        let aggregate = plan(PlanNode::Aggregate {
            input: scan,
            grouping: Grouping::GroupBy(keys.clone()),
            aggregates: keys,
            unsorted_map_keys_from: None,
        });
        plan(PlanNode::Project {
            input: aggregate,
            exprs: vec![alias(top, long(3, "s"))],
        })
    }

    /// Folding a `Project` whose item finalises merged states into the
    /// `Aggregate` below would make the `FinalizeState` an aggregate item,
    /// which only a `Project` may hold (F-C2b): the `Project` stays. The
    /// same shape with a plain expression folds, so the guard is what
    /// keeps it.
    #[test]
    fn a_finalising_projection_does_not_fold_into_an_aggregate() {
        let states = vec![
            column(&long(1, "sum_state")),
            column(&long(2, "count_state")),
        ];
        let finalise = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::FinalizeState {
            function: Box::new(ResolvedFunction {
                id: FunctionId::Registry {
                    name: "sum".to_owned(),
                    id: 1,
                },
                kind: FunctionKind::Aggregate,
                args: Vec::new(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Long,
                nullable: true,
                deterministic: true,
            }),
            columns: states.clone(),
            raw_type: DataType::Long,
        })));
        let kept = project_over_aggregate(finalise);
        let out = collapse(Arc::clone(&kept));
        assert!(Arc::ptr_eq(&out, &kept), "{out:?}");

        let plain = project_over_aggregate(Arc::clone(&states[0]));
        let folded = collapse(plain);
        assert!(
            matches!(folded.node, PlanNode::Aggregate { .. }),
            "{folded:?}"
        );
    }
}
