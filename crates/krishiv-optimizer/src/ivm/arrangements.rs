// SPDX-License-Identifier: Apache-2.0
//! Which arrangements of a ΔQ hold the same rows under the same keys ([`arrangements`]; design
//! `0.4-ivm-shared-state-cost.md` S3): two of them are the same when the relation and its version, the filter
//! below them, the key tuple in order and each key's null-safety are equal. Their payload columns may differ:
//! a shared arrangement stores the union.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{
    BoundColumn, Builtin, Expr, LogicalPlan, PlanNode, Scan, normalized_subtree_hash,
};

use super::rewrite::{inner_join, join_conjuncts};
use crate::expr::{self, AttrMap, Attrs};

/// One arrangement of a ΔQ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrangement {
    /// The operator id of the arrangement ([`IvmPlan::operator_ids`]).
    pub id: u32,
    /// The operator id of the join that reads it.
    pub join: u32,
    /// What it holds: arrangements with equal identities can be one.
    pub identity: ArrangementIdentity,
    /// Whether it arranges a scan, with only projections, filters and aliases between.
    pub of_scan: bool,
}

/// What an arrangement holds, without its payload columns.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ArrangementIdentity {
    /// The hash of the keys over the filtered relation, attribute ids and column aliases left out.
    pub rows: u128,
    /// Per key, whether the join matches NULL with NULL (`<=>`). `=` stores no row with a NULL key.
    pub null_safe: Vec<bool>,
}

/// The arrangements of `delta` in operator-id order. An identity that differs only by the order of its
/// filter's conjuncts or by unused columns is the same one; any other difference in how the relation is
/// written counts as a different arrangement, so equal identities may be missed but never invented.
///
/// # Errors
/// An internal error for a plan of more operators than ids.
pub fn arrangements(delta: &IvmPlan) -> Result<Vec<Arrangement>, KrishivError> {
    let operators = delta.operator_ids()?;
    let ids: HashMap<*const IvmPlan, u32> = operators
        .iter()
        .map(|(id, node)| (std::ptr::from_ref(*node), *id))
        .collect();
    let mut out = Vec::new();
    for (join, node) in &operators {
        let on = match node.op() {
            IvmOp::DeltaJoin => inner_conjuncts(node.of()),
            IvmOp::DeltaMatchJoin => match &node.of().node {
                PlanNode::Join { condition, .. } => join_conjuncts(condition),
                _ => Vec::new(),
            },
            _ => continue,
        };
        let null_safe_pairs: Vec<[&Arc<Expr>; 2]> = on
            .iter()
            .filter_map(|c| match expr::builtin(c) {
                Some((Builtin::EqNullSafe, [x, y], _)) => Some([x, y]),
                _ => None,
            })
            .collect();
        for input in node.inputs() {
            let (IvmOp::Arrange { keys }, Some(id)) =
                (input.op(), ids.get(&std::ptr::from_ref(input)))
            else {
                continue;
            };
            // A `<=>` of a join below this input is not a condition on its keys.
            let own: Attrs = input
                .of()
                .resolved_output()
                .unwrap_or_default()
                .iter()
                .map(|c| c.id)
                .collect();
            let null_safe = keys
                .iter()
                .map(|k| {
                    null_safe_pairs.iter().any(|[x, y]| {
                        [(x, y), (y, x)].iter().any(|(mine, theirs)| {
                            expr::same(mine, k) && expr::references(theirs).is_disjoint(&own)
                        })
                    })
                })
                .collect();
            let (rows, of_scan) = rows_hash(input.of(), keys);
            out.push(Arrangement {
                id: *id,
                join: *join,
                identity: ArrangementIdentity { rows, null_safe },
                of_scan,
            });
        }
    }
    out.sort_by_key(|a| a.id);
    Ok(out)
}

/// The conjuncts of every condition in the inner-join tree under `top`.
fn inner_conjuncts(top: &LogicalPlan) -> Vec<Arc<Expr>> {
    let mut out = Vec::new();
    let mut stack = vec![top];
    while let Some(p) = stack.pop() {
        if let Some((left, right, on)) = inner_join(p) {
            out.extend(on);
            stack.extend([left.as_ref(), right.as_ref()]);
        }
    }
    out
}

/// The hash of `keys` over the filtered relation under `leaf`, and whether that relation is a scan.
fn rows_hash(leaf: &Arc<LogicalPlan>, keys: &[Arc<Expr>]) -> (u128, bool) {
    let mut keys = keys.to_vec();
    let mut filters: Vec<Arc<Expr>> = Vec::new();
    let mut base = leaf;
    // Both lists are kept over the output of `base`.
    loop {
        match &base.node {
            PlanNode::SubqueryAlias { input, .. } => base = input,
            PlanNode::Filter { input, predicate } => {
                filters.extend(expr::conjuncts(predicate));
                base = input;
            }
            PlanNode::Project { input, exprs } => {
                let map: AttrMap<Arc<Expr>> = exprs
                    .iter()
                    .filter_map(|e| {
                        expr::output_of(e).map(|c| (c.id, Arc::clone(expr::strip_alias(e))))
                    })
                    .collect();
                replace(&mut keys, &map);
                replace(&mut filters, &map);
                base = input;
            }
            // The second copy of a self-join: the same relation under other attribute ids.
            PlanNode::Shift { input, .. } => {
                let (Some(outer), Some(inner)) = (base.resolved_output(), input.resolved_output())
                else {
                    break;
                };
                let map: AttrMap<Arc<Expr>> = outer
                    .iter()
                    .zip(inner.iter())
                    .map(|(o, i)| (o.id, expr::column(i)))
                    .collect();
                replace(&mut keys, &map);
                replace(&mut filters, &map);
                base = input;
            }
            _ => break,
        }
    }
    // An alias's column names stay in the references above it: use the relation's own.
    let own: AttrMap<Arc<Expr>> = base
        .resolved_output()
        .unwrap_or_default()
        .iter()
        .map(|c| (c.id, expr::column(c)))
        .collect();
    replace(&mut keys, &own);
    replace(&mut filters, &own);
    let (mut plan, of_scan) = match &base.node {
        PlanNode::Scan(scan) => {
            let mut read = Attrs::default();
            for e in keys.iter().chain(&filters) {
                expr::references_into(e, &mut read);
            }
            let scan = Arc::new(LogicalPlan::new(PlanNode::Scan(narrowed(scan, &read))));
            (scan, true)
        }
        _ => (Arc::clone(base), false),
    };
    let over = |input: &Arc<LogicalPlan>, exprs: Vec<Arc<Expr>>| {
        LogicalPlan::new(PlanNode::Project {
            input: Arc::clone(input),
            exprs,
        })
    };
    let mut ordered: Vec<(u128, Arc<Expr>)> = filters
        .into_iter()
        .map(|f| {
            let hash = normalized_subtree_hash(&over(&plan, vec![Arc::clone(&f)]));
            (hash, f)
        })
        .collect();
    ordered.sort_by_key(|(hash, _)| *hash);
    ordered.dedup_by_key(|(hash, _)| *hash);
    for (_, predicate) in ordered {
        plan = Arc::new(LogicalPlan::new(PlanNode::Filter {
            input: plan,
            predicate,
        }));
    }
    (normalized_subtree_hash(&over(&plan, keys)), of_scan)
}

fn replace(exprs: &mut [Arc<Expr>], map: &AttrMap<Arc<Expr>>) {
    for e in exprs {
        *e = expr::substitute(e, map);
    }
}

/// `scan` with only the columns of `read`, by name.
fn narrowed(scan: &Scan, read: &Attrs) -> Scan {
    let mut output: Vec<BoundColumn> = scan
        .output
        .iter()
        .filter(|c| read.contains(&c.id))
        .cloned()
        .collect();
    output.sort_by(|a, b| a.name.cmp(&b.name));
    Scan {
        output,
        ..scan.clone()
    }
}
