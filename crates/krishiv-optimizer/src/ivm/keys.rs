// SPDX-License-Identifier: Apache-2.0
//! The keys of a materialized view's output (design `0.4-M1-incrementalization.md` §2.1): the column sets the plan
//! proves unique ([`unique_keys`], bottom-up over the logical plan) and the key M3's sink merges on ([`output_key`]).
//! Keys are sets of attributes while walking and output column positions at the root.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use krishiv_plan::{
    AttrId, Expr, ExprNode, Grouping, JoinCondition, JoinKind, LogicalPlan, PlanNode, ResolvedExpr,
};

use super::classify;
use crate::expr::{self, AddrMap};

/// One unique key: attributes of a node's output.
type Key = BTreeSet<AttrId>;

/// The keys of `root`'s output the plan proves unique, as output column positions: minimal sets only (no entry is a
/// superset of another), each sorted, the list sorted. Rules per node (design §2.1): an aggregate is unique on its
/// `GROUP BY` columns when it outputs every one of them (a global aggregate on `[]`); above an `Expand` (ROLLUP, CUBE,
/// grouping sets) the analyzer groups by the grouping id too, so the key holds it and a projection that drops it
/// leaves no key (r5 F7: the subtotal row and a real `NULL` group share the visible columns); a filter, sort, limit or alias
/// keeps its input's keys; a projection keeps an input key whose columns it outputs as bare columns (a renamed column
/// counts, an expression over one does not); an inner equi-join keeps one side's keys when the other side's join
/// columns hold a key of that side, plus the union of one key of each side; a left semi, anti, existence or as-of join
/// keeps the left side's keys; anything else proves none: a scan (r5 F8: neither Iceberg identifier fields nor Delta's
/// informational key is enforced by writers; a trusted-key opt-in would be an ADR item), `UNION ALL`, generators,
/// Expand, outer joins. A declared `PRIMARY KEY` is not an input (M5's check compares the two).
#[must_use]
pub fn unique_keys(root: &LogicalPlan) -> Vec<Vec<usize>> {
    let keys = keys_of(root);
    let Some(output) = root.resolved_output() else {
        return Vec::new();
    };
    positions(&keys, &output.iter().map(|c| c.id).collect::<Vec<_>>())
}

/// Whether the declared key `pk` holds one of `unique`, the keys the plan proves ([`unique_keys`]).
pub(super) fn holds_unique_key(pk: &[usize], unique: &[Vec<usize>]) -> bool {
    unique.iter().any(|k| k.iter().all(|c| pk.contains(c)))
}

/// M3's sink key (M3 §2.1) without a declared key: the `GROUP BY` columns of the top aggregate (a global aggregate:
/// `Some(vec![])`) when the nodes above it keep them as bare columns, else `None` (a bag MV). `SELECT DISTINCT` is an
/// aggregate grouping every column (the analyzer's rewrite), so it yields all its columns. The key is mapped to root
/// positions by the same remap as [`unique_keys`] (r5 F9: `SELECT k AS id, sum(x) / count(*)` gives `id`'s
/// position, `SELECT sum(x) .. GROUP BY k` gives `None`), and it always contains an entry of [`unique_keys`] (it
/// need not be one: a smaller key may exist).
#[must_use]
pub fn output_key(root: &LogicalPlan) -> Option<Vec<usize>> {
    let mut chain: Vec<&LogicalPlan> = Vec::new();
    let mut p = root;
    let mut keys = loop {
        match &p.node {
            PlanNode::Aggregate { .. } => break own_keys(p, &[])?,
            node => {
                let input = key_preserving_input(node)?;
                chain.push(p);
                p = input;
            }
        }
    };
    for node in chain.into_iter().rev() {
        keys = own_keys(node, &[keys])?;
    }
    let output: Vec<AttrId> = root.resolved_output()?.iter().map(|c| c.id).collect();
    let mut found = positions(&keys, &output);
    // Only one key comes up from one aggregate (a projection keeps the first output of each column).
    found.pop()
}

/// The unary nodes a top aggregate's key passes through on its way to the output.
fn key_preserving_input(node: &PlanNode) -> Option<&Arc<LogicalPlan>> {
    match node {
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::SubqueryAlias { input, .. }
        | PlanNode::Shift { input, .. }
        | PlanNode::Hint { input, .. }
        | PlanNode::JoinHint { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::SecurityBarrier { input, .. }
        | PlanNode::Window { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. } => Some(input),
        _ => None,
    }
}

/// Every node's keys, children first, without recursion; a node shared by two parents is computed once.
fn keys_of(root: &LogicalPlan) -> Vec<Key> {
    let mut done: AddrMap<LogicalPlan, Vec<Key>> = AddrMap::default();
    let mut stack: Vec<(&LogicalPlan, bool)> = vec![(root, false)];
    while let Some((node, expanded)) = stack.pop() {
        let at = std::ptr::from_ref(node);
        if done.contains_key(&at) {
            continue;
        }
        if expanded {
            let mut inputs: Vec<Vec<Key>> = Vec::new();
            node.for_each_child(&mut |c| {
                inputs.push(
                    done.get(&std::ptr::from_ref(c.as_ref()))
                        .cloned()
                        .unwrap_or_default(),
                );
            });
            done.insert(at, own_keys(node, &inputs).unwrap_or_default());
        } else {
            stack.push((node, true));
            node.for_each_child(&mut |c| stack.push((c, false)));
        }
    }
    done.remove(&std::ptr::from_ref(root)).unwrap_or_default()
}

/// One node's keys from its inputs' keys (`inputs` in [`LogicalPlan::for_each_child`] order), minimal; `None` when it
/// proves none.
fn own_keys(node: &LogicalPlan, inputs: &[Vec<Key>]) -> Option<Vec<Key>> {
    let first = || inputs.first().cloned();
    let keys = match &node.node {
        PlanNode::Aggregate {
            grouping: Grouping::GroupBy(groups),
            aggregates,
            ..
        } => {
            let mut key = Key::new();
            for g in groups {
                let out = aggregates.iter().find_map(|a| {
                    let o = expr::output_of(a)?;
                    let value = expr::strip_alias(a);
                    // A collated key's output is its representative (`any_value`) after the
                    // optimizer's collation pass.
                    let representative = matches!(&value.node,
                        ExprNode::Resolved(ResolvedExpr::Function(f)) if classify::represents(f, g));
                    (expr::same(value, g) || representative).then_some(o.id)
                })?;
                key.insert(out);
            }
            vec![key]
        }
        PlanNode::Filter { .. }
        | PlanNode::Sort { .. }
        | PlanNode::Limit { .. }
        | PlanNode::Offset { .. }
        | PlanNode::Tail { .. }
        | PlanNode::SubqueryAlias { .. }
        | PlanNode::Hint { .. }
        | PlanNode::JoinHint { .. }
        | PlanNode::Repartition { .. }
        | PlanNode::SecurityBarrier { .. }
        | PlanNode::Sample { .. }
        | PlanNode::EventTimeWatermark { .. }
        | PlanNode::StreamDeduplicate { .. }
        // Every input row once, with its columns and ids.
        | PlanNode::Window { .. }
        // At most one output row per left row.
        | PlanNode::AsOfJoin { .. } => first()?,
        PlanNode::Shift { offset, .. } => first()?
            .into_iter()
            .map(|k| {
                k.into_iter()
                    .map(|a| AttrId(a.0.saturating_add(*offset)))
                    .collect()
            })
            .collect(),
        PlanNode::Project { exprs, .. } => {
            // The first output of each bare input column.
            let mut renamed: HashMap<AttrId, AttrId> = HashMap::new();
            for e in exprs {
                if let (ExprNode::Resolved(ResolvedExpr::Column(c)), Some(o)) =
                    (&expr::strip_alias(e).node, expr::output_of(e))
                {
                    renamed.entry(c.id).or_insert(o.id);
                }
            }
            first()?
                .into_iter()
                .filter_map(|k| {
                    k.iter()
                        .map(|a| renamed.get(a).copied())
                        .collect::<Option<Key>>()
                })
                .collect()
        }
        PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } => {
            let [l, r] = inputs else { return None };
            match kind {
                JoinKind::Inner | JoinKind::Cross => join_keys(left, right, condition, l, r)?,
                JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::Existence(_) => l.clone(),
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(minimal(keys))
}

/// An inner join's keys (design §2.1).
fn join_keys(
    left: &LogicalPlan,
    right: &LogicalPlan,
    condition: &JoinCondition,
    l: &[Key],
    r: &[Key],
) -> Option<Vec<Key>> {
    let left_attrs: Key = left.resolved_output()?.iter().map(|c| c.id).collect();
    let right_attrs: Key = right.resolved_output()?.iter().map(|c| c.id).collect();
    let (mut left_on, mut right_on) = (Key::new(), Key::new());
    if let JoinCondition::On(on) = condition {
        for c in expr::conjuncts(on) {
            let Some(pair) = column_equality(&c) else {
                continue;
            };
            for [x, y] in [pair, [pair[1], pair[0]]] {
                if left_attrs.contains(&x) && right_attrs.contains(&y) {
                    left_on.insert(x);
                    right_on.insert(y);
                }
            }
        }
    }
    let covers = |keys: &[Key], on: &Key| keys.iter().any(|k| k.is_subset(on));
    let mut out = Vec::new();
    if covers(r, &right_on) {
        out.extend(l.iter().cloned());
    }
    if covers(l, &left_on) {
        out.extend(r.iter().cloned());
    }
    for a in l {
        for b in r {
            out.push(a.union(b).copied().collect());
        }
    }
    Some(out)
}

/// The two columns of `x = y` or `x <=> y` over bare columns.
fn column_equality(e: &Expr) -> Option<[AttrId; 2]> {
    let (op, [x, y], _) = expr::builtin(e)? else {
        return None;
    };
    if !matches!(
        op,
        krishiv_plan::Builtin::Eq | krishiv_plan::Builtin::EqNullSafe
    ) {
        return None;
    }
    let col = |e: &Expr| match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    };
    Some([col(x)?, col(y)?])
}

/// `keys` without repeats and without any key that holds another.
fn minimal(mut keys: Vec<Key>) -> Vec<Key> {
    keys.sort_by_key(BTreeSet::len);
    let mut out: Vec<Key> = Vec::new();
    for k in keys {
        if !out.iter().any(|o| o.is_subset(&k)) {
            out.push(k);
        }
    }
    out
}

/// `keys` as sorted output positions, the list sorted; a key naming an attribute the output lacks is left out.
fn positions(keys: &[Key], output: &[AttrId]) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = keys
        .iter()
        .filter_map(|k| {
            let mut p = k
                .iter()
                .map(|a| output.iter().position(|o| o == a))
                .collect::<Option<Vec<usize>>>()?;
            p.sort_unstable();
            Some(p)
        })
        .collect();
    out.sort();
    out.dedup();
    out
}
