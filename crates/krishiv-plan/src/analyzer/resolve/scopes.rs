// SPDX-License-Identifier: Apache-2.0

//! Signatures of the collation scopes under each relation (`scope_signatures`).

use std::collections::HashMap;
use std::sync::Arc;

use super::addr;
use crate::LogicalPlan;

/// Per relation under `root` (by address), a signature of the collation scopes in its subtree:
/// its own scope and every descendant's, subquery plans included; 0 where the subtree holds none.
/// Two relations of equal structure are one representative only with equal signatures, so a
/// relation above two view texts (a view's read projection) is not shared across their defaults.
pub(super) fn scope_signatures(
    root: &Arc<LogicalPlan>,
    scopes: &HashMap<usize, krishiv_types::Collation>,
) -> HashMap<usize, u64> {
    use std::hash::{Hash, Hasher};
    let mut sigs: HashMap<usize, u64> = HashMap::new();
    if scopes.is_empty() {
        return sigs;
    }
    // Explicit post-order: a node is signed once all its children (and subquery plans) are.
    // Which expressions hold a subquery is found once per pass (`holds_subquery`), so a shared
    // expression DAG without one is walked once, not once per relation holding it (issue 302(d)).
    let mut subs: HashMap<usize, bool> = HashMap::new();
    let mut kids_memo: HashMap<usize, Vec<Arc<LogicalPlan>>> = HashMap::new();
    let mut stack: Vec<(Arc<LogicalPlan>, bool)> = vec![(Arc::clone(root), false)];
    while let Some((p, expanded)) = stack.pop() {
        let a = addr(&*p);
        if sigs.contains_key(&a) {
            continue;
        }
        if !expanded {
            let kids = relation_kids(&p, &mut subs);
            stack.push((Arc::clone(&p), true));
            stack.extend(
                kids.iter()
                    .filter(|k| !sigs.contains_key(&addr(&***k)))
                    .map(|k| (Arc::clone(k), false)),
            );
            kids_memo.insert(a, kids);
            continue;
        }
        // Recorded when the node was expanded, which comes first.
        let kids = kids_memo.remove(&a).unwrap_or_default();
        let own = scopes.get(&a).copied();
        let child_sigs: Vec<u64> = kids
            .iter()
            .map(|k| sigs.get(&addr(&**k)).copied().unwrap_or(0))
            .collect();
        let sig = if own.is_none() && child_sigs.iter().all(|&c| c == 0) {
            0
        } else {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            own.hash(&mut h);
            child_sigs.hash(&mut h);
            h.finish().max(1)
        };
        sigs.insert(a, sig);
    }
    sigs
}

/// A subquery expression (by address) and its plan.
/// The relations `scope_signatures` signs below `p`: its children, then the plans of the distinct
/// subquery expressions in its expressions, in preorder. `subs` says which expressions hold one, so
/// only those branches are walked, and it keeps one flag per expression whatever lies below it.
fn relation_kids(p: &Arc<LogicalPlan>, subs: &mut HashMap<usize, bool>) -> Vec<Arc<LogicalPlan>> {
    let mut kids: Vec<Arc<LogicalPlan>> = Vec::new();
    p.for_each_child(&mut |c| kids.push(Arc::clone(c)));
    let mut seen = std::collections::HashSet::new();
    p.for_each_expr(&mut |e| {
        if !holds_subquery(e, subs) {
            return;
        }
        let mut stack: Vec<Arc<crate::Expr>> = vec![Arc::clone(e)];
        while let Some(x) = stack.pop() {
            if !seen.insert(addr(&*x)) {
                continue;
            }
            if let crate::ExprNode::Subquery { plan, .. } = &x.node {
                kids.push(Arc::clone(plan));
            }
            let first = stack.len();
            x.for_each_child(&mut |c| {
                if subs.get(&addr(&**c)) == Some(&true) {
                    stack.push(Arc::clone(c));
                }
            });
            stack[first..].reverse();
        }
    });
    kids
}

/// Whether `e` is or holds a subquery expression, memoized by expression address for the pass: an
/// explicit post-order, so a deep expression never recurses.
fn holds_subquery(e: &Arc<crate::Expr>, subs: &mut HashMap<usize, bool>) -> bool {
    let mut stack: Vec<(Arc<crate::Expr>, bool)> = vec![(Arc::clone(e), false)];
    while let Some((x, expanded)) = stack.pop() {
        let a = addr(&*x);
        if subs.contains_key(&a) {
            continue;
        }
        if !expanded {
            stack.push((Arc::clone(&x), true));
            x.for_each_child(&mut |c| {
                if !subs.contains_key(&addr(&**c)) {
                    stack.push((Arc::clone(c), false));
                }
            });
            continue;
        }
        let mut holds = matches!(x.node, crate::ExprNode::Subquery { .. });
        x.for_each_child(&mut |c| holds |= subs.get(&addr(&**c)) == Some(&true));
        subs.insert(a, holds);
    }
    subs.get(&addr(&**e)) == Some(&true)
}

#[cfg(test)]
#[path = "../resolve_scope_tests.rs"]
mod scope_signature_tests;
