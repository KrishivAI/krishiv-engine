// SPDX-License-Identifier: Apache-2.0
//! The condition of a maintained join, split into what its operator needs besides the key columns: how each key
//! slot compares NULLs, and the conjuncts the keys do not decide.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{Builtin, Expr, JoinKind, LogicalPlan, PlanNode};

use super::rewrite::{equi_pairs, inner_join, internal, join_conjuncts, same_key_tuple};
use crate::expr;

/// The condition of an [`IvmOp::DeltaJoin`] or an [`IvmOp::DeltaMatchJoin`], apart from its key expressions, which
/// its [`IvmOp::Arrange`] inputs hold, or the whole condition of an [`IvmOp::DeltaThetaJoin`], which has no key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintainedJoinCondition {
    /// Per key slot, whether NULL equals NULL: every equality of the slot is `<=>`.
    pub null_safe: Vec<bool>,
    /// The conjuncts that are no key equality, of the join and of the joins merged into it.
    pub residual: Vec<Arc<Expr>>,
}

/// The condition of the join `join` maintains.
///
/// # Errors
/// An internal error when `join` is no `DeltaJoin`, `DeltaMatchJoin` or `DeltaThetaJoin`, or when its inputs are not the ones the
/// rewrite gives it.
pub fn maintained_join_condition(join: &IvmPlan) -> Result<MaintainedJoinCondition, KrishivError> {
    let PlanNode::Join {
        left,
        right,
        kind,
        condition,
    } = &join.of().node
    else {
        return Err(internal("a maintained join is no join"));
    };
    let merges = match join.op() {
        IvmOp::DeltaJoin => matches!(kind, JoinKind::Inner | JoinKind::Cross),
        IvmOp::DeltaMatchJoin | IvmOp::DeltaThetaJoin => false,
        _ => return Err(internal("a join condition of an operator that is no join")),
    };
    let conjuncts = join_conjuncts(condition);
    let top = split(left, right, &conjuncts).ok_or_else(|| internal("an unresolved join"))?;
    let mut out = MaintainedJoinCondition {
        null_safe: top.keys.iter().map(|k| k.null_safe).collect(),
        residual: top.residual,
    };
    if matches!(join.op(), IvmOp::DeltaThetaJoin) && !out.null_safe.is_empty() {
        return Err(internal("a join without an equality has one"));
    }
    let (l, r): (Vec<_>, Vec<_>) = top.keys.into_iter().map(|k| (k.left, k.right)).unzip();
    // The walk of `join_leaves`: a child join on the same key tuple is part of this join.
    let mut leaves = 0;
    let mut stack: Vec<(&Arc<LogicalPlan>, Vec<Arc<Expr>>)> = vec![(right, r), (left, l)];
    while let Some((p, slots)) = stack.pop() {
        if merges && let Some((left, right, on)) = inner_join(p) {
            let child = split(left, right, &on).ok_or_else(|| internal("an unresolved join"))?;
            let pairs = child
                .keys
                .iter()
                .map(|k| (Arc::clone(&k.left), Arc::clone(&k.right)))
                .collect();
            if let Some((l, r)) = same_key_tuple(&slots, pairs) {
                for (safe, (l, r)) in out.null_safe.iter_mut().zip(l.iter().zip(&r)) {
                    // Equalities of the same two expressions share a slot's answer whichever is found first: a slot
                    // is null-safe only when all of them are.
                    *safe &= child
                        .keys
                        .iter()
                        .filter(|k| Arc::ptr_eq(&k.left, l) && Arc::ptr_eq(&k.right, r))
                        .all(|k| k.null_safe);
                }
                out.residual.extend(child.residual);
                stack.push((right, r));
                stack.push((left, l));
                continue;
            }
        }
        leaves += 1;
    }
    if leaves != join.inputs().len() {
        return Err(internal(&format!(
            "a maintained join of {} inputs has {leaves} leaves",
            join.inputs().len()
        )));
    }
    Ok(out)
}

/// A key equality of a join.
struct Key {
    left: Arc<Expr>,
    right: Arc<Expr>,
    null_safe: bool,
}

/// A join condition's key equalities, in order, and its other conjuncts.
struct Split {
    keys: Vec<Key>,
    residual: Vec<Arc<Expr>>,
}

/// `conjuncts` of a join of `left` and `right`; `None` when an output is unresolved.
fn split(left: &LogicalPlan, right: &LogicalPlan, conjuncts: &[Arc<Expr>]) -> Option<Split> {
    let mut out = Split {
        keys: Vec::new(),
        residual: Vec::new(),
    };
    for c in conjuncts {
        match equi_pairs(left, right, std::slice::from_ref(c))?.pop() {
            Some((left, right)) => out.keys.push(Key {
                left,
                right,
                null_safe: matches!(expr::builtin(c), Some((Builtin::EqNullSafe, ..))),
            }),
            None => out.residual.push(Arc::clone(c)),
        }
    }
    Some(out)
}
