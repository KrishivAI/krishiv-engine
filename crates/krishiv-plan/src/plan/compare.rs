// SPDX-License-Identifier: Apache-2.0
//! `PartialEq` and `Debug` of [`LogicalPlan`], linear in the plan's distinct nodes ([`crate::dag`]).

use std::fmt;

use super::LogicalPlan;
use crate::dag;
use crate::walk::Node;

impl PartialEq for LogicalPlan {
    fn eq(&self, other: &Self) -> bool {
        dag::eq(Node::Plan(self), Node::Plan(other), || {
            self.origin == other.origin
                && std::mem::discriminant(&self.node) == std::mem::discriminant(&other.node)
                && children_eq(self, other)
                && self.node == other.node
        })
    }
}

/// Whether the children of two nodes of one kind are equal, pair by pair.
/// Compared before the nodes' fields, so the derived `PlanNode` comparison
/// (a large frame in an unoptimised build) finds each child pair already
/// equal in the walk's memo instead of recursing: a chain of
/// [`MAX_DEPTH`](crate::MAX_DEPTH) nodes needs only this small frame per
/// level.
fn children_eq(a: &LogicalPlan, b: &LogicalPlan) -> bool {
    let mut left = Vec::new();
    a.for_each_child(&mut |c| left.push(c));
    let mut right = Vec::new();
    b.for_each_child(&mut |c| right.push(c));
    left.len() == right.len() && left.iter().zip(&right).all(|(l, r)| l == r)
}

impl Eq for LogicalPlan {}

impl fmt::Debug for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        dag::debug(Node::Plan(self), f, "LogicalPlan", |f, name| {
            f.debug_struct(name)
                .field("node", &self.node)
                .field("origin", &self.origin)
                .finish()
        })
    }
}
