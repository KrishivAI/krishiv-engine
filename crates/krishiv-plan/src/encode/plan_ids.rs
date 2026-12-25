// SPDX-License-Identifier: Apache-2.0
//! Where a `plan_id` reference points: the carrier records, the memoised
//! searches for references and carriers, and the unbound ids of an operator.

use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use super::{Key, Keys, put_len};
use crate::{Expr, ExprNode, LogicalPlan, PlanId};

impl Keys {
    /// The carrier record of `id` in the subtree of `p`: whether `p`
    /// carries `id`, then each child's carrier record or "none". It mirrors
    /// the subtree's shape, so it fixes every carrier's position. `None`
    /// when no relation in the subtree carries `id`. Memoised per
    /// (relation, id), and only relations whose subtree holds the id are
    /// visited.
    fn carriers(&mut self, p: &LogicalPlan, id: PlanId) -> Option<Key> {
        let key = (std::ptr::from_ref(p), id);
        if let Some(&found) = self.carriers.get(&key) {
            return found;
        }
        // Pruning only: a subtree without the id yields `None` either way,
        // so the encoding is unchanged.
        if !self.carried_below(p, id) {
            self.carriers.insert(key, None);
            return None;
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        let marks: Vec<Option<Key>> = children.iter().map(|c| self.carriers(c, id)).collect();
        // `carried_below` holds, so `p` carries `id` or some mark is set:
        // the record always marks at least one carrier.
        let carries = p.origin.plan_id == Some(id);
        let mut rec = vec![b'C', u8::from(carries)];
        put_len(&mut rec, marks.len());
        let mut dig = rec.clone();
        for mark in marks {
            match mark {
                None => {
                    rec.push(0);
                    dig.push(0);
                }
                Some((index, digest)) => {
                    rec.push(1);
                    rec.extend_from_slice(&index.to_le_bytes());
                    dig.push(1);
                    dig.extend_from_slice(&digest.to_le_bytes());
                }
            }
        }
        let found = Some(self.intern(rec, &dig));
        self.carriers.insert(key, found);
        found
    }

    /// Whether the subtree of `root` holds a `plan_id` reference, memoised
    /// per relation, without recursion. The walk stops at the first
    /// reference (a hit marks the relations on the path to it), so a chain
    /// of operators that each reference the previous one costs one step per
    /// operator; a subtree without a reference is scanned once.
    pub(super) fn has_refs(&mut self, root: &LogicalPlan) -> bool {
        use crate::walk::{Node, children};
        if let Some(&known) = self.refs.get(&std::ptr::from_ref(root)) {
            return known;
        }
        let mut stack = vec![(Node::Plan(root), false)];
        let mut next = Vec::new();
        // Expressions finished without a reference (shared ones once).
        let mut clean: HashSet<*const Expr> = HashSet::new();
        while let Some((node, expanded)) = stack.pop() {
            if expanded {
                // Everything below finished without a reference.
                match node {
                    Node::Plan(p) => {
                        self.refs.entry(std::ptr::from_ref(p)).or_insert(false);
                    }
                    Node::Expr(e) => {
                        clean.insert(std::ptr::from_ref(e));
                    }
                }
                continue;
            }
            let hit = match node {
                Node::Plan(p) => self.refs.get(&std::ptr::from_ref(p)).copied(),
                Node::Expr(e) if clean.contains(&std::ptr::from_ref(e)) => Some(false),
                Node::Expr(e) => match &e.node {
                    ExprNode::Column(c) => c.plan_id.is_some().then_some(true),
                    ExprNode::Star(s) => s.plan_id.is_some().then_some(true),
                    _ => None,
                },
            };
            match hit {
                Some(true) => {
                    // The relations being scanned all contain this one.
                    for (n, done) in &stack {
                        if let (Node::Plan(p), true) = (n, done) {
                            self.refs.insert(std::ptr::from_ref(*p), true);
                        }
                    }
                    return true;
                }
                Some(false) => continue,
                None => {}
            }
            children(node, &mut next);
            stack.push((node, true));
            stack.extend(next.drain(..).map(|c| (c, false)));
        }
        self.refs
            .get(&std::ptr::from_ref(root))
            .copied()
            .unwrap_or(false)
    }

    /// Whether any relation in the subtree of `p` carries `id`.
    fn carried_below(&mut self, p: &LogicalPlan, id: PlanId) -> bool {
        let bits = self.ids_below(p);
        self.id_bits
            .get(&id)
            .is_some_and(|&b| bits.get(b / 64).is_some_and(|w| w & (1 << (b % 64)) != 0))
    }

    /// The bit set of `plan_id`s carried in the subtree of `p`, memoised per
    /// relation: one pass over the distinct relations, each merging its
    /// children's sets word by word.
    fn ids_below(&mut self, p: &LogicalPlan) -> Rc<[u64]> {
        let ptr = std::ptr::from_ref(p);
        if let Some(bits) = self.below.get(&ptr) {
            return Rc::clone(bits);
        }
        let mut bits: Vec<u64> = Vec::new();
        if let Some(id) = p.origin.plan_id {
            let next = self.id_bits.len();
            let b = *self.id_bits.entry(id).or_insert(next);
            bits.resize(b / 64 + 1, 0);
            bits[b / 64] |= 1 << (b % 64);
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        for child in &children {
            let theirs = self.ids_below(child);
            if theirs.len() > bits.len() {
                bits.resize(theirs.len(), 0);
            }
            for (word, other) in bits.iter_mut().zip(theirs.iter()) {
                *word |= other;
            }
        }
        let bits: Rc<[u64]> = bits.into();
        self.below.insert(ptr, Rc::clone(&bits));
        bits
    }

    /// Where `id` may point from `op`: (levels out, carrier record) at the
    /// innermost level with a carrier, level 0 being `op` itself.
    pub(super) fn locate(
        &mut self,
        id: PlanId,
        op: &LogicalPlan,
        outer: &[&LogicalPlan],
    ) -> Option<(usize, Key)> {
        std::iter::once(op)
            .chain(outer.iter().rev().copied())
            .enumerate()
            .find_map(|(level, p)| Some((level, self.carriers(p, id)?)))
    }

    /// The `plan_id`s that `op`'s expressions reference but that are found
    /// nowhere, in order of first appearance.
    pub(super) fn unbound(&mut self, op: &LogicalPlan, outer: &[&LogicalPlan]) -> Vec<PlanId> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = Vec::new();
        op.for_each_expr(&mut |e| stack.push(&**e));
        stack.reverse();
        let mut next = Vec::new();
        while let Some(e) = stack.pop() {
            if !seen.insert(std::ptr::from_ref(e)) {
                continue;
            }
            let id = match &e.node {
                ExprNode::Column(c) => c.plan_id,
                ExprNode::Star(s) => s.plan_id,
                _ => None,
            };
            if let Some(id) = id
                && !out.contains(&id)
                && self.locate(id, op, outer).is_none()
            {
                out.push(id);
            }
            e.for_each_child(&mut |c| next.push(&**c));
            stack.extend(next.drain(..).rev());
        }
        out
    }
}
