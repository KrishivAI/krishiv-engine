// SPDX-License-Identifier: Apache-2.0
//! Which group gets a free slot. First which slots are open to a group, then
//! who is next:
//!
//! 0. groups below the whole part of their minimum, anywhere in the tree, the
//!    one furthest below first; then the stream being collected for;
//! 1. groups below the whole part of their entitlement, by class;
//! 2. groups between that and the next whole slot, by debt;
//! 3. any group with a ready task, so that no slot stays empty.
//!
//! Steps 1 to 3 go down the tree level by level.

use std::cmp::Reverse;

use krishiv_exec::WorkloadClass;

use super::amount::{Amount, ceil, floor, slots};
use super::{Grant, GroupId, SlotShares};

/// The order in which classes are served.
fn rank(class: WorkloadClass) -> u8 {
    match class {
        WorkloadClass::Interactive => 0,
        WorkloadClass::Agent => 1,
        WorkloadClass::Batch => 2,
        WorkloadClass::Background => 3,
    }
}

impl SlotShares {
    /// The group for one free slot; changes nothing.
    pub(super) fn pick(&self) -> Option<Grant> {
        let free = i64::from(self.free());
        if free == 0 {
            return None;
        }
        let closed = self.closed();
        let open_to = |leaf: usize| {
            // The last slot of a cluster is never closed.
            let kept = ceil(closed[leaf]).min(self.total - 1);
            free > kept && self.below_limits(leaf)
        };
        let leaves: Vec<usize> = (1..self.nodes.len())
            .filter(|&i| {
                let n = &self.nodes[i];
                n.children.is_empty() && n.ready > 0 && open_to(i)
            })
            .collect();

        let mut cur = 0;
        let mut among = leaves;
        if let Some(short) = self.most_short(cur, &among, &closed) {
            self.keep_short(short, &mut among, &closed);
            cur = short;
        } else if let Some(leaf) = self.collecting.filter(|&leaf| open_to(leaf)) {
            let n = &self.nodes[leaf];
            return Some(Grant::Stream {
                group: GroupId(leaf),
                complete: n.got + 1 >= n.want,
            });
        }
        while !self.nodes[cur].children.is_empty() {
            if let Some(short) = self.most_short(cur, &among, &closed) {
                self.keep_short(short, &mut among, &closed);
                cur = short;
            } else {
                cur = self.next_child(cur, &among)?;
                among.retain(|&leaf| self.is_below(leaf, cur));
            }
        }
        Some(Grant::Task(GroupId(cur)))
    }

    /// For each group the slots that others keep idle: over the levels from
    /// the top down to it, what its siblings and its parents' siblings keep.
    fn closed(&self) -> Vec<Amount> {
        let mut idle: Vec<Amount> = vec![0; self.nodes.len()];
        for (i, n) in self.nodes.iter().enumerate().skip(1).rev() {
            // A busy child does not use up what another child keeps.
            let below: Amount = n.children.iter().map(|c| idle[*c]).sum();
            idle[i] = (n.kept - slots(n.taken())).max(below).max(0);
        }
        let mut closed: Vec<Amount> = vec![0; self.nodes.len()];
        for (i, n) in self.nodes.iter().enumerate() {
            let all: Amount = n.children.iter().map(|c| idle[*c]).sum();
            for &c in &n.children {
                closed[c] = closed[i] + all - idle[c];
            }
        }
        closed
    }

    /// One more slot keeps `leaf` and every group above it within `maxShare`.
    fn below_limits(&self, leaf: usize) -> bool {
        let mut cur = leaf;
        while cur != 0 {
            let n = &self.nodes[cur];
            if n.taken() >= n.max_slots {
                return false;
            }
            cur = n.parent;
        }
        true
    }

    /// Slots that `group` misses to the whole part of its minimum if `leaf`,
    /// below it, asks: what the other groups inside it keep idle is theirs and
    /// counts as used.
    fn shortfall(&self, group: usize, leaf: usize, closed: &[Amount]) -> i64 {
        let n = &self.nodes[group];
        let missing = floor(n.minimum) - n.counted();
        if missing <= 0 {
            return 0;
        }
        missing - ceil(closed[leaf] - closed[group])
    }

    /// The group strictly below `top` that is furthest below its minimum.
    fn most_short(&self, top: usize, leaves: &[usize], closed: &[Amount]) -> Option<usize> {
        let mut best: Option<(i64, Reverse<u8>, Reverse<usize>)> = None;
        for &leaf in leaves {
            let mut cur = leaf;
            while cur != top && cur != 0 {
                let missing = self.shortfall(cur, leaf, closed);
                if missing > 0 {
                    let class = rank(self.nodes[cur].class);
                    best = best.max(Some((missing, Reverse(class), Reverse(cur))));
                }
                cur = self.nodes[cur].parent;
            }
        }
        best.map(|(_, _, Reverse(group))| group)
    }

    /// Leaves in `leaves` those through which `group` is below its minimum.
    fn keep_short(&self, group: usize, leaves: &mut Vec<usize>, closed: &[Amount]) {
        leaves
            .retain(|&leaf| self.is_below(leaf, group) && self.shortfall(group, leaf, closed) > 0);
    }

    fn is_below(&self, leaf: usize, group: usize) -> bool {
        self.under(leaf, self.nodes[group].parent) == Some(group)
    }

    /// The child of `parent` on the way down to `leaf`.
    fn under(&self, leaf: usize, parent: usize) -> Option<usize> {
        let mut cur = leaf;
        while cur != 0 {
            let up = self.nodes[cur].parent;
            if up == parent {
                return Some(cur);
            }
            cur = up;
        }
        None
    }

    /// Steps 1 to 3 among the children of `parent` with a leaf in `leaves`.
    fn next_child(&self, parent: usize, leaves: &[usize]) -> Option<usize> {
        let children = leaves.iter().filter_map(|&leaf| self.under(leaf, parent));
        children.min_by_key(|&c| {
            let n = &self.nodes[c];
            let has = n.counted();
            let missing = n.entitled - slots(has);
            if has < floor(n.entitled) {
                (1, rank(n.class), Reverse(missing), c)
            } else if has < ceil(n.entitled) {
                (2, 0, Reverse(n.debt), c)
            } else {
                (3, 0, Reverse(n.debt), c)
            }
        })
    }
}
