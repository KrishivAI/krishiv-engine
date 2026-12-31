// SPDX-License-Identifier: Apache-2.0
//! How many slots each group should hold now.

use super::SlotShares;
use super::amount::{Amount, floor, slots};

/// One group in a division among siblings.
struct Part {
    idx: usize,
    /// What it gets in any case.
    base: Amount,
    /// What it can use at most.
    cap: Amount,
    weight: i128,
}

impl SlotShares {
    /// The amounts that depend on the settings and the number of slots alone.
    pub(super) fn configure(&mut self) {
        for i in 0..self.nodes.len() {
            let (min, max) = if i == 0 {
                (slots(self.total), slots(self.total))
            } else {
                let p = &self.nodes[self.nodes[i].parent];
                (p.configured_min, p.configured_max)
            };
            let n = &mut self.nodes[i];
            let of = |whole: Amount, share: super::Percent| whole * Amount::from(share.get()) / 100;
            n.configured_max = of(max, n.max_share);
            // Never below one slot, or the group could never run anything.
            n.max_slots = floor(n.configured_max).max(1);
            n.configured_min = of(min, n.min_share);
            n.configured_keep = of(min, n.keep_idle_share);
        }
    }

    /// Recomputes every group's minimum, kept share and entitlement.
    pub(super) fn entitle(&mut self) {
        self.fit_minimums();
        let len = self.nodes.len();
        // Children come after their parent, so backwards is bottom-up.
        let mut aside: Vec<Amount> = vec![0; len];
        let mut base: Vec<Amount> = vec![0; len];
        let mut cap: Vec<Amount> = vec![0; len];
        for i in (0..len).rev() {
            let n = &self.nodes[i];
            let sum = |of: &[Amount]| n.children.iter().map(|c| of[*c]).sum::<Amount>();
            let demand = slots(n.demand());
            // Kept slots nobody asks for: no one is entitled to them.
            aside[i] = (n.kept - demand).max(sum(&aside)).max(0);
            // They come out of the group's own minimum. Counted on top of it,
            // a parent whose one child keeps slots idle and whose other child
            // is busy would push another group below its minimum.
            base[i] = demand
                .min(n.minimum - aside[i])
                .max(slots(n.streams + n.want))
                .max(sum(&base));
            // A parent can use no more than its children can.
            let usable = if n.children.is_empty() {
                demand
            } else {
                sum(&cap)
            };
            cap[i] = usable.min(slots(n.max_slots)).max(base[i]);
        }
        self.nodes[0].entitled = (slots(self.total) - aside[0]).max(0);
        for i in 0..len {
            let parts: Vec<Part> = self.nodes[i]
                .children
                .iter()
                .map(|&idx| Part {
                    idx,
                    base: base[idx],
                    cap: cap[idx],
                    weight: self.nodes[idx].weight,
                })
                .collect();
            self.divide(self.nodes[i].entitled, parts);
        }
    }

    /// Gives each part its base and divides the rest of `whole` by weight; what
    /// a part cannot use is divided again among the others.
    fn divide(&mut self, whole: Amount, mut parts: Vec<Part>) {
        let mut rest = (whole - parts.iter().map(|p| p.base).sum::<Amount>()).max(0);
        loop {
            let weights: i128 = parts.iter().map(|p| p.weight).sum();
            let before = parts.len();
            let mut used = 0;
            parts.retain(|p| {
                let open = rest * p.weight < (p.cap - p.base) * weights;
                if !open {
                    self.nodes[p.idx].entitled = p.cap;
                    used += p.cap - p.base;
                }
                open
            });
            rest -= used;
            if parts.len() == before {
                for p in &parts {
                    self.nodes[p.idx].entitled = p.base + rest * p.weight / weights;
                }
                return;
            }
        }
    }

    /// The minimums, shrunk where they and the slots of the streams together
    /// are more than there is. Streams keep their slots. This does not depend
    /// on the demand of the other groups.
    fn fit_minimums(&mut self) {
        let len = self.nodes.len();
        let mut need: Vec<Amount> = vec![0; len];
        for i in (0..len).rev() {
            let n = &self.nodes[i];
            let limit = slots(n.max_slots);
            let streams = slots(n.streams + n.want);
            // When the limit rounds to fewer slots than the minimum, it wins;
            // over the subgroups' minimums together too.
            let below: Amount = n.children.iter().map(|c| need[*c]).sum();
            need[i] = n.configured_min.max(below).min(limit).max(streams);
        }
        need[0] = slots(self.total);
        for i in 0..len {
            let children = std::mem::take(&mut self.nodes[i].children);
            self.shrink(need[i], &children, &mut need);
            self.nodes[i].children = children;
            let n = &mut self.nodes[i];
            n.minimum = n.configured_min.min(slots(n.max_slots)).min(need[i]);
            n.kept = n.configured_keep.min(n.minimum);
        }
    }

    /// Lowers the needs of `children` in proportion until they fit in `whole`,
    /// none below the slots of its streams.
    fn shrink(&self, whole: Amount, children: &[usize], need: &mut [Amount]) {
        if children.iter().map(|c| need[*c]).sum::<Amount>() <= whole {
            return;
        }
        // More slots than a cluster can have say no more than all of them.
        let most = slots(i64::from(super::MAX_SLOTS));
        let streams = |c: usize| slots(self.nodes[c].streams + self.nodes[c].want).min(most);
        for &c in children {
            need[c] = need[c].min(most);
        }
        let mut open = children.to_vec();
        let mut left = whole;
        loop {
            let sum: Amount = open.iter().map(|c| need[*c]).sum();
            let before = open.len();
            let mut fixed = 0;
            open.retain(|&c| {
                let shrinks = sum > 0 && streams(c).saturating_mul(sum) <= need[c] * left;
                if !shrinks {
                    need[c] = streams(c);
                    fixed += need[c];
                }
                shrinks
            });
            left = (left - fixed).max(0);
            if open.len() == before {
                for &c in &open {
                    need[c] = need[c] * left / sum;
                }
                return;
            }
        }
    }
}
