// SPDX-License-Identifier: Apache-2.0
//! Sharing the slots of a cluster between resource groups: which group's
//! task gets the next free slot.
//!
//! [`SlotShares`] is a pure library: the number of slots, the demand of each
//! group and the clock go in, the group to serve comes out. It starts no
//! task, takes no lock and never asks for a running task to be stopped; a
//! group below its share gets the slots that other tasks give back when they
//! end.
//!
//! Each group has a minimum it gets first when it has work (`minShare`), a
//! limit (`maxShare`), a part of its minimum that is never lent out
//! (`keepIdleShare`) and a weight that divides the rest. `entitle.rs` turns
//! these into the slots each group should hold now, `pick.rs` hands a free
//! slot to a group.

mod amount;
mod entitle;
mod pick;
#[cfg(test)]
mod tests;

use krishiv_exec::WorkloadClass;

use amount::{Amount, UNIT, slots};

/// Most slots a tree shares; a larger total counts as this many, which keeps
/// every product of two amounts inside an `i128`.
const MAX_SLOTS: u32 = 1_000_000;

/// Limit of a group's debt in slot milliseconds (ten slot minutes), so that
/// one very long task does not decide the next hour.
const DEBT_LIMIT_MS: i128 = 10 * 60 * 1000;

/// A whole percentage from 0 to 100.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Percent(u8);

impl Percent {
    /// 0%.
    pub const ZERO: Self = Self(0);
    /// 100%.
    pub const FULL: Self = Self(100);

    /// `percent`, or `None` above 100.
    #[must_use]
    pub fn new(percent: u8) -> Option<Self> {
        (percent <= 100).then_some(Self(percent))
    }

    /// The percentage as a number.
    #[must_use]
    pub fn get(self) -> u8 {
        self.0
    }
}

/// One resource group as the slot sharing sees it, with its subgroups.
///
/// The shares are those of a checked group file. A tree that breaks its rules
/// (minimums above 100% together, for example) still works: the minimums
/// shrink until they fit.
#[derive(Clone, Debug)]
pub struct GroupSpec {
    /// The name among its siblings, without a `.`.
    pub name: String,
    /// Divides what is left after the minimums; 0 counts as 1.
    pub weight: u64,
    /// Slots the group gets first when it has work: a share of the cluster at
    /// the top level, of the parent's minimum below.
    pub min_share: Percent,
    /// Most slots the group holds, also when the cluster is idle: a share of
    /// the cluster at the top level, of the parent's limit below.
    pub max_share: Percent,
    /// Slots never lent out: a share of the cluster at the top level, of the
    /// parent's minimum below. Never more than the group's own minimum.
    pub keep_idle_share: Percent,
    /// Who is served first among groups that are all below their share.
    pub class: WorkloadClass,
    /// The subgroups; only a group without any runs tasks.
    pub children: Vec<GroupSpec>,
}

impl GroupSpec {
    /// A leaf with weight 1, no minimum, no limit and the class `interactive`.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            weight: 1,
            min_share: Percent::ZERO,
            max_share: Percent::FULL,
            keep_idle_share: Percent::ZERO,
            class: WorkloadClass::Interactive,
            children: Vec::new(),
        }
    }
}

/// A group of one [`SlotShares`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GroupId(usize);

/// Who gets a free slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    /// Start one ready task of this group; it now counts as running.
    Task(GroupId),
    /// The slot stays empty for the stream being collected for
    /// ([`SlotShares::collect_for_stream`]).
    Stream {
        /// The stream's group.
        group: GroupId,
        /// The stream has all its slots and may start; they now count as held
        /// by it.
        complete: bool,
    },
}

/// What a group has and what it should have ([`SlotShares::view`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GroupView {
    /// Slots its tasks and streams hold.
    pub held: u32,
    /// Tasks ready to run.
    pub ready: u32,
    /// Slots it should hold now.
    pub entitled: f64,
    /// Slots it gets first when it has work.
    pub minimum: f64,
    /// Most slots it may hold.
    pub maximum: u32,
    /// How far it is behind (positive) or ahead of its share, in slot
    /// milliseconds.
    pub debt_ms: f64,
}

/// One group's settings, counters and shares. The counters cover its subtree.
#[derive(Debug)]
struct Node {
    path: String,
    parent: usize,
    children: Vec<usize>,
    weight: i128,
    min_share: Percent,
    max_share: Percent,
    keep_idle_share: Percent,
    class: WorkloadClass,

    /// Slots held by tasks and streams.
    held: i64,
    /// The part of `held` that streams hold.
    streams: i64,
    ready: i64,
    /// All slots of the stream being collected for, on its group and that
    /// group's parents.
    want: i64,
    /// The part of `want` collected so far.
    got: i64,

    /// From the settings and the number of slots alone.
    configured_min: Amount,
    configured_max: Amount,
    configured_keep: Amount,
    max_slots: i64,

    /// From the demand too (`entitle.rs`).
    minimum: Amount,
    kept: Amount,
    entitled: Amount,
    /// The sum of (entitled - held) x milliseconds.
    debt: i128,
}

impl Node {
    /// The slots steps 0 to 2 count: a stream being collected for counts
    /// whole, or its group's freed slots would go back to the group's own
    /// tasks for ever.
    fn counted(&self) -> i64 {
        self.held + self.want
    }

    /// The slots that are really taken: `maxShare`, kept slots and debt.
    fn taken(&self) -> i64 {
        self.held + self.got
    }

    fn demand(&self) -> i64 {
        self.counted() + self.ready
    }
}

/// The groups of a cluster and what each may hold.
///
/// Time is in milliseconds of any clock that does not go back; a step back
/// counts as no time.
#[derive(Debug)]
pub struct SlotShares {
    /// The cluster itself, then the groups, parents before their children.
    nodes: Vec<Node>,
    total: i64,
    now_ms: u64,
    /// The demand or the number of slots changed since the last `entitle`.
    stale: bool,
    /// The group of the stream being collected for.
    collecting: Option<usize>,
}

impl SlotShares {
    /// The tree of `roots`, with no slots and no demand.
    #[must_use]
    pub fn new(roots: &[GroupSpec], now_ms: u64) -> Self {
        let cluster = GroupSpec {
            min_share: Percent::FULL,
            ..GroupSpec::new("")
        };
        let mut shares = Self {
            nodes: Vec::new(),
            total: 0,
            now_ms,
            stale: true,
            collecting: None,
        };
        shares.push(&cluster, String::new(), 0, 1);
        shares.push_children(roots, 0);
        shares
    }

    fn push(&mut self, spec: &GroupSpec, path: String, parent: usize, weight: i128) -> usize {
        self.nodes.push(Node {
            path,
            parent,
            children: Vec::new(),
            weight,
            min_share: spec.min_share,
            max_share: spec.max_share,
            keep_idle_share: spec.keep_idle_share,
            class: spec.class,
            held: 0,
            streams: 0,
            ready: 0,
            want: 0,
            got: 0,
            configured_min: 0,
            configured_max: 0,
            configured_keep: 0,
            max_slots: 1,
            minimum: 0,
            kept: 0,
            entitled: 0,
            debt: 0,
        });
        self.nodes.len() - 1
    }

    fn push_children(&mut self, specs: &[GroupSpec], parent: usize) {
        // Weights above 32 bits shrink together, so that products stay exact.
        let largest = specs.iter().map(|s| s.weight).max().unwrap_or(1);
        let shift = 32_u32.saturating_sub(largest.leading_zeros());
        for spec in specs {
            let path = if parent == 0 {
                spec.name.clone()
            } else {
                format!("{}.{}", self.nodes[parent].path, spec.name)
            };
            let weight = i128::from((spec.weight >> shift).max(1));
            let idx = self.push(spec, path, parent, weight);
            self.nodes[parent].children.push(idx);
            self.push_children(&spec.children, idx);
        }
    }

    /// The group with this dotted path, such as `root.etl`.
    #[must_use]
    pub fn group(&self, path: &str) -> Option<GroupId> {
        let found = self.nodes.iter().skip(1).position(|n| n.path == path);
        found.map(|i| GroupId(i + 1))
    }

    /// The dotted path of `group`.
    #[must_use]
    pub fn path(&self, group: GroupId) -> Option<&str> {
        self.nodes.get(group.0).map(|n| n.path.as_str())
    }

    /// Sets the number of slots of all active workers, those held by streams
    /// included.
    pub fn set_total(&mut self, now_ms: u64, total: u32) {
        self.advance(now_ms);
        self.total = i64::from(total.min(MAX_SLOTS));
        self.configure();
        self.stale = true;
    }

    /// Sets how many tasks of `group` could start now. False, and no change,
    /// for a group that has subgroups.
    pub fn set_ready(&mut self, now_ms: u64, group: GroupId, ready: u32) -> bool {
        let Some(leaf) = self.leaf(group) else {
            return false;
        };
        let delta = i64::from(ready) - self.nodes[leaf].ready;
        if delta != 0 {
            self.advance(now_ms);
            self.climb(leaf, |n| n.ready += delta);
            self.stale = true;
        }
        true
    }

    /// Counts `tasks` of `group` that already run without a grant of
    /// [`SlotShares::next_grant`], as after a change of leader. False, and no
    /// change, for a group that has subgroups.
    pub fn add_running(&mut self, now_ms: u64, group: GroupId, tasks: u32) -> bool {
        self.add_held(now_ms, group, tasks, false)
    }

    /// A task of `group` ended, or its worker no longer counts. False, and no
    /// change, when the group runs no task.
    pub fn task_ended(&mut self, now_ms: u64, group: GroupId) -> bool {
        self.remove_held(now_ms, group, 1, false)
    }

    /// Counts the `slots` of a stream of `group` that already runs. False, and
    /// no change, for a group that has subgroups.
    pub fn add_stream(&mut self, now_ms: u64, group: GroupId, slots: u32) -> bool {
        self.add_held(now_ms, group, slots, true)
    }

    /// A stream of `group` gave back its `slots`. False, and no change, when
    /// the group's streams hold fewer.
    pub fn stream_ended(&mut self, now_ms: u64, group: GroupId, slots: u32) -> bool {
        self.remove_held(now_ms, group, slots, true)
    }

    fn add_held(&mut self, now_ms: u64, group: GroupId, slots: u32, stream: bool) -> bool {
        let Some(leaf) = self.leaf(group) else {
            return false;
        };
        self.advance(now_ms);
        let slots = i64::from(slots);
        self.climb(leaf, |n| {
            n.held += slots;
            n.streams += if stream { slots } else { 0 };
        });
        self.stale = true;
        true
    }

    fn remove_held(&mut self, now_ms: u64, group: GroupId, slots: u32, stream: bool) -> bool {
        let Some(leaf) = self.leaf(group) else {
            return false;
        };
        let slots = i64::from(slots);
        let node = &self.nodes[leaf];
        let has = if stream {
            node.streams
        } else {
            node.held - node.streams
        };
        if has < slots {
            return false;
        }
        self.advance(now_ms);
        self.climb(leaf, |n| {
            n.held -= slots;
            n.streams -= if stream { slots } else { 0 };
        });
        self.stale = true;
        true
    }

    /// Starts to collect `slots` for a stream of `group`: free slots that no
    /// group needs for its minimum stay empty until the stream has them all.
    /// One stream at a time; false, and no change, while another one is being
    /// collected for, for no slots and for a group that has subgroups. Whether
    /// the stream may start at all is the caller's check.
    pub fn collect_for_stream(&mut self, now_ms: u64, group: GroupId, slots: u32) -> bool {
        let Some(leaf) = self.leaf(group) else {
            return false;
        };
        if self.collecting.is_some() || slots == 0 {
            return false;
        }
        self.advance(now_ms);
        self.climb(leaf, |n| n.want = i64::from(slots));
        self.collecting = Some(leaf);
        self.stale = true;
        true
    }

    /// Stops collecting; the slots collected so far are free again.
    pub fn stop_collecting(&mut self, now_ms: u64) {
        if let Some(leaf) = self.collecting {
            self.advance(now_ms);
            self.climb(leaf, |n| {
                n.want = 0;
                n.got = 0;
            });
            self.collecting = None;
            self.stale = true;
        }
    }

    /// Slots nobody holds and none is collected for a stream.
    #[must_use]
    pub fn free(&self) -> u32 {
        let free = self.total - self.nodes[0].taken();
        u32::try_from(free.max(0)).unwrap_or(u32::MAX)
    }

    /// Hands out one free slot and counts it as taken. `None` when no slot is
    /// free or every free slot is closed to the groups that have work. Call it
    /// until it answers `None`.
    pub fn next_grant(&mut self, now_ms: u64) -> Option<Grant> {
        self.advance(now_ms);
        self.refresh();
        let grant = self.pick()?;
        match grant {
            // One ready task becomes a held slot: the demand, and with it
            // every entitlement, stays the same.
            Grant::Task(GroupId(leaf)) => self.climb(leaf, |n| {
                n.held += 1;
                n.ready -= 1;
            }),
            Grant::Stream {
                group: GroupId(leaf),
                complete: false,
            } => self.climb(leaf, |n| n.got += 1),
            Grant::Stream {
                group: GroupId(leaf),
                complete: true,
            } => {
                self.climb(leaf, |n| {
                    n.held += n.want;
                    n.streams += n.want;
                    n.want = 0;
                    n.got = 0;
                });
                self.collecting = None;
            }
        }
        Some(grant)
    }

    /// What `group` has and what it should have at `now_ms`.
    pub fn view(&mut self, now_ms: u64, group: GroupId) -> Option<GroupView> {
        self.advance(now_ms);
        self.refresh();
        let n = self.nodes.get(group.0)?;
        let count = |v: i64| u32::try_from(v.max(0)).unwrap_or(u32::MAX);
        Some(GroupView {
            held: count(n.held),
            ready: count(n.ready),
            entitled: amount::to_f64(n.entitled),
            minimum: amount::to_f64(n.minimum),
            maximum: count(n.max_slots),
            debt_ms: amount::to_f64(n.debt),
        })
    }

    /// The index of `group` when it is one that runs tasks.
    fn leaf(&self, group: GroupId) -> Option<usize> {
        let node = self.nodes.get(group.0)?;
        (group.0 != 0 && node.children.is_empty()).then_some(group.0)
    }

    /// Changes `leaf` and everything above it, the cluster included.
    fn climb(&mut self, leaf: usize, mut change: impl FnMut(&mut Node)) {
        let mut cur = leaf;
        loop {
            change(&mut self.nodes[cur]);
            if cur == 0 {
                return;
            }
            cur = self.nodes[cur].parent;
        }
    }

    fn refresh(&mut self) {
        if self.stale {
            self.entitle();
            self.stale = false;
        }
    }

    /// Adds the time since the last call to every group's debt, with the
    /// entitlements and slots of that time.
    fn advance(&mut self, now_ms: u64) {
        let passed = i128::from(now_ms.saturating_sub(self.now_ms));
        if passed == 0 {
            return;
        }
        self.refresh();
        self.now_ms = now_ms;
        let limit = DEBT_LIMIT_MS * UNIT;
        for n in self.nodes.iter_mut().skip(1) {
            // An idle group cannot save up time and then take the cluster.
            n.debt = if n.demand() == 0 {
                0
            } else {
                let behind = (n.entitled - slots(n.taken())).saturating_mul(passed);
                n.debt.saturating_add(behind).clamp(-limit, limit)
            };
        }
    }
}
