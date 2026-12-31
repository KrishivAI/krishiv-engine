// SPDX-License-Identifier: Apache-2.0
//! Slot sharing on a simulated clock: tasks start by [`SlotShares::next_grant`]
//! and end after their length, nothing sleeps and every run is the same.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use krishiv_exec::WorkloadClass;

use super::amount::{UNIT, ceil, floor, slots};
use super::{Grant, GroupId, GroupSpec, MAX_SLOTS, Percent, SlotShares};

const MINUTE: u64 = 60_000;

fn pct(p: u8) -> Percent {
    Percent::new(p).unwrap()
}

/// `name` with weight, `minShare`, `maxShare` and `keepIdleShare`.
fn group(name: &str, weight: u64, min: u8, max: u8, keep: u8) -> GroupSpec {
    GroupSpec {
        weight,
        min_share: pct(min),
        max_share: pct(max),
        keep_idle_share: pct(keep),
        ..GroupSpec::new(name)
    }
}

fn parent(spec: GroupSpec, children: Vec<GroupSpec>) -> GroupSpec {
    GroupSpec { children, ..spec }
}

/// A small generator with a fixed seed (xorshift64*).
struct Rng(u64);

impl Rng {
    fn below<T: TryFrom<u64>>(&mut self, n: u64) -> T {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let value = (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n;
        T::try_from(value).ok().unwrap()
    }
}

/// A cluster whose groups have endless work while they are `busy`.
struct Sim {
    shares: SlotShares,
    now: u64,
    running: BinaryHeap<Reverse<(u64, usize)>>,
    /// Task length by group, 0 while the group is idle.
    length: Vec<u64>,
    /// Slot milliseconds of finished time by group.
    used: Vec<u64>,
    rng: Rng,
}

impl Sim {
    fn new(roots: &[GroupSpec], total: u32) -> Self {
        let mut shares = SlotShares::new(roots, 0);
        shares.set_total(0, total);
        let groups = shares.nodes.len();
        Self {
            shares,
            now: 0,
            running: BinaryHeap::new(),
            length: vec![0; groups],
            used: vec![0; groups],
            rng: Rng(0x9E37_79B9_7F4A_7C15),
        }
    }

    fn id(&self, path: &str) -> GroupId {
        self.shares.group(path).unwrap()
    }

    fn held(&mut self, path: &str) -> u32 {
        let id = self.id(path);
        self.shares.view(self.now, id).unwrap().held
    }

    fn entitled(&mut self, path: &str) -> f64 {
        let id = self.id(path);
        self.shares.view(self.now, id).unwrap().entitled
    }

    /// Endless tasks of `length` ms from now on; 0 ends the work.
    fn busy(&mut self, path: &str, length: u64) {
        let id = self.id(path);
        self.length[id.0] = length;
        let ready = if length == 0 { 0 } else { 1000 };
        assert!(self.shares.set_ready(self.now, id, ready));
    }

    /// Hands out every slot that can be handed out.
    fn hand_out(&mut self) {
        while let Some(grant) = self.shares.next_grant(self.now) {
            let Grant::Task(g) = grant else { continue };
            // Lengths differ by up to a fifth, or all tasks end together.
            let length = self.length[g.0];
            let length = length + self.rng.below::<u64>(length / 5 + 1);
            self.running.push(Reverse((self.now + length, g.0)));
            self.used[g.0] += length;
            assert!(self.shares.set_ready(self.now, g, 1000));
        }
    }

    /// Ends the next task and hands out its slot; its group.
    fn step(&mut self) -> usize {
        let Reverse((end, g)) = self.running.pop().unwrap();
        self.now = end;
        assert!(self.shares.task_ended(end, GroupId(g)));
        self.hand_out();
        g
    }

    fn run_until(&mut self, end: u64) {
        self.hand_out();
        while self.running.peek().is_some_and(|Reverse((t, _))| *t <= end) {
            self.step();
        }
        self.now = end;
    }

    /// The group's part of all slot time so far.
    fn part(&self, path: &str, total: u32) -> f64 {
        let id = self.id(path).0;
        let open: u64 = self
            .running
            .iter()
            .filter(|Reverse((_, g))| *g == id)
            .map(|Reverse((end, _))| end - self.now)
            .sum();
        (self.used[id] - open) as f64 / (self.now * u64::from(total)) as f64
    }
}

#[test]
fn weights_divide_the_slot_time() {
    for total in [5, 16, 64] {
        for (heavy, light) in [(5_000, 5_000), (1_000, 30_000), (30_000, 1_000)] {
            let mut sim = Sim::new(&[group("a", 3, 0, 100, 0), group("b", 1, 0, 100, 0)], total);
            sim.busy("a", heavy);
            sim.busy("b", light);
            sim.run_until(10 * MINUTE);
            let (a, b) = (sim.part("a", total), sim.part("b", total));
            let case = format!("{total} slots, tasks of {heavy} and {light} ms: {a} and {b}");
            assert!((a / 0.75 - 1.0).abs() < 0.1, "{case}");
            assert!((b / 0.25 - 1.0).abs() < 0.1, "{case}");
        }
    }
}

#[test]
fn the_minimum_comes_before_the_class() {
    // 16 slots: `people` has weight 3, `etl` a quarter as its minimum.
    let etl = GroupSpec {
        class: WorkloadClass::Batch,
        ..group("etl", 1, 25, 100, 0)
    };
    let mut shares = SlotShares::new(&[group("people", 3, 0, 100, 0), etl], 0);
    let (people, etl) = (GroupId(1), GroupId(2));
    shares.set_total(0, 16);
    assert!(shares.add_running(0, people, 5));
    assert!(shares.add_running(0, etl, 2));
    assert!(shares.set_ready(0, people, 100));
    assert!(shares.set_ready(0, etl, 100));
    assert_eq!(shares.view(0, people).unwrap().entitled, 9.0);
    assert_eq!(shares.view(0, etl).unwrap().entitled, 7.0);
    let order: Vec<_> = std::iter::from_fn(|| shares.next_grant(0)).collect();
    let mut expected = vec![Grant::Task(etl); 2];
    expected.extend([Grant::Task(people); 4]);
    expected.extend([Grant::Task(etl); 3]);
    assert_eq!(order, expected);
}

#[test]
fn a_waking_group_reaches_its_minimum_and_keeps_it() {
    for total in [5_u32, 16, 64] {
        let mut sim = Sim::new(
            &[group("a", 9, 0, 100, 0), group("b", 1, 25, 100, 0)],
            total,
        );
        sim.busy("a", 30_000);
        sim.run_until(MINUTE);
        assert_eq!(sim.held("a"), total);
        sim.busy("b", 30_000);
        let minimum = total / 4;
        for ended in 1..=minimum {
            sim.step();
            assert_eq!(sim.held("b"), ended, "{total} slots");
        }
        let (start, before) = (sim.now, sim.part("b", total) * sim.now as f64);
        while sim.now < start + 10 * MINUTE {
            sim.step();
            assert!(sim.held("b") >= minimum, "{total} slots");
        }
        let part = (sim.part("b", total) * sim.now as f64 - before) / (sim.now - start) as f64;
        // One task of the other group may still be in the way at each end.
        assert!(part > 0.24, "{total} slots: {part}");
    }
}

#[test]
fn an_idle_hour_saves_nothing_up() {
    let mut sim = Sim::new(&[group("a", 1, 0, 100, 0), group("b", 1, 0, 100, 0)], 16);
    sim.busy("a", 1_000);
    sim.run_until(60 * MINUTE);
    sim.busy("b", 1_000);
    sim.run_until(61 * MINUTE);
    for _ in 0..500 {
        sim.step();
        assert!(sim.held("b") <= 9, "{} slots", sim.held("b"));
        assert!(sim.held("b") >= 7, "{} slots", sim.held("b"));
    }
}

#[test]
fn kept_slots_stay_empty_until_their_group_asks() {
    for (total, kept) in [(1, 0), (5, 1), (16, 2), (64, 7)] {
        let mut sim = Sim::new(
            &[group("people", 1, 10, 100, 10), group("etl", 1, 0, 100, 0)],
            total,
        );
        sim.busy("etl", 5_000);
        sim.hand_out();
        while sim.now < 10 * MINUTE {
            assert_eq!(sim.shares.free(), kept, "{total} slots");
            sim.step();
        }
        let people = sim.id("people");
        assert!(sim.shares.set_ready(sim.now, people, 1));
        let grant = sim.shares.next_grant(sim.now);
        assert_eq!(grant, (kept > 0).then_some(Grant::Task(people)), "{total}");
    }
}

#[test]
fn a_child_that_keeps_slots_does_not_raise_its_parent() {
    // `a` has 8 of 16 slots as its minimum; its child `quiet` keeps 4 of them.
    let a = parent(
        group("a", 1, 50, 100, 0),
        vec![group("quiet", 1, 50, 100, 50), group("loud", 1, 0, 100, 0)],
    );
    let mut sim = Sim::new(&[a, group("b", 1, 50, 100, 0)], 16);
    sim.busy("a.loud", 1_000);
    sim.busy("b", 1_000);
    sim.run_until(MINUTE);
    for _ in 0..200 {
        sim.step();
        assert_eq!((sim.held("a.loud"), sim.held("b")), (4, 8));
        assert_eq!(sim.shares.free(), 4);
    }
    assert_eq!((sim.entitled("a"), sim.entitled("b")), (4.0, 8.0));
}

#[test]
fn a_limit_holds_in_an_idle_cluster() {
    let a = parent(
        group("a", 1, 0, 50, 0),
        vec![group("x", 1, 0, 50, 0), group("y", 1, 0, 100, 0)],
    );
    let mut sim = Sim::new(&[a, group("b", 1, 0, 1, 0)], 16);
    sim.busy("a.x", 1_000);
    sim.hand_out();
    assert_eq!(sim.held("a.x"), 4);
    sim.busy("a.y", 1_000);
    // 1% of 16 slots is less than one; a group always may run one task.
    sim.busy("b", 1_000);
    sim.run_until(MINUTE);
    assert_eq!((sim.held("a"), sim.held("b")), (8, 1));
}

#[test]
fn minimums_below_fit_the_whole_slots_of_the_limit() {
    // 24% of 10 slots is 2.4; the limit is 2 whole slots, so the two halves
    // of the minimum shrink from 1.2 to 1.
    let a = parent(
        group("a", 1, 24, 24, 0),
        vec![group("x", 1, 50, 100, 0), group("y", 1, 50, 100, 0)],
    );
    let mut sim = Sim::new(&[a, group("b", 1, 0, 100, 0)], 10);
    for path in ["a.x", "a.y", "b"] {
        sim.busy(path, 1_000);
    }
    assert_eq!((sim.entitled("a"), sim.entitled("b")), (2.0, 8.0));
    assert_eq!((sim.entitled("a.x"), sim.entitled("a.y")), (1.0, 1.0));
}

#[test]
fn a_stream_collects_the_slots_its_own_group_gives_back() {
    let mut sim = Sim::new(&[group("a", 1, 50, 100, 0), group("b", 1, 50, 100, 0)], 16);
    let a = sim.id("a");
    sim.busy("a", 30_000);
    sim.busy("b", 30_000);
    sim.hand_out();
    assert_eq!((sim.held("a"), sim.held("b")), (8, 8));
    let longest = sim.running.iter().map(|Reverse((end, _))| *end).max();
    assert!(sim.shares.collect_for_stream(sim.now, a, 4));
    assert!(
        !sim.shares.collect_for_stream(sim.now, a, 4),
        "one at a time"
    );
    while sim.shares.collecting.is_some() {
        sim.step();
        assert_eq!(sim.held("b"), 8);
    }
    assert!(Some(sim.now) <= longest);
    assert_eq!(sim.shares.nodes[a.0].streams, 4);
    // Four for the stream, four for the group's tasks, eight for the other.
    for _ in 0..100 {
        sim.step();
        assert_eq!((sim.held("a"), sim.held("b")), (8, 8));
    }
    assert!(!sim.shares.stream_ended(sim.now, a, 5));
    assert!(sim.shares.stream_ended(sim.now, a, 4));
}

#[test]
fn stopping_a_collection_frees_its_slots() {
    let mut shares = SlotShares::new(&[group("a", 1, 0, 100, 0)], 0);
    let a = GroupId(1);
    shares.set_total(0, 4);
    assert!(shares.add_running(0, a, 2));
    assert!(shares.collect_for_stream(0, a, 3));
    for _ in 0..2 {
        let empty = Grant::Stream {
            group: a,
            complete: false,
        };
        assert_eq!(shares.next_grant(0), Some(empty));
    }
    assert_eq!((shares.next_grant(0), shares.free()), (None, 0));
    shares.stop_collecting(0);
    assert_eq!(shares.free(), 2);
}

#[test]
fn minimums_shrink_around_running_streams() {
    let roots = [
        group("streaming", 1, 0, 50, 0),
        group("people", 1, 60, 100, 60),
    ];
    let mut shares = SlotShares::new(&roots, 0);
    let (streaming, people) = (GroupId(1), GroupId(2));
    shares.set_total(0, 16);
    assert!(shares.add_stream(0, streaming, 4));
    assert_eq!(shares.view(0, people).unwrap().minimum, 9.6);
    shares.set_total(1, 8);
    assert_eq!(shares.view(1, people).unwrap().minimum, 4.0);
    assert!(shares.set_ready(1, people, 9));
    for _ in 0..4 {
        assert_eq!(shares.next_grant(1), Some(Grant::Task(people)));
    }
    assert_eq!(shares.next_grant(1), None);
}

#[test]
fn only_a_leaf_counts_tasks() {
    let a = parent(group("a", 1, 0, 100, 0), vec![group("x", 1, 0, 100, 0)]);
    let mut shares = SlotShares::new(&[a], 0);
    shares.set_total(0, 4);
    let a = shares.group("a").unwrap();
    let x = shares.group("a.x").unwrap();
    assert_eq!(shares.path(x), Some("a.x"));
    assert_eq!(shares.group(""), None);
    assert!(!shares.set_ready(0, a, 1));
    assert!(!shares.add_running(0, a, 1));
    assert!(!shares.collect_for_stream(0, a, 1));
    assert!(!shares.task_ended(0, x), "nothing runs");
    assert!(shares.set_ready(0, x, 1));
    assert_eq!(shares.next_grant(0), Some(Grant::Task(x)));
    assert_eq!(shares.view(0, a).unwrap().held, 1);
}

#[test]
fn extreme_input_does_not_overflow() {
    let wide: Vec<GroupSpec> = (0..300)
        .map(|i| group(&format!("g{i}"), u64::MAX - i, 100, 100, 100))
        .collect();
    let mut shares = SlotShares::new(&wide, 0);
    shares.set_total(0, u32::MAX);
    assert_eq!(shares.free(), MAX_SLOTS);
    for i in 1..=300 {
        assert!(shares.set_ready(0, GroupId(i), u32::MAX));
        assert!(shares.add_stream(0, GroupId(i), u32::MAX));
    }
    assert_eq!(shares.next_grant(u64::MAX), None);
    shares.set_total(u64::MAX, 0);
    assert_eq!(shares.next_grant(0), None);
}

/// Up to three levels; the minimums among siblings stay within 100%.
fn random_groups(rng: &mut Rng, depth: u32) -> Vec<GroupSpec> {
    let count = 1 + rng.below::<u32>(4);
    let mut left = 100_u8;
    (0..count)
        .map(|i| {
            let min = if rng.below::<u64>(2) == 0 {
                0
            } else {
                rng.below(u64::from(left) + 1)
            };
            left -= min;
            let max = if rng.below::<u64>(3) == 0 {
                min.max(1) + rng.below::<u8>(u64::from(101 - min.max(1)))
            } else {
                100
            };
            let keep = if rng.below::<u64>(2) == 0 {
                0
            } else {
                rng.below(u64::from(min) + 1)
            };
            let class = [
                WorkloadClass::Interactive,
                WorkloadClass::Agent,
                WorkloadClass::Batch,
                WorkloadClass::Background,
            ][rng.below::<usize>(4)];
            let children = if depth > 0 && rng.below::<u64>(3) == 0 {
                random_groups(rng, depth - 1)
            } else {
                Vec::new()
            };
            let name = format!("g{i}");
            GroupSpec {
                class,
                children,
                ..group(&name, 1 + rng.below::<u64>(5), min, max, keep)
            }
        })
        .collect()
}

/// Slots of `node` that nobody may use but the groups in it, written out from
/// the rule and not from the code under test.
fn kept_idle(s: &SlotShares, node: usize) -> i128 {
    let n = &s.nodes[node];
    let below: i128 = n.children.iter().map(|c| kept_idle(s, *c)).sum();
    below.max(n.kept - slots(n.held + n.got)).max(0)
}

fn path_to(s: &SlotShares, leaf: usize) -> Vec<usize> {
    let mut path = vec![leaf];
    while path[path.len() - 1] != 0 {
        path.push(s.nodes[path[path.len() - 1]].parent);
    }
    path
}

/// Kept slots beside the path from `leaf` up to `top`.
fn kept_beside(s: &SlotShares, leaf: usize, top: usize) -> i64 {
    let path = path_to(s, leaf);
    let mut sum = 0;
    for pair in path.windows(2) {
        if pair[0] == top {
            break;
        }
        let siblings = s.nodes[pair[1]].children.iter().filter(|c| **c != pair[0]);
        sum += siblings.map(|c| kept_idle(s, *c)).sum::<i128>();
    }
    ceil(sum)
}

/// Whether a free slot is open to `leaf`.
fn is_open(s: &SlotShares, leaf: usize) -> bool {
    let path = path_to(s, leaf);
    let within = path[..path.len() - 1]
        .iter()
        .all(|g| s.nodes[*g].held + s.nodes[*g].got < s.nodes[*g].max_slots);
    let kept = kept_beside(s, leaf, 0).min(s.total - 1);
    within && s.nodes[leaf].ready > 0 && i64::from(s.free()) > kept
}

/// Whether `leaf` is in a group below its minimum.
fn is_waiting(s: &SlotShares, leaf: usize) -> bool {
    let path = path_to(s, leaf);
    path[..path.len() - 1].iter().any(|&g| {
        let n = &s.nodes[g];
        n.held + n.want + kept_beside(s, leaf, g) < floor(n.minimum)
    })
}

fn check_entitlements(s: &SlotShares) {
    for (i, n) in s.nodes.iter().enumerate() {
        let sum: i128 = n.children.iter().map(|c| s.nodes[*c].entitled).sum();
        // Streams keep their slots, also when the cluster shrinks below them.
        let most = n.entitled.max(slots(n.streams + n.want));
        assert!(sum <= most, "children of {i} get more than it has");
        assert!(i == 0 || n.entitled <= slots(n.demand()));
        assert!(i == 0 || n.streams + n.want > 0 || n.entitled <= slots(n.max_slots));
        assert!(n.kept <= n.minimum && n.minimum >= 0);
    }
}

#[test]
fn a_slot_goes_to_a_group_below_its_minimum_first() {
    let mut rng = Rng(42);
    let mut served_first = 0;
    for tree in 0..400 {
        let roots = random_groups(&mut rng, 2);
        let mut s = SlotShares::new(&roots, 0);
        let leaves: Vec<usize> = (1..s.nodes.len())
            .filter(|i| s.nodes[*i].children.is_empty())
            .collect();
        let mut now = 0;
        s.set_total(now, 1 + rng.below::<u32>(40));
        for _ in 0..150 {
            now += rng.below::<u64>(3_000);
            let leaf = leaves[rng.below::<usize>(leaves.len() as u64)];
            match rng.below::<u64>(12) {
                0..=3 => assert!(s.set_ready(now, GroupId(leaf), rng.below(30))),
                4 => s.set_total(now, 1 + rng.below::<u32>(40)),
                5 => {
                    let slots = 1 + rng.below::<u32>(4);
                    s.collect_for_stream(now, GroupId(leaf), slots);
                }
                6 => s.stop_collecting(now),
                7 => {
                    let slots = u32::try_from(s.nodes[leaf].streams).unwrap();
                    assert!(s.stream_ended(now, GroupId(leaf), slots));
                }
                _ => {
                    s.task_ended(now, GroupId(leaf));
                }
            }
            loop {
                s.refresh();
                check_entitlements(&s);
                let open: Vec<usize> = leaves.iter().copied().filter(|l| is_open(&s, *l)).collect();
                let waiting: Vec<usize> = open
                    .iter()
                    .copied()
                    .filter(|l| is_waiting(&s, *l))
                    .collect();
                let Some(grant) = s.next_grant(now) else {
                    assert!(
                        open.is_empty(),
                        "tree {tree}: a slot stays empty for no reason"
                    );
                    break;
                };
                match grant {
                    Grant::Task(g) => {
                        assert!(open.contains(&g.0), "tree {tree}: not open to {g:?}");
                        if !waiting.is_empty() {
                            served_first += 1;
                            assert!(waiting.contains(&g.0), "tree {tree}: {g:?} is not below");
                        }
                    }
                    Grant::Stream { .. } => {
                        assert!(waiting.is_empty(), "tree {tree}: a stream before a minimum");
                    }
                }
                // The counters of a parent are those of its children.
                for n in s.nodes.iter().filter(|n| !n.children.is_empty()) {
                    let sum: i64 = n.children.iter().map(|c| s.nodes[*c].held).sum();
                    assert_eq!(n.held, sum);
                }
            }
        }
    }
    assert!(
        served_first > 1_000,
        "only {served_first} grants tested the rule"
    );
}

#[test]
fn amounts_round_exactly() {
    assert_eq!((floor(UNIT * 2), ceil(UNIT * 2)), (2, 2));
    assert_eq!((floor(UNIT * 2 + 1), ceil(UNIT * 2 + 1)), (2, 3));
    assert_eq!((floor(-1), ceil(-1)), (-1, 0));
    // Around the end of 64 bits.
    for n in [18_446_744, 18_446_745, i64::from(u32::MAX)] {
        assert_eq!((floor(slots(n)), ceil(slots(n))), (n, n));
        assert_eq!((floor(slots(n) - 1), ceil(slots(n) + 1)), (n - 1, n + 1));
    }
    assert_eq!(Percent::new(101), None);
}
