// SPDX-License-Identifier: Apache-2.0
//! Which exchanges of a query may be pipelined (PRE-9): the rules of the design's §7 over a plan cut into stages.
//!
//! An edge is pipelined only if every rule holds, else it stays blocking and says why. Edges are tried in the order of
//! their stages, the ones next to the scans first; an accepted edge joins its two stages into one group, whose tasks
//! run at the same time. The choice is greedy: an edge taken early can use the slots of a later one.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_exec::physical::{ExchangeId, Partitioning, PhysNode};
use krishiv_scheduler::Stage;

/// What a cluster has for the pipelined stages of one query.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// The task slots of all workers together. The leader runs the last stage outside of them.
    pub slots: u64,
    /// The most bytes that the buffers of one group of connected stages may take.
    pub buffer_total: u64,
    /// The buffer of one pair of producer and consumer tasks when there is room.
    pub pair_most: u64,
    /// The smallest buffer of a pair that is still of use; with less the edge stays blocking.
    pub pair_least: u64,
}

/// Why an edge stays blocking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    /// The producers build a runtime filter that is complete only when they have ended.
    RuntimeFilter,
    /// The reader needs the whole table of a broadcast before it starts.
    Broadcast,
    /// The input is the value of a subquery.
    Subquery,
    /// More than one place reads the exchange.
    Consumers,
    /// The reader needs the producers' rows in order.
    Order,
    /// One of the connected stages needs something that exists only when another of them has ended.
    Dependency,
    /// The connected stages have more tasks than the workers have slots.
    Slots,
    /// The buffers of the connected stages do not fit.
    Buffers,
}

/// One exchange between two stages.
#[derive(Debug, Clone)]
pub struct Edge {
    /// The exchange.
    pub exchange: ExchangeId,
    /// The stage that writes it.
    pub producer: usize,
    /// The stage that reads it.
    pub reader: usize,
    /// The tasks of the producer and of the reader.
    pub tasks: (u64, u64),
    /// The producers aggregate or sort last, so that most of their rows leave when their input has ended: a pipelined
    /// edge saves little time there.
    pub late_rows: bool,
    /// Why it is blocking; empty for a pipelined edge.
    pub blocking: Vec<Reason>,
}

impl Edge {
    /// Whether the reader may start before the producers have ended.
    #[must_use]
    pub fn pipelined(&self) -> bool {
        self.blocking.is_empty()
    }

    fn pairs(&self) -> u64 {
        self.tasks.0.saturating_mul(self.tasks.1)
    }
}

/// The edges of `stages`, whose tasks are counted in `tasks` by stage id.
#[must_use]
pub fn edges(stages: &[Stage], tasks: &[u64], limits: Limits) -> Vec<Edge> {
    let mut reads: BTreeMap<ExchangeId, usize> = BTreeMap::new();
    let mut filters: BTreeMap<_, usize> = BTreeMap::new();
    for stage in stages {
        for n in nodes(stage) {
            match n {
                PhysNode::ExchangeSource { id, .. } => *reads.entry(*id).or_default() += 1,
                PhysNode::Exchange(e) => filters.extend(e.filters.iter().map(|f| (f.id, stage.id))),
                _ => {}
            }
        }
    }
    // What must have ended, or be running, before a stage can end: `(earlier, later)`.
    let mut needs: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut found = Vec::new();
    for stage in stages {
        for n in nodes(stage) {
            if let PhysNode::Scan(s) = n {
                let from = s.runtime_filters.iter().filter_map(|f| filters.get(&f.id));
                needs.extend(from.filter(|&&p| p != stage.id).map(|&p| (p, stage.id)));
            }
        }
        for input in &stage.inputs {
            needs.insert((input.stage, stage.id));
            let count = |id: usize| tasks.get(id).copied().unwrap_or(1);
            let written = stages.iter().find(|s| s.id == input.stage);
            let mut blocking = Vec::new();
            let body = written.map(|s| match s.plan.root() {
                PhysNode::Exchange(e) => {
                    if !e.filters.is_empty() {
                        blocking.push(Reason::RuntimeFilter);
                    }
                    &*e.input
                }
                other => other,
            });
            if input.partitioning == Partitioning::Broadcast {
                blocking.push(Reason::Broadcast);
            }
            if input.subquery {
                blocking.push(Reason::Subquery);
            }
            if reads.get(&input.exchange).copied().unwrap_or(0) > 1 {
                blocking.push(Reason::Consumers);
            }
            // A gather keeps its producers' order, a hash exchange has none; ranges are read one after the other.
            let ordered = match input.partitioning {
                Partitioning::Single => body.is_none_or(keeps_order),
                Partitioning::Range { .. } => true,
                _ => false,
            };
            if ordered {
                blocking.push(Reason::Order);
            }
            found.push(Edge {
                exchange: input.exchange,
                producer: input.stage,
                reader: stage.id,
                tasks: (count(input.stage), count(stage.id)),
                late_rows: body.is_some_and(late_rows),
                blocking,
            });
        }
    }
    found.sort_by_key(|e| (e.producer, e.reader));
    // The last stage runs on the leader and takes no slot of a worker.
    let slots = |s: &Stage| match s.output {
        Some(_) => tasks.get(s.id).copied().unwrap_or(1),
        None => 0,
    };
    let slots = stages.iter().map(|s| (s.id, slots(s))).collect();
    connect(&slots, &needs, &mut found, limits);
    found
}

/// Joins the stages of each edge that has no reason against it yet, as long as the whole group keeps the rules. `slots`
/// has the worker tasks of every stage.
fn connect(
    slots: &BTreeMap<usize, u64>,
    needs: &BTreeSet<(usize, usize)>,
    edges: &mut [Edge],
    limits: Limits,
) {
    let mut group: BTreeMap<usize, usize> = slots.keys().map(|&s| (s, s)).collect();
    let mut pairs: BTreeMap<usize, u64> = BTreeMap::new();
    let mut running = BTreeSet::new();
    for edge in edges.iter_mut().filter(|e| e.blocking.is_empty()) {
        let of = |id: usize| group.get(&id).copied().unwrap_or(id);
        let (from, to) = (of(edge.producer), of(edge.reader));
        let mut joined = group.clone();
        for g in joined.values_mut().filter(|g| **g == from) {
            *g = to;
        }
        let mut with = running.clone();
        with.insert((edge.producer, edge.reader));
        if waits_for_itself(&joined, needs, &with, to) {
            edge.blocking.push(Reason::Dependency);
        }
        let taken: u64 = slots
            .iter()
            .filter(|(id, _)| joined.get(id) == Some(&to))
            .map(|(_, tasks)| tasks)
            .sum();
        if taken > limits.slots {
            edge.blocking.push(Reason::Slots);
        }
        let buffers = [from, to]
            .iter()
            .filter_map(|g| pairs.get(g))
            .sum::<u64>()
            .saturating_add(edge.pairs());
        if pair_bytes(buffers, limits) < limits.pair_least {
            edge.blocking.push(Reason::Buffers);
        }
        if edge.blocking.is_empty() {
            group = joined;
            running = with;
            pairs.remove(&from);
            pairs.insert(to, buffers);
        }
    }
}

/// The buffer of one pair when a group has `pairs` of them.
#[must_use]
pub fn pair_bytes(pairs: u64, limits: Limits) -> u64 {
    limits.pair_most.min(limits.buffer_total / pairs.max(1))
}

/// Whether a stage of group `g` needs something that another stage of the group has only at its end: over a need inside
/// the group that is no pipelined edge, or over stages outside of it. `running` are the pipelined edges.
fn waits_for_itself(
    group: &BTreeMap<usize, usize>,
    needs: &BTreeSet<(usize, usize)>,
    running: &BTreeSet<(usize, usize)>,
    g: usize,
) -> bool {
    let of = |id: usize| group.get(&id).copied().unwrap_or(id);
    let waits: Vec<(usize, usize)> = needs
        .iter()
        .filter(|n| !running.contains(n))
        .map(|&(a, b)| (of(a), of(b)))
        .collect();
    let mut seen = BTreeSet::new();
    let mut next = vec![g];
    while let Some(at) = next.pop() {
        for &(_, to) in waits.iter().filter(|w| w.0 == at) {
            if to == g {
                return true;
            }
            if seen.insert(to) {
                next.push(to);
            }
        }
    }
    false
}

/// Every node of a stage, with its shared plans.
fn nodes(stage: &Stage) -> Vec<&PhysNode> {
    let mut todo: Vec<&PhysNode> = stage.plan.roots().collect();
    let mut out = Vec::new();
    while let Some(n) = todo.pop() {
        todo.extend(n.children());
        out.push(n);
    }
    out
}

/// Whether the rows of `n` may have an order that a gather must keep. Unknown operators count as ordered.
fn keeps_order(n: &PhysNode) -> bool {
    match n {
        PhysNode::Scan(_) | PhysNode::OneRow | PhysNode::Aggregate { .. } => false,
        PhysNode::ExchangeSource { partitioning, .. } => {
            matches!(
                partitioning,
                Partitioning::Single | Partitioning::Range { .. }
            )
        }
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Limit { input, .. } => keeps_order(input),
        PhysNode::HashJoin(j) => keeps_order(&j.probe),
        _ => true,
    }
}

/// Whether `n` ends in an operator that holds its rows back, but for filters, projections and limits after it.
fn late_rows(n: &PhysNode) -> bool {
    match n {
        PhysNode::Aggregate { .. }
        | PhysNode::Sort { .. }
        | PhysNode::TopN { .. }
        | PhysNode::Window { .. } => true,
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Limit { input, .. } => late_rows(input),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOMY: Limits = Limits {
        slots: 100,
        buffer_total: 1 << 30,
        pair_most: 1 << 20,
        pair_least: 64 << 10,
    };

    /// Stages `0..tasks.len()`, the last one on the leader; `(producer, reader, reason)` per exchange.
    fn run(
        tasks: &[u64],
        exchanges: &[(usize, usize, Option<Reason>)],
        filters: &[(usize, usize)],
        limits: Limits,
    ) -> Vec<Vec<Reason>> {
        let last = tasks.len() - 1;
        let slots = tasks
            .iter()
            .enumerate()
            .map(|(id, &n)| (id, if id == last { 0 } else { n }))
            .collect();
        let mut edges: Vec<Edge> = exchanges
            .iter()
            .map(|&(producer, reader, reason)| Edge {
                exchange: ExchangeId(producer as u64),
                producer,
                reader,
                tasks: (tasks[producer], tasks[reader]),
                late_rows: false,
                blocking: reason.into_iter().collect(),
            })
            .collect();
        let needs = exchanges
            .iter()
            .map(|e| (e.0, e.1))
            .chain(filters.iter().copied())
            .collect();
        connect(&slots, &needs, &mut edges, limits);
        edges.into_iter().map(|e| e.blocking).collect()
    }

    #[test]
    fn a_chain_with_room_is_pipelined() {
        let got = run(&[4, 4, 1], &[(0, 1, None), (1, 2, None)], &[], ROOMY);
        assert_eq!(got, [vec![], vec![]]);
    }

    #[test]
    fn a_group_never_has_more_tasks_than_slots() {
        let limits = Limits { slots: 8, ..ROOMY };
        // 0 and 1 fill the slots; 2 would be the ninth task, but 3 runs on the leader.
        let edges = [(0, 1, None), (1, 2, None), (2, 3, None)];
        let got = run(&[4, 4, 1, 1], &edges, &[], limits);
        assert_eq!(got, [vec![], vec![Reason::Slots], vec![]]);
    }

    #[test]
    fn buffers_shrink_and_then_refuse() {
        let limits = Limits {
            buffer_total: 1 << 20,
            ..ROOMY
        };
        assert_eq!(pair_bytes(1, limits), 1 << 20);
        assert_eq!(pair_bytes(16, limits), 64 << 10);
        assert_eq!(run(&[4, 4, 1], &[(0, 1, None)], &[], limits), [vec![]]);
        // The four pairs of the second edge share the total with the 16 of the first.
        let got = run(&[4, 4, 1], &[(0, 1, None), (1, 2, None)], &[], limits);
        assert_eq!(got, [vec![], vec![Reason::Buffers]]);
    }

    #[test]
    fn a_filter_between_connected_stages_is_a_wait() {
        // 0 and 1 are read by 2, and 1 uses a filter that 0 makes. With 0 -> 2 pipelined, 0 would wait for 2 to read,
        // 2 for the end of 1, and 1 for the filter. Once 0 -> 2 blocks, 1 -> 2 has nothing to wait for.
        let edges = [(0, 2, None), (1, 2, None), (2, 3, None)];
        let got = run(&[2, 2, 2, 1], &edges, &[(0, 1)], ROOMY);
        assert_eq!(got, [vec![Reason::Dependency], vec![], vec![]]);
    }

    #[test]
    fn a_wait_over_another_group_is_found() {
        // 1 waits for 0 (a filter), 2 for 1 (a broadcast), and 3 reads 0 and 2. So 0 -> 3 must block: 3 would wait
        // for 2 while 0 waits for 3 to read. Once it blocks, 2 -> 3 has nothing to wait for.
        let edges = [
            (0, 3, None),
            (1, 2, Some(Reason::Broadcast)),
            (2, 3, None),
            (3, 4, None),
        ];
        let got = run(&[2, 2, 2, 2, 1], &edges, &[(0, 1)], ROOMY);
        let broadcast = vec![Reason::Broadcast];
        assert_eq!(got, [vec![Reason::Dependency], broadcast, vec![], vec![]]);
        // The blocking read of a stage that waits for the group itself is just as bad.
        let edges = [
            (0, 3, None),
            (1, 2, Some(Reason::Broadcast)),
            (2, 3, Some(Reason::Broadcast)),
            (3, 4, None),
        ];
        let got = run(&[2, 2, 2, 2, 1], &edges, &[(0, 1)], ROOMY);
        assert_eq!(got[0], [Reason::Dependency]);
    }
}
