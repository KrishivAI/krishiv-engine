// SPDX-License-Identifier: Apache-2.0
//! Estimated memory of a planned node (MEM-EST, design 4.1-4.2): its peak
//! when nothing spills and the least it needs to finish by spilling. The
//! sizes come from the operators' own size functions (`sort_estimate`,
//! `hash_build_estimate`), never from copies of their constants, so a
//! layout change moves the estimate too. Estimates never change a plan.

use krishiv_optimizer::{RowBytes, row_bytes_of};
use krishiv_plan::{AttrId, LogicalPlan};
use krishiv_types::DataType;

use super::build::{Planned, Planner};
use super::explain::ExplainNode;
use crate::aggregate::{AggregateInput, aggregate_estimate};
use crate::context::ExecConfig;
use crate::error::Result;
use crate::physical::{AggregatePlan, PhysNode, aggregate_spec};

/// What an estimate was made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemoryBasis {
    /// Every table below has statistics, and the row counts and widths used are theirs.
    Statistics,
    /// A table below has no statistics, or a group or partition count is a default guess.
    Default,
}

/// A node's estimated memory (design 4.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryEstimate {
    /// The estimated peak if nothing spills, in bytes.
    pub peak_bytes: u64,
    /// What the node needs to finish by spilling, in bytes; `peak_bytes`
    /// where it cannot spill. Per-node minimums overlap: size a pod from the
    /// query total, never from node numbers.
    pub min_bytes: u64,
    /// What the estimate was made from.
    pub basis: MemoryBasis,
    /// A term of unknown size is in it (a UDAF, nested values without a
    /// length statistic, a skewed partition), so the real peak may be higher.
    pub lower_bound: bool,
}

impl MemoryEstimate {
    /// An estimate of `(peak, min)` bytes; `min` is capped at `peak`.
    #[must_use]
    pub fn new((peak_bytes, min_bytes): (u64, u64), basis: MemoryBasis, lower_bound: bool) -> Self {
        Self {
            peak_bytes,
            min_bytes: min_bytes.min(peak_bytes),
            basis,
            lower_bound,
        }
    }
}

/// What an estimate is made for (design 4.3): the drivers and memory limit
/// of the process that will run the query, which need not be the one that
/// plans it. [`Self::this_process`] by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryTarget {
    /// Drivers per pipeline (the executor's compute threads).
    pub drivers: usize,
    /// The query's memory limit in bytes, when it has one.
    pub limit: Option<u64>,
}

impl MemoryTarget {
    /// This process: as many drivers as the default executor runs
    /// ([`ExecutorConfig`](crate::ExecutorConfig)'s compute threads), no limit.
    #[must_use]
    pub fn this_process() -> Self {
        Self {
            drivers: crate::ExecutorConfig::default().compute_threads,
            limit: None,
        }
    }

    /// A target of `drivers` drivers (at least 1) and memory limit `limit`.
    #[must_use]
    pub fn new(drivers: usize, limit: Option<u64>) -> Self {
        Self {
            drivers: drivers.max(1),
            limit,
        }
    }
}

impl Default for MemoryTarget {
    fn default() -> Self {
        Self::this_process()
    }
}

/// The estimated memory of a sort-merge join's right-side key groups
/// (design 4.2): each of `drivers` merges keeps one group of up to
/// [`group_bytes_under`](crate::join::group_bytes_under) in memory, which
/// is bounded, so the minimum is the peak.
pub(crate) fn merge_join_estimate(
    configured: usize,
    limit: Option<u64>,
    drivers: usize,
) -> (u64, u64) {
    let limit = limit.map(|l| usize::try_from(l).unwrap_or(usize::MAX));
    let group = crate::join::group_bytes_under(configured, limit, drivers) as u64;
    let peak = group.saturating_mul(drivers.max(1) as u64);
    (peak, peak)
}

/// Estimated rows as a count: at least 0, saturating.
fn row_count(rows: f64) -> u64 {
    if rows.is_finite() && rows > 0.0 {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a positive finite estimate; `as` saturates at u64::MAX"
        )]
        let n = rows.ceil() as u64;
        n
    } else if rows > 0.0 {
        u64::MAX
    } else {
        0
    }
}

/// Whether column `column` of `planned` holds string or binary values.
fn variable(planned: &Planned, column: usize) -> bool {
    use arrow_schema::DataType as Arrow;
    planned.schema.fields().get(column).is_some_and(|f| {
        matches!(
            f.data_type(),
            Arrow::Utf8
                | Arrow::LargeUtf8
                | Arrow::Utf8View
                | Arrow::Binary
                | Arrow::LargeBinary
                | Arrow::BinaryView
        )
    })
}

/// A count as a size in memory, saturating.
fn size(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// An estimated (peak, minimum) of sizes as the estimate's byte counts.
fn sizes_u64((peak, min): (usize, usize)) -> (u64, u64) {
    let wide = |n| u64::try_from(n).unwrap_or(u64::MAX);
    (wide(peak), wide(min))
}

/// Bytes of a row width, rounded up.
fn width_bytes(row: RowBytes) -> usize {
    usize::try_from(row_count(row.bytes)).unwrap_or(usize::MAX)
}

impl Planner<'_> {
    /// The estimated width of the columns `columns` of `planned`, planned
    /// from `plan`: each column's Spark type and the mean value length its
    /// attribute's estimate carries ([`krishiv_optimizer::AttrStats::avg_width`]).
    /// A column the estimate does not know (a computed key, a dictionary
    /// chunk without size statistics) takes its typed default, and the row is
    /// then a lower bound: the real values may be longer.
    pub(super) fn columns_bytes(
        &self,
        plan: &LogicalPlan,
        planned: &Planned,
        columns: impl IntoIterator<Item = usize>,
    ) -> RowBytes {
        let attrs = self.stats.get(plan);
        let typed: Vec<(DataType, Option<f64>)> = columns
            .into_iter()
            .filter_map(|i| {
                let field = planned.schema.fields().get(i)?;
                let t = DataType::from_arrow_field(field).unwrap_or(DataType::Binary);
                let width = planned
                    .layout
                    .get(i)
                    .and_then(|id| attrs?.cols.get(id))
                    .and_then(|a| a.avg_width);
                Some((t, width))
            })
            .collect();
        let mut row = row_bytes_of(typed.iter().map(|(t, w)| (t, *w)));
        row.lower_bound |= row.defaulted;
        row
    }

    /// The estimated memory of a hash join's build (design 4.2): `build`,
    /// planned from `plan`, with its key columns `keys`. A broadcast build
    /// is one copy per process, a partitioned one is split among the drivers:
    /// either way the process holds every row once.
    pub(super) fn hash_build_memory(
        &self,
        plan: &LogicalPlan,
        build: &Planned,
        keys: &[usize],
        payload: bool,
        config: &ExecConfig,
    ) -> MemoryEstimate {
        let key = self.columns_bytes(plan, build, keys.iter().copied());
        // A payload row holds every build column: the key columns are stored
        // again beside the encoded key.
        let columns = if payload { build.layout.len() } else { 0 };
        let payload = self.columns_bytes(plan, build, 0..columns);
        let rows = row_count(self.stats.rows(plan));
        let sizes = crate::join::hash_build_estimate(
            rows,
            width_bytes(key),
            width_bytes(payload),
            config.join_row_layout,
        );
        MemoryEstimate::new(
            sizes,
            self.basis(plan),
            key.lower_bound || payload.lower_bound,
        )
    }

    /// The estimated memory of a sort-merge join's key groups (design 4.2),
    /// for the context's target. It does not depend on rows, so its basis
    /// is the tables'.
    pub(super) fn merge_join_memory(
        &self,
        plan: &LogicalPlan,
        config: &ExecConfig,
    ) -> MemoryEstimate {
        let target = self.cx.memory_target;
        let sizes =
            merge_join_estimate(config.join_merge_buffer_bytes, target.limit, target.drivers);
        MemoryEstimate::new(sizes, self.basis(plan), false)
    }

    /// The estimated memory of a nested-loop join's build (design 4.2):
    /// `build`, planned from `plan`, every column of every row once per
    /// process, plus the match bitmap of a `join_type` returning build rows.
    pub(super) fn nested_loop_memory(
        &self,
        plan: &LogicalPlan,
        build: &Planned,
        join_type: crate::join::JoinType,
    ) -> MemoryEstimate {
        let row = self.columns_bytes(plan, build, 0..build.layout.len());
        let sizes = crate::join::nested_loop_estimate(
            row_count(self.stats.rows(plan)),
            width_bytes(row),
            join_type.builds_preserved(),
        );
        MemoryEstimate::new(sizes, self.basis(plan), row.lower_bound)
    }

    /// The estimated memory of a sort (design 4.2) of `input`, planned from
    /// `plan`, by its key columns `keys`, on the context's target.
    pub(super) fn sort_memory(
        &self,
        plan: &LogicalPlan,
        input: &Planned,
        keys: &[usize],
    ) -> MemoryEstimate {
        let config = ExecConfig::from_config(&self.cx.config);
        let row = self.columns_bytes(plan, input, 0..input.layout.len());
        let key = self.columns_bytes(plan, input, keys.iter().copied());
        let sizes = crate::operators::sort_estimate(
            row_count(self.stats.rows(plan)),
            width_bytes(row),
            width_bytes(key),
            config.batch_size,
            self.cx.memory_target.drivers,
        );
        MemoryEstimate::new(sizes, self.basis(plan), row.lower_bound)
    }

    /// `planned` with the estimated memory (design 4.2) of its window, over
    /// the rows of `plan`; unchanged when its root is no window. The largest
    /// partition is taken as the average one (rows over the distinct
    /// partition keys); the basis is a default when a key has no distinct
    /// count.
    pub(super) fn annotate_window(&self, plan: &LogicalPlan, planned: Planned) -> Result<Planned> {
        let PhysNode::Window { window, .. } = &planned.node else {
            return Ok(planned);
        };
        let rows = size(row_count(self.stats.rows(plan)));
        let attrs = self.stats.get(plan);
        let groups = window
            .partition_by
            .iter()
            .try_fold(1_usize, |all, &column| {
                let id: Option<&AttrId> = planned.layout.get(column);
                id.and_then(|id| attrs?.cols.get(id))
                    .filter(|a| a.ndv_known())
                    .map(|a| all.saturating_mul(size(row_count(a.ndv)).max(1)))
            });
        // The window's input columns: the layout without the function outputs.
        let inputs = planned.layout.len().saturating_sub(window.functions.len());
        let row = self.columns_bytes(plan, &planned, 0..inputs);
        let config = ExecConfig::from_config(&self.cx.config);
        let partition = rows.div_ceil(groups.unwrap_or(1).clamp(1, rows.max(1)));
        let sizes = crate::window::window_estimate(
            window,
            rows,
            partition,
            width_bytes(row),
            config.batch_size,
            self.cx.memory_target.drivers,
        )?;
        let basis = if groups.is_some() {
            self.basis(plan)
        } else {
            MemoryBasis::Default
        };
        let memory = MemoryEstimate::new(
            sizes_u64(sizes),
            basis,
            row.lower_bound || crate::window::window_state_unknown(window),
        );
        let mut planned = planned;
        planned.explain = planned.explain.with_facts(super::NodeFacts {
            memory: Some(memory),
            ..Default::default()
        });
        Ok(planned)
    }

    /// The estimated memory of the aggregation `plan` (design 4.2) over
    /// `input`, planned from `from`, giving the groups of `node`, on the
    /// context's target. The basis is a default when a grouping key has no
    /// distinct count.
    pub(super) fn aggregate_memory(
        &self,
        node: &LogicalPlan,
        from: &LogicalPlan,
        input: &Planned,
        plan: &AggregatePlan,
    ) -> Result<MemoryEstimate> {
        let rows = row_count(self.stats.rows(from));
        let groups = row_count(self.stats.rows(node));
        let attrs = self.stats.get(from);
        let ndv = |column: usize| {
            let id: Option<&AttrId> = input.layout.get(column);
            id.and_then(|id| attrs?.cols.get(id))
                .filter(|a| a.ndv_known())
                .map(|a| row_count(a.ndv))
        };
        let mut lower_bound = false;
        let mut width = |columns: &[usize]| {
            let row = self.columns_bytes(from, input, columns.iter().copied());
            lower_bound |= row.lower_bound;
            width_bytes(row)
        };
        let key_heap = plan
            .group_by
            .iter()
            .filter(|c| variable(input, **c))
            .map(|c| width(&[*c]))
            .sum();
        let arg_widths = plan.aggregates.iter().map(|a| width(&a.args)).collect();
        let distinct = plan
            .aggregates
            .iter()
            .zip(&plan.distinct)
            .filter(|(_, distinct)| **distinct)
            .map(|(a, _)| {
                let values = a.args.first().and_then(|c| ndv(*c));
                let pairs = values.map_or(rows, |v| v.saturating_mul(groups.max(1)).min(rows));
                let mut columns = plan.group_by.clone();
                columns.extend(&a.args);
                (pairs, width(&columns))
            })
            .collect();
        let sizes = AggregateInput {
            rows,
            groups,
            key_heap,
            arg_widths,
            distinct,
            drivers: self.cx.memory_target.drivers,
        };
        let spec = aggregate_spec(&input.schema, plan, &self.env, None);
        let (sizes, unknown) = aggregate_estimate(spec, &sizes)?;
        let basis = if plan.group_by.iter().all(|c| ndv(*c).is_some()) {
            self.basis(from)
        } else {
            MemoryBasis::Default
        };
        Ok(MemoryEstimate::new(sizes, basis, lower_bound || unknown))
    }

    /// The estimated memory of a top-N (design 4.2) keeping `keep` rows of
    /// `input`, planned from `plan`, by its key columns `keys`, on the
    /// context's target.
    pub(super) fn topn_memory(
        &self,
        plan: &LogicalPlan,
        input: &Planned,
        keys: &[usize],
        keep: u64,
    ) -> MemoryEstimate {
        let row = self.columns_bytes(plan, input, 0..input.layout.len());
        let key = self.columns_bytes(plan, input, keys.iter().copied());
        let sizes = crate::operators::topn_estimate(
            row_count(self.stats.rows(plan)),
            usize::try_from(keep).unwrap_or(usize::MAX),
            width_bytes(row),
            width_bytes(key),
            self.cx.memory_target.drivers,
        );
        MemoryEstimate::new(sizes, self.basis(plan), row.lower_bound)
    }

    /// [`MemoryBasis::Statistics`] when every table `plan` reads has statistics.
    fn basis(&self, plan: &LogicalPlan) -> MemoryBasis {
        if self.stats.has_statistics(plan) {
            MemoryBasis::Statistics
        } else {
            MemoryBasis::Default
        }
    }
}

/// The pool grants memory in steps of this size, so each consumer costs at
/// least one (design 4.3).
const QUANTUM: u64 = 1 << 20;

/// What a subtree holds: its largest sum while running, and what stays
/// reserved while it emits rows. Pairs of `(peak, min)` bytes.
#[derive(Clone, Copy, Default)]
struct Held {
    peak: (u64, u64),
    live: (u64, u64),
}

fn add(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (a.0.saturating_add(b.0), a.1.saturating_add(b.1))
}

fn larger(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (a.0.max(b.0), a.1.max(b.1))
}

/// The operator part of the query total (design 4.3) of the plan printed as
/// `root`: the largest sum over operators that hold memory at the same time.
/// A hash or nested-loop join builds before it probes, a blocking operator
/// releases its input once it has read it, and the other inputs of a node run
/// together. Scan decoding and read-ahead are not in it. `None` when no node
/// has an estimate.
#[must_use]
pub fn operator_total(root: &ExplainNode, target: MemoryTarget) -> Option<MemoryEstimate> {
    let mut basis = None;
    let mut lower_bound = false;
    let held = held_by(root, target, &mut basis, &mut lower_bound);
    basis.map(|basis| MemoryEstimate::new(held.peak, basis, lower_bound))
}

fn held_by(
    node: &ExplainNode,
    target: MemoryTarget,
    basis: &mut Option<MemoryBasis>,
    lower_bound: &mut bool,
) -> Held {
    let inputs: Vec<Held> = node
        .children
        .iter()
        .map(|c| held_by(c, target, basis, lower_bound))
        .collect();
    let together = inputs.iter().fold(Held::default(), |a, b| Held {
        peak: add(a.peak, b.peak),
        live: add(a.live, b.live),
    });
    let Some(own) = node.facts.as_ref().and_then(|f| f.memory) else {
        return together;
    };
    *lower_bound |= own.lower_bound;
    if *basis != Some(MemoryBasis::Default) {
        *basis = Some(own.basis);
    }
    // A hash table is one consumer; every other operator has one a driver.
    let builds = matches!(node.name.as_str(), "HashJoin" | "NestedLoopJoin");
    let consumers = if builds { 1 } else { target.drivers as u64 };
    let round = |bytes: u64| {
        bytes
            .max(consumers.saturating_mul(QUANTUM))
            .checked_next_multiple_of(QUANTUM)
            .unwrap_or(u64::MAX)
    };
    let own = (round(own.peak_bytes), round(own.min_bytes));
    match inputs.as_slice() {
        [probe, build] if builds => Held {
            peak: larger(
                build.peak,
                larger(add(build.live, own), add(probe.peak, own)),
            ),
            live: add(probe.live, own),
        },
        // A sort-merge join streams its sorted inputs.
        _ if node.name.contains("Join") => Held {
            peak: larger(together.peak, add(together.live, own)),
            live: add(together.live, own),
        },
        _ => Held {
            peak: larger(together.peak, add(together.live, own)),
            live: own,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{MemoryBasis, MemoryEstimate, MemoryTarget, operator_total};
    use crate::join::hash_build_estimate;
    use crate::operators::sort_estimate;
    use crate::planner::explain::{ExplainNode, NodeFacts};

    #[test]
    fn min_is_capped_at_peak() {
        let e = MemoryEstimate::new((10, 20), MemoryBasis::Statistics, false);
        assert_eq!((e.peak_bytes, e.min_bytes), (10, 10));
    }

    #[test]
    fn sort_peak_holds_every_row_and_min_does_not_grow_with_rows() {
        let (small_peak, small_min) = sort_estimate(1_000_000, 64, 16, 8192, 4);
        let (big_peak, big_min) = sort_estimate(100_000_000, 64, 16, 8192, 4);
        assert!(small_peak >= 1_000_000 * 80, "{small_peak}");
        // The spill headroom is per driver, not per row: only the rest grows with rows.
        let (headroom, _) = sort_estimate(0, 64, 16, 8192, 4);
        assert_eq!(big_peak - headroom, 100 * (small_peak - headroom));
        assert_eq!(small_min, big_min);
        assert!(big_min < big_peak / 100, "{big_min}");
    }

    #[test]
    fn sort_min_grows_with_drivers() {
        let (_, one) = sort_estimate(10_000_000, 64, 16, 8192, 1);
        let (_, eight) = sort_estimate(10_000_000, 64, 16, 8192, 8);
        assert!(eight > one, "{one} {eight}");
    }

    #[test]
    fn sort_peak_has_a_spill_headroom_per_driver() {
        let (one, _) = sort_estimate(1_000_000, 64, 16, 8192, 1);
        let (eight, _) = sort_estimate(1_000_000, 64, 16, 8192, 8);
        let headroom = crate::operators::sort_estimate(0, 64, 16, 8192, 1).0;
        assert_eq!(eight - one, 7 * headroom);
    }

    #[test]
    fn empty_sort_min_is_not_above_peak() {
        let (peak, min) = sort_estimate(0, 64, 16, 8192, 4);
        assert!(min <= peak);
    }

    #[test]
    fn hash_build_peak_counts_the_arena_twice_plus_the_index() {
        let rows = 3_000_000;
        let (peak, min) = hash_build_estimate(rows, 8, 40, true);
        assert!(peak > rows * 56 * 2, "{peak}");
        assert!(min < peak / 1000, "{min}");
        let (arrow_peak, _) = hash_build_estimate(rows, 8, 40, false);
        assert!(arrow_peak > rows * 56 * 2, "{arrow_peak}");
    }

    #[test]
    fn hash_build_saturates_on_huge_inputs() {
        let (peak, min) = hash_build_estimate(u64::MAX, 8, 40, true);
        assert_eq!(peak, u64::MAX);
        assert!(min <= peak);
    }

    fn node(name: &str, peak: Option<u64>, children: Vec<ExplainNode>) -> ExplainNode {
        let n = ExplainNode::new(name, "", children);
        match peak {
            Some(mib) => n.with_facts(NodeFacts {
                memory: Some(MemoryEstimate::new(
                    (mib << 20, mib << 19),
                    MemoryBasis::Statistics,
                    false,
                )),
                ..NodeFacts::default()
            }),
            None => n,
        }
    }

    fn total_mib(root: &ExplainNode) -> u64 {
        operator_total(root, MemoryTarget::new(1, None))
            .unwrap()
            .peak_bytes
            >> 20
    }

    #[test]
    fn a_blocking_operator_releases_its_input_when_it_emits() {
        // Sort over aggregate over scan: the sort builds while the aggregate is still held.
        let agg = node("HashAggregate", Some(10), vec![node("Scan", None, vec![])]);
        let sort = node("Sort", Some(3), vec![agg]);
        assert_eq!(total_mib(&sort), 13);
        // A second sort above holds only the first sort, not the aggregate.
        assert_eq!(total_mib(&node("Sort", Some(3), vec![sort])), 13);
    }

    #[test]
    fn a_join_builds_before_it_probes() {
        // The build side's aggregate is gone when the probe side's runs.
        let probe = node("HashAggregate", Some(20), vec![node("Scan", None, vec![])]);
        let build = node("HashAggregate", Some(30), vec![node("Scan", None, vec![])]);
        let join = node("HashJoin", Some(5), vec![probe, build]);
        // max(build 30, build 30 + table 5, probe 20 + table 5)
        assert_eq!(total_mib(&join), 35);
    }

    #[test]
    fn concurrent_inputs_add_up() {
        let side = || node("HashAggregate", Some(4), vec![node("Scan", None, vec![])]);
        assert_eq!(total_mib(&node("Union", None, vec![side(), side()])), 8);
    }

    #[test]
    fn each_consumer_costs_a_quantum_per_driver_and_the_basis_is_the_worst() {
        let small = ExplainNode::new("Sort", "", vec![]).with_facts(NodeFacts {
            memory: Some(MemoryEstimate::new((100, 100), MemoryBasis::Default, true)),
            ..NodeFacts::default()
        });
        let e = operator_total(&small, MemoryTarget::new(12, None)).unwrap();
        assert_eq!((e.peak_bytes, e.min_bytes), (12 << 20, 12 << 20));
        assert_eq!((e.basis, e.lower_bound), (MemoryBasis::Default, true));
        assert!(operator_total(&node("Scan", None, vec![]), MemoryTarget::new(1, None)).is_none());
    }
}
