// SPDX-License-Identifier: Apache-2.0
//! Whether a refresh from the changes is worth it, or a full one is cheaper ([`refresh_cost`]; design
//! `0.4-ivm-shared-state-cost.md` S1). The rule estimates which part of the view's rows the changes of its
//! sources reach and compares it with a threshold.

use std::sync::Arc;

use krishiv_plan::{LogicalPlan, PlanNode, Scan};

use crate::Statistics;
use crate::stats::estimated_rows;

/// How much of one source changed since the last refresh.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SourceDelta {
    /// The rows inserted; an update counts here and in `removed_rows`.
    pub added_rows: u64,
    /// The rows retracted.
    pub removed_rows: u64,
    /// The rows of the source, before or after the change, whichever is more.
    pub source_rows: u64,
}

impl SourceDelta {
    /// The change of a source that holds `rows_after` rows after it.
    #[must_use]
    pub fn new(added_rows: u64, removed_rows: u64, rows_after: u64) -> Self {
        let before = rows_after
            .saturating_add(removed_rows)
            .saturating_sub(added_rows);
        Self {
            added_rows,
            removed_rows,
            source_rows: rows_after.max(before),
        }
    }

    /// The rows inserted and retracted.
    #[must_use]
    pub fn changed_rows(self) -> u64 {
        self.added_rows.saturating_add(self.removed_rows)
    }

    /// The part of the source that changed, 0 to 1. An update of every row is 1, and so is a source whose
    /// rows were all replaced.
    #[expect(clippy::cast_precision_loss, reason = "an estimate")]
    fn fraction(self) -> f64 {
        if self.changed_rows() == 0 {
            return 0.0;
        }
        let whole = 2.0 * self.source_rows as f64;
        (self.changed_rows() as f64 / whole).min(1.0)
    }
}

/// From which part of the view reached by a change a full refresh is cheaper, each 0 to 1.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CostThresholds {
    /// When the largest source changed, or the view has one source.
    pub mixed: f64,
    /// When the largest source did not change: only dimensions did.
    pub dimension: f64,
}

/// What [`refresh_cost`] found.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CostEstimate {
    /// The part of the view's rows the changes reach, 0 to 1.
    pub reached: f64,
    /// The threshold it was compared with.
    pub threshold: f64,
}

impl CostEstimate {
    /// Whether a full refresh is cheaper. A threshold of 1 or more never says so.
    #[must_use]
    pub fn full_is_cheaper(&self) -> bool {
        // The parts are products, so one of exactly the threshold may come out a rounding step above it.
        self.reached > self.threshold + 1e-9
    }
}

/// The part of `plan`'s rows that the changes `sources` reach. `source_of` gives the index in `sources` of the
/// table a scan reads. `None` when that is unknown: a scan without a source, or a source no scan reads.
///
/// The changes of a join's inputs are taken as independent: a row stays as it is when both its sides do. A
/// union weighs its inputs by their estimated rows. Any other operator passes its input's part on.
#[must_use]
pub fn refresh_cost(
    plan: &Arc<LogicalPlan>,
    sources: &[SourceDelta],
    source_of: &(dyn Fn(&Scan) -> Option<usize> + Sync),
    stats: &dyn Statistics,
    thresholds: CostThresholds,
) -> Option<CostEstimate> {
    let mut walk = Walk {
        sources,
        source_of,
        stats,
        seen: vec![false; sources.len()],
    };
    let reached = krishiv_common::stack::on_big_stack(|| walk.reached(plan))??;
    if walk.seen.contains(&false) {
        return None;
    }
    // The first of several equally large sources that changed counts as the largest.
    let largest = sources
        .iter()
        .max_by_key(|s| (s.source_rows, s.changed_rows() > 0))?;
    let only_dimensions = sources.len() > 1 && largest.changed_rows() == 0;
    Some(CostEstimate {
        reached,
        threshold: if only_dimensions {
            thresholds.dimension
        } else {
            thresholds.mixed
        },
    })
}

struct Walk<'a> {
    sources: &'a [SourceDelta],
    source_of: &'a (dyn Fn(&Scan) -> Option<usize> + Sync + 'a),
    stats: &'a dyn Statistics,
    /// Per source, whether a scan reads it.
    seen: Vec<bool>,
}

impl Walk<'_> {
    fn reached(&mut self, plan: &Arc<LogicalPlan>) -> Option<f64> {
        if let PlanNode::Scan(scan) = &plan.node {
            let source = (self.source_of)(scan)?;
            *self.seen.get_mut(source)? = true;
            return Some(self.sources.get(source)?.fraction());
        }
        let mut children = Vec::new();
        plan.for_each_child(&mut |c| children.push(c));
        if let PlanNode::Union { .. } = &plan.node {
            let (mut changed, mut all) = (0.0, 0.0);
            for child in children {
                let rows = estimated_rows(child, self.stats);
                changed += rows * self.reached(child)?;
                all += rows;
            }
            return Some(if all > 0.0 { changed / all } else { 0.0 });
        }
        let mut unchanged = 1.0;
        for child in children {
            unchanged *= 1.0 - self.reached(child)?;
        }
        Some(1.0 - unchanged)
    }
}
