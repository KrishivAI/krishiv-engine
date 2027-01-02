// SPDX-License-Identifier: Apache-2.0
//! What a refresh of a view with saved state runs (design `0.4-ivm-shared-state-cost.md` S1, S2): the join
//! order its state was made for, and whether so much changed that a recompute is cheaper.
//!
//! The order comes from the row counts recorded with the state, not from today's, so every refresh on one
//! state runs the same plan. Only new state gets an order from the present counts.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, IVM_RECOMPUTE_THRESHOLD_DIMENSION,
    IVM_RECOMPUTE_THRESHOLD_MIXED,
};
use krishiv_common::error::KrishivError;
use krishiv_exec::change_source::ChangeCounts;
use krishiv_exec::planner::{ProviderStatistics, TableProviderResolver};
use krishiv_optimizer::ivm::{CostEstimate, CostThresholds, SourceDelta, refresh_cost};
use krishiv_optimizer::{Statistics, TableStats};
use krishiv_plan::ivm::reason::{IncrementalMode, RefreshReason, RefreshReasons};
use krishiv_plan::{Scan, TableVersion};

use crate::catalog::declared_pins::Pins;
use crate::dataframe::Analysis;
use crate::mv::choose::mode_of;
use crate::mv::home::Told;
use crate::mv::maintain::{Maintained, lost_source, root_at};
use crate::mv::plan_reasons::DeltaPlan;
use crate::mv::refresher::RefreshMode;
use crate::mv::store::{MvEntry, MvState, RefreshCost};
use crate::mv::upkeep::is_of_the_plan;
use crate::session::Session;

/// What a refresh on saved state, or with new state, runs.
pub(super) struct Prepared {
    pub(super) maintained: Maintained,
    /// The row counts `maintained` was ordered by, by source root: new state records them.
    pub(super) source_rows: BTreeMap<String, u64>,
}

/// The view and the refresh that asks.
pub(super) struct Asked<'a> {
    pub(super) analysis: &'a Analysis,
    pub(super) delta: &'a DeltaPlan,
    /// The sources' versions by root (`Inputs::source_versions`).
    pub(super) versions: &'a BTreeMap<String, String>,
    pub(super) entry: &'a MvEntry,
    pub(super) mode: RefreshMode,
    /// The versions to read sources at that the same pipeline run refreshed.
    pub(super) pins: &'a Pins,
}

impl Session {
    /// The plan of this refresh, or `None` when this build cannot run it or cannot build it: `told` then says
    /// why it cannot be built. The reasons get the one to recompute the view when only the planning or the sources tell
    /// it, and `cost` what the cost rule found when it was asked.
    ///
    /// # Errors
    /// A source that cannot be opened, an optimizer rule's error, and those of `planning_failed`.
    pub(super) async fn prepared(
        &self,
        asked: &Asked<'_>,
        told: &mut Told,
    ) -> Result<Option<Prepared>, KrishivError> {
        let analysis = asked.analysis;
        let state = &asked.entry.state;
        (analysis.env.catalog)
            .open_files_unsampled(analysis.analyzed.plan.root())
            .await?;
        let tables = Arc::clone(&analysis.env.catalog) as Arc<dyn TableProviderResolver>;
        let new_state = || match &state.pending_root {
            // Its first epoch may be prepared already, by a plan of this order.
            Some(pending) => pending.source_rows.clone(),
            None => source_rows(&tables, asked),
        };
        let mut rows = match (&state.root, told.reasons.is_empty()) {
            (Some(root), true) => root.source_rows.clone(),
            _ => new_state(),
        };
        let Some(mut maintained) = self.ordered(asked, &tables, &rows, told)? else {
            return Ok(None);
        };
        if !told.reasons.is_empty() {
            return Ok(Some(Prepared {
                maintained,
                source_rows: rows,
            }));
        }
        let found = if let Some(lost) = lost_source(state, &maintained).await? {
            Some(lost)
        } else if asked.mode == RefreshMode::Auto
            && mode_of(&asked.entry.definition) == IncrementalMode::Auto
        {
            let (full, numbers) = self.worth(asked, &tables, &maintained).await;
            told.cost = Some(numbers);
            full.then_some(RefreshReason::CostModelFull)
        } else {
            None
        };
        if let Some(reason) = found {
            told.reasons = RefreshReasons::new([reason]);
            let now = new_state();
            if now != rows {
                rows = now;
                match self.ordered(asked, &tables, &rows, told)? {
                    Some(again) => maintained = again,
                    None => return Ok(None),
                }
            }
        }
        Ok(Some(Prepared {
            maintained,
            source_rows: rows,
        }))
    }

    /// The view's plan with its joins in the order that `rows` give, or as written when a refresh cannot run
    /// that order: two inputs that only an inequality joins may come first in it. Equal `rows` choose the same.
    /// Only an error in the plan as written is a reason to recompute the view.
    fn ordered(
        &self,
        asked: &Asked<'_>,
        tables: &Arc<dyn TableProviderResolver>,
        rows: &BTreeMap<String, u64>,
        told: &mut Told,
    ) -> Result<Option<Maintained>, KrishivError> {
        let pinned = |mut maintained: Maintained| {
            maintained.pin(asked.pins);
            maintained
        };
        let delta = asked.delta.ordered(&RecordedRows {
            tables,
            versions: asked.versions,
            rows,
        })?;
        let (analysis, versions) = (asked.analysis, asked.versions);
        if let Some(delta) = delta {
            match self.delta_plan(analysis, &delta) {
                Ok(plan) => {
                    if let Some(maintained) = Self::maintained(analysis, &delta, plan, versions)? {
                        return Ok(Some(pinned(maintained)));
                    }
                }
                Err(e) if is_of_the_plan(&e) => tracing::debug!(target: "krishiv::mv", error = %e,
                    "the joins of a view stay in their written order"),
                Err(e) => return Err(e),
            }
        }
        let written = asked.delta.written();
        let Some(plan) = self.delta_plan_or_reason(analysis, written, asked.entry, told)? else {
            return Ok(None);
        };
        Ok(Self::maintained(analysis, written, plan, versions)?.map(pinned))
    }

    /// Whether a recompute is cheaper than applying the changes since the saved state, and the numbers that say
    /// so. A number of changed rows that a source cannot tell never causes a recompute.
    async fn worth(
        &self,
        asked: &Asked<'_>,
        tables: &Arc<dyn TableProviderResolver>,
        maintained: &Maintained,
    ) -> (bool, RefreshCost) {
        let Some(changes) = changes(&asked.entry.state, maintained).await else {
            return (false, RefreshCost::default());
        };
        let deltas: Vec<SourceDelta> = changes
            .iter()
            .map(|(_, c)| SourceDelta::new(c.added, c.removed, c.rows_after))
            .collect();
        let source_of = |scan: &Scan| {
            let root = scanned_root(tables, asked.versions, scan)?;
            changes.iter().position(|(at, _)| *at == root)
        };
        let estimate = refresh_cost(
            asked.delta.plan.root(),
            &deltas,
            &source_of,
            &ProviderStatistics(Arc::clone(tables)),
            thresholds(&self.state.conf.snapshot()),
        );
        let changed = deltas
            .iter()
            .fold(0_u64, |sum, d| sum.saturating_add(d.changed_rows()));
        let numbers = RefreshCost {
            changed_rows: Some(changed),
            estimate_permille: estimate.map(|e| permille(e.reached)),
            threshold_permille: estimate.map(|e| permille(e.threshold)),
        };
        (
            estimate.as_ref().is_some_and(CostEstimate::full_is_cheaper),
            numbers,
        )
    }
}

/// How much each source of `maintained`, by root, changed since the saved state read it.
async fn changes<'m>(
    state: &MvState,
    maintained: &'m Maintained,
) -> Option<Vec<(&'m str, ChangeCounts)>> {
    let mut changes: Vec<(&str, ChangeCounts)> = Vec::new();
    for source in &maintained.sources {
        // A table joined with itself has two sources.
        if changes.iter().any(|(root, _)| *root == source.root) {
            continue;
        }
        let from = i64::try_from(state.source_reads.get(&source.root)?.version).ok()?;
        let counts = source
            .changes
            .change_counts(TableVersion(from), TableVersion(source.version))
            .await;
        match counts {
            Ok(counts) => changes.push((&source.root, counts?)),
            Err(e) => {
                // The refresh itself meets the same table, and reports what is wrong with it.
                tracing::debug!(target: "krishiv::mv", error = %e,
                    "the number of changed rows of a view's source is unknown");
                return None;
            }
        }
    }
    Some(changes)
}

/// The rows each source holds now, by root; a source that cannot tell is left out.
fn source_rows(
    tables: &Arc<dyn TableProviderResolver>,
    asked: &Asked<'_>,
) -> BTreeMap<String, u64> {
    let mut scans = Vec::new();
    crate::catalog::collect_scans(asked.delta.plan.root(), &mut scans);
    let rows = |scan: &Scan| {
        let root = scanned_root(tables, asked.versions, scan)?;
        let rows = tables.provider(scan).ok()?.statistics()?.rows;
        Some((root.to_owned(), rows))
    };
    scans.into_iter().filter_map(rows).collect()
}

/// The root of the table `scan` reads.
fn scanned_root<'v>(
    tables: &Arc<dyn TableProviderResolver>,
    versions: &'v BTreeMap<String, String>,
    scan: &Scan,
) -> Option<&'v str> {
    let identity = tables.provider(scan).ok()?.identity()?;
    root_at(versions, &identity.table_uuid?, &identity.snapshot_id?)
}

fn thresholds(config: &Config) -> CostThresholds {
    let part = |entry: &ConfigEntry| {
        let percent = config.get(entry).and_then(ConfigValue::as_int);
        // Nothing reaches more than the whole view.
        percent
            .and_then(|percent| u32::try_from(percent).ok())
            .map_or(1.0, |percent| f64::from(percent) / 100.0)
    };
    CostThresholds {
        mixed: part(&IVM_RECOMPUTE_THRESHOLD_MIXED),
        dimension: part(&IVM_RECOMPUTE_THRESHOLD_DIMENSION),
    }
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a cast to an integer saturates"
)]
fn permille(part: f64) -> u32 {
    (part * 1000.0).round() as u32
}

/// The sources as the state's order was chosen: their recorded row counts and nothing else.
#[derive(Debug)]
struct RecordedRows<'a> {
    tables: &'a Arc<dyn TableProviderResolver>,
    versions: &'a BTreeMap<String, String>,
    rows: &'a BTreeMap<String, u64>,
}

impl Statistics for RecordedRows<'_> {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let root = scanned_root(self.tables, self.versions, scan)?;
        Some(TableStats {
            rows: *self.rows.get(root)?,
            ..TableStats::default()
        })
    }
}

#[cfg(test)]
mod tests;
