// SPDX-License-Identifier: Apache-2.0
//! Transfer steps: the extra key-column reads of predicate transfer (F-39, experiment E28).
//!
//! A step reads the join keys of one scan of the plan and publishes a runtime filter per key. The
//! joins stay as planned, so a plan without its steps gives the same rows. Steps run in one process
//! only: [`PhysicalPlan::without_transfers`] takes them out before a plan is encoded or cut into
//! fragments.

use std::collections::HashSet;

use krishiv_io::{FilterId, KeyFilterOptions};

use super::{PhysNode, PhysicalPlan};
use crate::planner::ExplainNode;

/// One read of a scan's join keys, run for the filters it publishes.
#[derive(Debug, Clone, PartialEq)]
pub struct TransferStep {
    /// A scan of the key columns, with the filters that sit directly above the scan in the plan.
    pub plan: PhysNode,
    /// The filters built from its rows.
    pub filters: Vec<TransferFilter>,
    /// The step in `EXPLAIN`.
    pub explain: ExplainNode,
}

/// A runtime filter a [`TransferStep`] publishes.
#[derive(Debug, Clone, PartialEq)]
pub struct TransferFilter {
    /// The filter, as the scan that applies it names it.
    pub id: FilterId,
    /// The key's column in the step plan's output.
    pub column: usize,
    /// The forms to build and their limits.
    pub options: KeyFilterOptions,
}

/// The name of a transfer step in `EXPLAIN` and the profile.
pub(crate) const TRANSFER_STEP: &str = "TransferStep";

impl TransferStep {
    /// The filters the step gives, for `EXPLAIN` and the profile.
    pub(crate) fn detail(&self) -> String {
        let ids: Vec<String> = self.filters.iter().map(|f| f.id.to_string()).collect();
        format!("gives {}", ids.join(", "))
    }

    /// The step as a node of the printed plan, above its scan.
    pub(crate) fn printed(&self) -> ExplainNode {
        ExplainNode::new(TRANSFER_STEP, self.detail(), vec![self.explain.clone()])
    }
}

impl PhysicalPlan {
    /// The transfer steps, each after the steps whose filters it applies.
    #[must_use]
    pub fn transfers(&self) -> &[TransferStep] {
        &self.transfers
    }

    pub(crate) fn with_transfers(mut self, transfers: Vec<TransferStep>) -> Self {
        self.transfers = transfers;
        self
    }

    /// The plan without its transfer steps and without the scan filters only they publish: what a
    /// plan that leaves this process must be, as nothing there runs the steps.
    #[must_use]
    pub fn without_transfers(mut self) -> Self {
        if self.transfers.is_empty() {
            return self;
        }
        let steps = std::mem::take(&mut self.transfers);
        let ids: HashSet<FilterId> = steps
            .iter()
            .flat_map(|s| s.filters.iter().map(|f| f.id))
            .collect();
        for shared in &mut self.shared {
            strip(&mut shared.plan, &ids);
        }
        strip(std::sync::Arc::make_mut(&mut self.root), &ids);
        self
    }
}

/// Removes the filters `ids` from every scan and fused row stage under `n`.
fn strip(n: &mut PhysNode, ids: &HashSet<FilterId>) {
    match n {
        PhysNode::Scan(s) => s.runtime_filters.retain(|f| !ids.contains(&f.id)),
        PhysNode::HashJoin(j) => {
            if let Some(select) = &mut j.select {
                if let Some(stage) = &mut select.row_stage {
                    stage.columns.retain(|c| !ids.contains(&c.id));
                    if stage.columns.is_empty() {
                        select.row_stage = None;
                    }
                }
                if select.filter.is_none() && select.row_stage.is_none() && select.columns.is_none()
                {
                    j.select = None;
                }
            }
        }
        _ => {}
    }
    for c in n.children_mut() {
        strip(c, ids);
    }
}
