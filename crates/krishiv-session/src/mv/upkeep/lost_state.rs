// SPDX-License-Identifier: Apache-2.0
//! State of a view that its last committed checkpoint names and storage no longer has (§3): the operators that lost
//! it are run again over the sources at the recorded versions, or the view is recomputed.

use std::collections::BTreeSet;

use krishiv_common::error::KrishivError;
use krishiv_optimizer::ivm::state_is_rebuildable;
use krishiv_plan::LogicalPlan;
use krishiv_plan::ivm::reason::IncrementalMode;
use krishiv_plan::ivm::{IvmOp, IvmPlan};

/// What a refresh does about the state it did not find.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::mv) enum LostState {
    /// Rebuild these operators, then refresh from the changes.
    Rebuild(BTreeSet<u32>),
    /// Recompute the view: `missing_operator_state`.
    Recompute,
    /// The checkpoint is of another plan: the lost state is not what decides.
    AnotherPlan,
}

/// The state of a view as its refresh found it, by the operator ids of [`IvmPlan::operator_ids`].
#[derive(Debug)]
pub(in crate::mv) struct FoundState<'a> {
    /// ΔQ of the view.
    pub(in crate::mv) delta: &'a IvmPlan,
    /// The operators in the manifest **that the last commit names**, not in the newest one: a later manifest may
    /// belong to an epoch that never committed.
    pub(in crate::mv) listed: &'a BTreeSet<u32>,
    /// Those of them with a state object that storage says is not there. One that is there and does not decode is
    /// corrupt, which is an error and never comes here.
    pub(in crate::mv) lost: &'a BTreeSet<u32>,
}

/// Decides for a view of `mode`. `readable` says whether the version of a scan that the last commit recorded can
/// still be read, `bytes` how much reading it takes; both get the scan's node.
///
/// # Errors
/// An error of `readable` or `bytes`, and an internal error for a plan with too many operators.
pub(in crate::mv) fn lost_state(
    found: &FoundState<'_>,
    mode: IncrementalMode,
    mut readable: impl FnMut(&LogicalPlan) -> Result<bool, KrishivError>,
    mut bytes: impl FnMut(&LogicalPlan) -> Result<u64, KrishivError>,
) -> Result<LostState, KrishivError> {
    let operators = found.delta.operator_ids()?;
    let known = |id: &u32| operators.iter().any(|(i, _)| i == id);
    if !found.listed.iter().all(known) || !found.lost.is_subset(found.listed) {
        return Ok(LostState::AnotherPlan);
    }
    let mut rebuild = 0_u64;
    for (_, node) in operators.iter().filter(|(id, _)| found.lost.contains(id)) {
        if !state_is_rebuildable(node) {
            return Ok(LostState::Recompute);
        }
        for scan in scans(node) {
            if !readable(scan)? {
                return Ok(LostState::Recompute);
            }
            rebuild = rebuild.saturating_add(bytes(scan)?);
        }
    }
    if mode == IncrementalMode::Auto && !found.lost.is_empty() {
        let mut full = 0_u64;
        for scan in scans(found.delta) {
            full = full.saturating_add(bytes(scan)?);
        }
        if rebuild >= full {
            return Ok(LostState::Recompute);
        }
    }
    Ok(LostState::Rebuild(found.lost.clone()))
}

/// The scans `node` reads, one per reference to a table.
fn scans(node: &IvmPlan) -> Vec<&LogicalPlan> {
    let mut found = Vec::new();
    node.walk(&mut |n| {
        if matches!(n.op(), IvmOp::DeltaScan { .. }) {
            found.push(n.of().as_ref());
        }
    });
    found
}

#[cfg(test)]
mod tests;
