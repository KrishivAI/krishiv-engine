// SPDX-License-Identifier: Apache-2.0
//! The one decision of a refresh: skip it, run it incrementally, or recompute the view, and why.

use krishiv_common::error::KrishivError;
use krishiv_plan::ivm::reason::{IncrementalMode, ModeAction, RefreshReason, RefreshReasons};

use crate::mv::refresh::{SinkState, quoted};
use crate::mv::refresher::RefreshMode;
use crate::mv::store::{MvDefinition, MvEntry, MvState};
use crate::mv::upkeep::planning_failed;

/// What a refresh does.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Choice {
    /// Nothing changed since the last commit.
    Skip,
    /// Continue from the saved state.
    Incremental,
    /// Recompute the view, for at least one reason.
    Full(RefreshReasons),
}

/// What a refresh knows before it decides.
pub(super) struct Found<'a> {
    pub(super) entry: &'a MvEntry,
    pub(super) mode: RefreshMode,
    /// The fingerprint of the plan this refresh would run.
    pub(super) plan_fp: &'a str,
    /// The definition, its plan and every source are those of the last commit.
    pub(super) sources_unchanged: bool,
    pub(super) sink: SinkState,
}

/// Decides. `plan_reasons` gives the reasons in the query itself, and is not called for a refresh that is
/// skipped; when it fails, [`planning_failed`] decides. A reason that the view's mode does not have is left out.
///
/// The choice does not say whether the mode allows it: [`RefreshReasons::mode_error`] does.
pub(super) fn choose(
    found: &Found<'_>,
    plan_reasons: impl FnOnce() -> Result<Vec<RefreshReason>, KrishivError>,
) -> Result<Choice, KrishivError> {
    let state = &found.entry.state;
    if found.mode == RefreshMode::Auto
        && found.sources_unchanged
        && found.sink == SinkState::AsRecorded
    {
        return Ok(Choice::Skip);
    }
    let mode = mode_of(&found.entry.definition);
    let mut reasons = asked(found.entry, found.mode);
    if mode == IncrementalMode::Never {
        reasons.push(RefreshReason::IncrementalNever);
    }
    match plan_reasons() {
        Ok(found) => reasons.extend(found),
        Err(e) => reasons.push(planning_failed(mode, &quoted(&found.entry.name), e)?),
    }
    // An entry without a fingerprint does not tell whether the plan changed.
    let another_query = state
        .refreshed_def
        .as_ref()
        .is_some_and(|q| *q != found.entry.definition.query);
    let recorded = state.plan_fp.as_deref();
    let another_plan = recorded.is_some_and(|p| plan_part(p) != plan_part(found.plan_fp));
    if another_query || (state.refreshed_def.is_some() && another_plan) {
        reasons.push(RefreshReason::DefinitionChanged);
    }
    // The reasons so far recompute the view whatever state there is, so its lack is not one.
    if reasons.is_empty() && state.root.is_none() {
        reasons.push(RefreshReason::MissingOperatorState);
    }
    // A name in the query is another table now: its changes are not those of the table the state was built from.
    if reasons.is_empty() && recorded.is_some_and(|p| !same_plan(p, found.plan_fp)) {
        reasons.push(RefreshReason::ExpiredSourceSnapshot);
    }
    reasons.extend(found.sink.reason());
    reasons.retain(|r| r.action(mode) != ModeAction::NotApplicable);
    Ok(if reasons.is_empty() {
        Choice::Incremental
    } else {
        Choice::Full(RefreshReasons::new(reasons))
    })
}

/// Between the two parts of a recorded fingerprint: the plan's, and the hash of which table each name in it is.
const PLACES: char = '/';

/// The fingerprint a refresh records: that of its plan, and which table each name in it is, when that is known.
pub(super) fn with_places(plan: String, places: Option<u128>) -> String {
    match places {
        Some(places) => format!("{plan}{PLACES}{places:032x}"),
        None => plan,
    }
}

fn plan_part(fingerprint: &str) -> &str {
    fingerprint.split_once(PLACES).map_or(fingerprint, |p| p.0)
}

fn places_part(fingerprint: &str) -> Option<&str> {
    fingerprint.split_once(PLACES).map(|p| p.1)
}

/// Whether two recorded fingerprints are of one plan over the same tables. One without the tables, as releases before
/// this part wrote it, says nothing about them.
pub(super) fn same_plan(a: &str, b: &str) -> bool {
    plan_part(a) == plan_part(b)
        && match (places_part(a), places_part(b)) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        }
}

/// Adds the tables to a fingerprint of the same plan that was recorded without them.
pub(super) fn record_places(state: &mut MvState, plan_fp: &str) {
    if let Some(recorded) = &mut state.plan_fp
        && places_part(recorded).is_none()
        && plan_part(recorded) == plan_part(plan_fp)
    {
        plan_fp.clone_into(recorded);
    }
}

/// The reasons that hold whatever the refresh finds: a first refresh, and one asked for with `FULL`.
pub(super) fn asked(entry: &MvEntry, mode: RefreshMode) -> Vec<RefreshReason> {
    let first = entry.state.refreshed_def.is_none();
    let full = mode == RefreshMode::Full;
    let first = first.then_some(RefreshReason::InitialRefresh);
    let full = full.then_some(RefreshReason::FullRequested);
    first.into_iter().chain(full).collect()
}

/// Whether the next `REFRESH` that finds a change recomputes the view, as far as its entry tells: it does not
/// know what the sources or the table look like by then.
pub(crate) fn next_is_full(entry: &MvEntry) -> bool {
    let same_query = entry.state.refreshed_def.as_ref() == Some(&entry.definition.query);
    mode_of(&entry.definition) == IncrementalMode::Never
        || !same_query
        || entry.state.root.is_none()
}

/// The view's `INCREMENTAL` mode.
pub(super) fn mode_of(definition: &MvDefinition) -> IncrementalMode {
    let is = |mode: IncrementalMode| definition.incremental.eq_ignore_ascii_case(mode.as_str());
    [IncrementalMode::Always, IncrementalMode::Never]
        .into_iter()
        .find(|mode| is(*mode))
        .unwrap_or(IncrementalMode::Auto)
}

#[cfg(test)]
mod tests;
