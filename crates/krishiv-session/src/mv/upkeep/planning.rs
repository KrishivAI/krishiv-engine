// SPDX-License-Identifier: Apache-2.0
//! A refresh whose incremental plan cannot be built (§5): `AUTO` recomputes the view, `ALWAYS` fails with the
//! error itself. An error while the plan runs never comes here: a recompute would hide it.

use krishiv_common::error::KrishivError;
use krishiv_plan::ivm::reason::{IncrementalMode, RefreshReason};

/// The reason to recompute a view of `mode` after `error` stopped the planning of its incremental refresh.
///
/// # Errors
/// `error` itself, for an `ALWAYS` view and when it does not come from the plan ([`is_of_the_plan`]).
pub(in crate::mv) fn planning_failed(
    mode: IncrementalMode,
    view: &str,
    error: KrishivError,
) -> Result<RefreshReason, KrishivError> {
    if mode == IncrementalMode::Always || !is_of_the_plan(&error) {
        return Err(error);
    }
    if mode == IncrementalMode::Auto {
        tracing::warn!(
            target: "krishiv::mv",
            view = %view,
            error_class = error.error_class().name(),
            error = %error,
            "the plan of an incremental refresh cannot be built, so the view is recomputed"
        );
    }
    Ok(RefreshReason::IncrementalPlanFailed)
}

/// Whether `error` says that the plan cannot be built. A cancelled query, a missing permission or source, a
/// used-up resource and a failed read say nothing about the plan, and a recompute would run into them too.
pub(in crate::mv) fn is_of_the_plan(error: &KrishivError) -> bool {
    let class = error.error_class().name();
    // These share the SQLSTATE of internal errors.
    let environment = [
        "INTERNAL_ERROR_EXECUTOR",
        "INTERNAL_ERROR_MEMORY",
        "INTERNAL_ERROR_NETWORK",
        "INTERNAL_ERROR_SHUFFLE",
        "INTERNAL_ERROR_STORAGE",
        "KRISHIV_MV_CATALOG_UNREADABLE",
        "SPARK_JOB_CANCELLED",
    ];
    let state = error.sql_state().unwrap_or_default();
    // Permission; a table, path, schema or catalog that is not there.
    let states = ["42501", "42P01", "42K03", "42704", "42P08"];
    // Connection; resources; intervention (a cancel); system (I/O); memory; cancel and time limits; data source.
    let classes = ["08", "53", "57", "58", "82", "HY", "KD"];
    !environment.contains(&class)
        && !states.contains(&state)
        && !classes.iter().any(|c| state.starts_with(c))
}

#[cfg(test)]
mod tests;
