// SPDX-License-Identifier: Apache-2.0
//! The order of the ML data loader (`krishiv.ml`, ADR 0081): which rows make
//! up step `s` of epoch `e`, on every rank, and what a rank must hold in
//! memory to produce them.
//!
//! - A **unit** is one Parquet row group; a **lane** is one of `C` parallel
//!   sequences of units, and rank `r` of `N` serves the lanes `l` with
//!   `l mod N = r`; a **window** is a run of neighbouring units of a lane
//!   whose rows are shuffled together.
//! - The order is a pure function of the unit list, the [`OrderSettings`]
//!   and the epoch ([`EpochOrder`]). Threads, timing and the number of ranks
//!   do not enter it, so a run resumes at any step from
//!   `(plan, epoch, step)` alone ([`LoaderState`]).
//! - The rule and its generator are **order version 1**
//!   ([`ORDER_VERSION`]), stored in every plan. A change to [`rng`] or to
//!   [`EpochOrder`] that moves one row is a new version, never an edit of
//!   this one: the recorded orders in `tests.rs` must not change.
//!
//! The order, its defaults and the memory bound are arithmetic over row
//! counts: no I/O, no Arrow, no clock. `units.rs` lists, counts and reads the
//! row groups, and `gather.rs` reads a rank's windows ahead and picks each
//! step's rows out of them ([`RankLoader`]).

mod bounds;
mod defaults;
mod gather;
#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod gather_tests;
mod marks;
mod order;
mod plan;
pub mod rng;
mod state;
mod summary;
#[cfg(test)]
mod tests;
mod units;
#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod units_tests;

pub use bounds::{MemoryBound, RankShape};
pub use defaults::{
    DEFAULT_SPREAD, FIRST_BATCH_BYTES, LaneChoice, MAX_ROW_LOSS, WindowCap, WindowChoice,
    default_lanes, default_window_units, expected_spread, row_loss,
};
pub use gather::{RankLoader, Step, Steps};
pub use marks::{cast_is_marked, check_expr, check_query};
pub use order::{EpochOrder, RowSlice, Window};
pub use plan::{LoaderPlan, PLAN_FORMAT_VERSION, ReadHash, plan_hash};
pub use state::{LoaderPosition, LoaderState, STATE_VERSION};
pub use summary::{READ_HASH_VERSION, loader_settings, read_hashes};
pub use units::{
    LoaderUnit, PlanUnitReader, QueryContexts, UnitKind, UnitReader, bind_units, count_rows,
    list_costs, list_units, measure_units, scan_splits,
};

use krishiv_common::error::KrishivMlLoaderInvalidArgument;

use crate::error::Result;

/// The version of the order rule and of its random generator.
pub const ORDER_VERSION: u32 = 1;

/// What the order needs to know of one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UnitSize {
    /// Rows the query keeps of the unit, counted when the plan was made.
    pub rows: u64,
    /// Estimated bytes of those rows, decoded.
    pub bytes: u64,
    /// Estimated bytes decoding the whole unit takes, before the filter: of
    /// the rows the query gives or the columns it reads, the larger.
    pub decoded_bytes: u64,
}

/// What the end of an epoch does with lanes of different length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EpochEnd {
    /// The epoch stops at the last step every lane can fill.
    #[default]
    Drop,
    /// Shorter lanes repeat rows from their own start until the longest lane
    /// is used up.
    Pad,
}

/// The settings the order depends on, besides the units and the epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderSettings {
    /// Rows of one step over all ranks (`G`).
    pub global_batch: u64,
    /// Number of lanes (`C`); divides `global_batch`.
    pub lanes: u32,
    /// Units a window holds at least, unless the lane ends.
    pub window_units: u32,
    /// The user's seed.
    pub seed: u64,
    /// `false` keeps units and rows in table order.
    pub shuffle: bool,
    /// What the end of an epoch does.
    pub epoch_end: EpochEnd,
}

impl OrderSettings {
    /// Rows a lane gives to each step (`G / C`).
    #[must_use]
    pub fn lane_rows(&self) -> u64 {
        self.global_batch / u64::from(self.lanes.max(1))
    }

    /// Refuses settings no order exists for.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_ARGUMENT` for a zero, or for lanes that do
    /// not divide the batch size.
    pub fn check(&self) -> Result<()> {
        match self.problem() {
            None => Ok(()),
            Some((argument, reason)) => Err(KrishivMlLoaderInvalidArgument {
                argument: argument.to_owned(),
                reason,
            }
            .into()),
        }
    }

    /// The setting no order exists for, and why.
    fn problem(&self) -> Option<(&'static str, String)> {
        if self.global_batch == 0 {
            return Some(("batch_size", "it must be at least 1".to_owned()));
        }
        if self.lanes == 0 {
            return Some(("lanes", "it must be at least 1".to_owned()));
        }
        if self.window_units == 0 {
            return Some(("window_units", "it must be at least 1".to_owned()));
        }
        if !self.global_batch.is_multiple_of(u64::from(self.lanes)) {
            return Some((
                "lanes",
                format!(
                    "{} lanes do not divide the batch size {}",
                    self.lanes, self.global_batch
                ),
            ));
        }
        None
    }
}
