// SPDX-License-Identifier: Apache-2.0
//! What keeps views refreshable from changes (design `0.4-ivm-fallbacks.md`): the history of their sources that a
//! `VACUUM` leaves, and what a refresh does when its incremental plan cannot be built or
//! state of the view is gone.

mod history;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "a refresh does not rebuild one operator yet: it recomputes the view"
    )
)]
mod lost_state;
mod planning;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the incremental refresh of IVM A keeps the sum")
)]
mod row_sum;

pub(crate) use history::history_floors;
#[cfg(feature = "streaming-state")]
pub(super) use planning::is_of_the_plan;
pub(super) use planning::planning_failed;
pub(super) use row_sum::RowSum;
#[cfg(test)]
pub(super) use row_sum::RowSummer;

#[cfg(test)]
mod source_schema_tests;
