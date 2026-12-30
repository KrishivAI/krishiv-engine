// SPDX-License-Identifier: Apache-2.0
//! What keeps views refreshable from changes (design `0.4-ivm-fallbacks.md`): the history of their sources that a
//! `VACUUM` leaves, and what a refresh does when its incremental plan cannot be built.

mod history;
mod planning;

pub(crate) use history::history_floors;
pub(super) use planning::planning_failed;

#[cfg(test)]
mod source_schema_tests;
