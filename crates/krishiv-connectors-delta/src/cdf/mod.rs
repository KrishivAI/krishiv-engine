// SPDX-License-Identifier: Apache-2.0
//! A Delta table's change data feed (P4-T026): delta-spark's `table_changes` and
//! `readChangeFeed` read ([`read`]) over versions or instants ([`bounds`]).
//!
//! The read returns Spark's rows and columns: the table's columns at the end version, then
//! `_change_type`, `_commit_version` and `_commit_timestamp`. The IVM view of the same rows
//! (weights) and the snapshot-diff fallback come in later modules of this one.

pub mod bounds;
pub mod read;
pub mod table;

pub use self::bounds::{ChangeBound, ChangeRange};
pub use self::read::{ChangeBatches, ChangeFeed};
pub use self::table::ChangeFeedTable;

#[cfg(test)]
mod tests;
