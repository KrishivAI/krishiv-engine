// SPDX-License-Identifier: Apache-2.0
//! A Delta table's change data feed (P4-T026): delta-spark's `table_changes` and
//! `readChangeFeed` read ([`read`]) over versions or instants ([`bounds`]).
//!
//! The read returns Spark's rows and columns: the table's columns at the end version, then
//! `_change_type`, `_commit_version` and `_commit_timestamp`. [`weights`] is the IVM view of the
//! same rows (a Z-set delta); the snapshot-diff fallback comes in a later module.

pub mod bounds;
pub mod read;
pub mod table;
pub mod weights;

pub use self::bounds::{ChangeBound, ChangeRange};
pub use self::read::{ChangeBatches, ChangeFeed};
pub use self::table::ChangeFeedTable;
pub use self::weights::{weight_of, weighted};

#[cfg(test)]
mod tests;
