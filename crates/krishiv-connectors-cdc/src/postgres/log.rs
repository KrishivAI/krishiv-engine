// SPDX-License-Identifier: Apache-2.0
//! The log of a slot's segments: [`crate::spool::log`] with what stops a table or the reader here.

use super::feed::{FeedError, StopReason};
use super::rows::TableSchema;
use crate::spool::log as spool;

/// What each table can read of the segments.
pub(super) type Log = spool::Log<TableSchema, StopReason, Ended>;
/// Why a table cannot be read on from a position.
pub(super) type Halt = spool::Halt<StopReason, Ended>;

/// Why no more segments come.
#[derive(Debug, thiserror::Error)]
pub enum Ended {
    /// Reading the slot failed.
    #[error("reading the replication slot failed")]
    Feed(#[from] FeedError),
    /// The server ended the stream.
    #[error("the Postgres server shut down")]
    Server,
    /// The future that reads the slot was dropped.
    #[error("the task that reads the replication slot was stopped")]
    Dropped,
}

impl From<spool::Dropped> for Ended {
    fn from(_: spool::Dropped) -> Self {
        Self::Dropped
    }
}

#[cfg(test)]
#[path = "log_tests.rs"]
mod tests;
