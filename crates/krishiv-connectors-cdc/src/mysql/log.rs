// SPDX-License-Identifier: Apache-2.0
//! The segments in memory: [`crate::spool::log`] with MySQL's reasons for an end.

use super::feed::{FeedError, StopReason};
use super::rows::TableSchema;
use crate::spool::log as spool;

pub(super) type Log = spool::Log<TableSchema, StopReason, Ended>;
pub(super) type Halt = spool::Halt<StopReason, Ended>;

/// Why no more of the log is read.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Ended {
    /// Reading the log failed.
    #[error("reading the binary log failed")]
    Feed(#[from] FeedError),
    /// The server ended the stream.
    #[error("the MySQL server ended the stream of its binary log")]
    Server,
    /// What was read cannot be recorded.
    #[error("the record of the binary log's files cannot be written")]
    Record(#[from] super::record::RecordError),
    /// The future that reads the log was dropped.
    #[error("the task that reads the binary log was stopped")]
    Dropped,
}

impl From<spool::Dropped> for Ended {
    fn from(_: spool::Dropped) -> Self {
        Self::Dropped
    }
}
