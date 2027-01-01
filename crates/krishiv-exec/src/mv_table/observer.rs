// SPDX-License-Identifier: Apache-2.0
//! Who a streaming sink tells about its commits: [`SinkCommitObserver`], called once per group
//! commit that is in the table. Automatic compaction counts the small files with it (design
//! `0.4-ice-auto-compact.md` §4).

use std::fmt;

/// A group commit of a streaming sink that is in its table.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct SinkCommitted<'a> {
    /// The table, for a sink that writes many: its name inside the sink's catalog, each part
    /// quoted where SQL needs it. `None` for a sink of one table.
    pub table: Option<&'a str>,
    /// The table's UUID.
    pub table_uuid: &'a str,
    /// The snapshot the commit made.
    pub snapshot_id: i64,
    /// The bytes of each data file the commit added.
    pub file_sizes: &'a [u64],
}

impl<'a> SinkCommitted<'a> {
    /// The commit `snapshot_id` of the table `table_uuid`, by a sink of one table.
    #[must_use]
    pub const fn new(table_uuid: &'a str, snapshot_id: i64, file_sizes: &'a [u64]) -> Self {
        Self {
            table: None,
            table_uuid,
            snapshot_id,
            file_sizes,
        }
    }

    /// The same commit by a sink of many tables, to the one it calls `table`.
    #[must_use]
    pub const fn of_table(mut self, table: &'a str) -> Self {
        self.table = Some(table);
        self
    }
}

/// Told about the commits of a streaming sink.
pub trait SinkCommitObserver: fmt::Debug + Send + Sync {
    /// A commit to the table's main branch landed. It is called on the sink's own path, before
    /// the epoch is reported committed, so it must not block and cannot fail the commit. A commit
    /// found again after a restart is not reported.
    fn committed(&self, commit: &SinkCommitted<'_>);
}
