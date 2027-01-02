// SPDX-License-Identifier: Apache-2.0
//! What a Delta write did, for the `write.outcome` metric (commit protocol §8.3): the version it
//! committed, the version that already held it, or the unchanged version of a write that made no
//! commit. Rows are not counted here.

use std::borrow::Cow;

use krishiv_exec::planner::{
    SkipReason, TableVersion, TableWriteOutcome, WRITE_TABLE_UUID_METRIC, WriteOutcomeCell,
};
use krishiv_exec::{ExtraMetrics, Metric};

use crate::commit::{Committed, StagedCommit, StagedRemoves};
use crate::table::DeltaTable;

/// The metrics of a write whose sink recorded `cell`, with the id of the existing `table` it wrote. A
/// write that creates or replaces a table names no id: the commit's answer does not carry the new one.
pub(super) fn metrics(cell: &WriteOutcomeCell, table: Option<&DeltaTable>) -> ExtraMetrics {
    let mut all = cell.extra_metrics();
    if let Some(table) = table.filter(|_| !all.is_empty()) {
        let id = table.snapshot().table_configuration().metadata().id();
        all.push((
            Cow::Borrowed(WRITE_TABLE_UUID_METRIC),
            Metric::Text(id.to_owned()),
        ));
    }
    all
}

/// The files a commit adds and removes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct FileCounts {
    added: u64,
    removed: u64,
}

impl FileCounts {
    /// `added` new files and `removed` live ones.
    pub(super) fn new(added: usize, removed: u64) -> Self {
        Self {
            added: count(added),
            removed,
        }
    }

    /// `added` new files, none removed.
    pub(super) fn added(added: u64) -> Self {
        Self { added, removed: 0 }
    }

    /// The files of `staged`; a file that gets a new deletion vector is removed and added again.
    pub(super) fn of(staged: &StagedCommit) -> Self {
        let selected = |r: &[StagedRemoves]| -> usize {
            r.iter()
                .map(|r| r.selection.iter().filter(|s| **s).count())
                .sum()
        };
        let marked = selected(&staged.dv_updates);
        let adds: usize = staged
            .adds
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum();
        Self {
            added: count(adds + marked),
            removed: count(selected(&staged.removes) + marked),
        }
    }
}

fn count(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// The write landed as `version`.
pub(super) fn landed(version: u64, files: FileCounts) -> TableWriteOutcome {
    TableWriteOutcome::Committed {
        version: TableVersion::Delta { version },
        rows: None,
        files_added: files.added,
        files_removed: files.removed,
        bytes_added: None,
    }
}

/// An earlier attempt had landed. `version` holds its change but may be later than the one that
/// made it: a `txn` action does not say its version.
pub(super) fn deduplicated(version: u64) -> TableWriteOutcome {
    TableWriteOutcome::Deduplicated {
        version: TableVersion::Delta { version },
    }
}

/// The write had nothing to commit; the table stays at `version`.
pub(super) fn skipped(version: u64) -> TableWriteOutcome {
    TableWriteOutcome::Skipped {
        reason: SkipReason::EmptyCommit,
        base: TableVersion::Delta { version },
    }
}

/// What the commit loop reports for a commit of `files`.
pub(super) fn committed(done: &Committed, files: FileCounts) -> TableWriteOutcome {
    if done.deduplicated {
        deduplicated(done.version)
    } else {
        landed(done.version, files)
    }
}
