// SPDX-License-Identifier: Apache-2.0
//! The Delta table committer (0.4 commit protocol §9): `prepare` makes what a task staged a value
//! any process can commit, `commit` writes the parts of a write as one table version, `abort`
//! deletes the files of parts that will not be committed.
//!
//! Internal to this crate: no public trait. A batch write is `prepare` then `commit` with one
//! part and never encodes it.

use std::sync::Arc;

use delta_kernel::SnapshotRef;
use krishiv_common::error::KrishivError;
use object_store::path::Path;

use super::checkpoint::spawn_checkpoint;
use super::files::delete_files;
use crate::commit::prepared::{CommitKey, PreparedCommit, TaskCounts};
use crate::commit::{Committed, ReadSet, RetryLimits, StagedCommit, commit};
use crate::engine::DeltaEngine;

/// Delta's `delta.checkpointInterval` default.
const DEFAULT_CHECKPOINT_INTERVAL: u64 = 10;

/// What a commit did.
#[derive(Debug)]
pub(crate) struct CommitOutcome {
    pub(crate) committed: Committed,
    /// The sum of the parts' counts.
    #[cfg_attr(not(test), expect(dead_code, reason = "for the Delta streaming sink"))]
    pub(crate) counts: TaskCounts,
}

/// Commits writes to one table, from the snapshot they were planned on.
pub(crate) struct DeltaCommitter<'a> {
    engine: &'a DeltaEngine,
    /// The table's name in checkpoint messages.
    name: &'a str,
    snapshot: &'a SnapshotRef,
    limits: RetryLimits,
}

impl<'a> DeltaCommitter<'a> {
    pub(crate) fn new(
        engine: &'a DeltaEngine,
        name: &'a str,
        snapshot: &'a SnapshotRef,
        limits: RetryLimits,
    ) -> Self {
        Self {
            engine,
            name,
            snapshot,
            limits,
        }
    }

    /// `staged` as a part, with the commit's key and read set. `files` are the data files it
    /// needs, already durable at their final place.
    pub(crate) fn prepare(
        &self,
        staged: StagedCommit,
        files: Vec<Path>,
    ) -> Result<(CommitKey, ReadSet, PreparedCommit), KrishivError> {
        PreparedCommit::split(staged, self.snapshot, files)
    }

    /// Commits `prepared` as one version, once per `key`. A batch key's write id is looked for
    /// only in the commits after the committer's snapshot; its user key also in the snapshot. So
    /// a repeat of a write without a user key must start from the snapshot of the first try.
    ///
    /// No file is deleted here, also when an earlier commit of `key` is found: a part read back
    /// from its bytes may be the very one that landed. The caller deletes the files it knows to
    /// be of this attempt only.
    pub(crate) async fn commit(
        &self,
        key: CommitKey,
        prepared: Vec<PreparedCommit>,
        read: ReadSet,
    ) -> Result<CommitOutcome, KrishivError> {
        let (staged, counts) = PreparedCommit::merge(prepared, key, read, self.snapshot)?;
        let committed = commit(self.engine, Arc::clone(self.snapshot), staged, self.limits).await?;
        let interval = self
            .snapshot
            .table_properties()
            .checkpoint_interval
            .map_or(DEFAULT_CHECKPOINT_INTERVAL, std::num::NonZero::get);
        if !committed.deduplicated
            && committed
                .commits_since_checkpoint
                .is_some_and(|n| n >= interval)
        {
            // The commit has landed: the checkpoint runs detached from the statement (its
            // cancellation and its end), so it can never turn a landed write into a failure.
            spawn_checkpoint(self.engine, committed.version, self.name.to_owned());
        }
        Ok(CommitOutcome { committed, counts })
    }

    /// Deletes the files of parts that were never given to [`Self::commit`] (best effort). A part
    /// may come from bytes, so a path outside the table or in its log is left alone.
    #[cfg_attr(not(test), expect(dead_code, reason = "for the Delta streaming sink"))]
    pub(crate) async fn abort(&self, prepared: Vec<PreparedCommit>) {
        for part in prepared {
            let mut files = part.files;
            files.retain(|path| {
                let own = self.engine.root().url_of(path).is_ok()
                    && path.parts().all(|p| p.as_ref() != "_delta_log");
                if !own {
                    tracing::warn!(%path, "a prepared Delta commit names a file that is not its own");
                }
                own
            });
            delete_files(self.engine, &files).await;
        }
    }
}

#[cfg(test)]
mod tests;
