// SPDX-License-Identifier: Apache-2.0
//! The Delta table committer (0.4 commit protocol §9): `prepare` makes what a task staged a value
//! any process can commit, `commit` writes the parts of a write as one table version and deletes
//! the files no commit can hold, `abort` deletes the files of parts that will not be committed.
//!
//! Internal to this crate: no public trait. A batch write is `prepare` then `commit` with one
//! part and never encodes it.

use std::sync::Arc;

use delta_kernel::SnapshotRef;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::IngestMarks;
use object_store::path::Path;

use super::checkpoint::spawn_checkpoint;
use super::files::delete_files;
use crate::commit::actions::SchemaOp;
use crate::commit::prepared::{CommitKey, PreparedCommit, TaskCounts};
use crate::commit::winner::{files_of, read_one};
use crate::commit::{
    CommitFailure, Committed, ReadSet, RetryLimits, StagedCommit, WINNERS_PER_READ, WRITE_ID_TAG,
    commit_known, idempotency_app_id,
};
use crate::engine::DeltaEngine;

/// Delta's `delta.checkpointInterval` default.
const DEFAULT_CHECKPOINT_INTERVAL: u64 = 10;

/// Starts a checkpoint of the version `committed` made when `snapshot`'s table has
/// `delta.checkpointInterval` commits since its last one.
pub(crate) fn checkpoint_if_due(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    committed: &Committed,
    name: String,
) {
    let interval = snapshot
        .table_properties()
        .checkpoint_interval
        .map_or(DEFAULT_CHECKPOINT_INTERVAL, std::num::NonZero::get);
    if committed
        .commits_since_checkpoint
        .is_some_and(|n| n >= interval)
    {
        // The commit has landed: the checkpoint runs detached from the statement (its
        // cancellation and its end), so it can never turn a landed write into a failure.
        spawn_checkpoint(engine, committed.version, name);
    }
}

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
    /// The committer settles the parts' files, so a caller deletes none, whatever this returns:
    /// - the commit surely did not land: they are deleted, unless a part was read back from its
    ///   bytes (its owner may try again);
    /// - its outcome is unknown: they stay;
    /// - an earlier commit of `key` is found: fresh parts are not in it, so their files are
    ///   deleted. A part read back from its bytes may be the very one that landed (and an answer
    ///   that was lost leaves the same doubt), so then the landed commit is read and only the
    ///   files it does not name are deleted; all stay when it cannot be read.
    ///
    /// A call must not be repeated while an earlier call with the same parts may still run: it
    /// could commit files this one deletes.
    pub(crate) async fn commit(
        &self,
        key: CommitKey,
        prepared: Vec<PreparedCommit>,
        read: ReadSet,
    ) -> Result<CommitOutcome, CommitFailure> {
        self.commit_evolving(key, prepared, read, Vec::new(), IngestMarks::default())
            .await
    }

    /// [`Self::commit`], which also makes the schema changes `schema_ops` and moves the push-ingest
    /// marks `marks`. They are the driver's to give: no part carries them.
    pub(super) async fn commit_evolving(
        &self,
        key: CommitKey,
        prepared: Vec<PreparedCommit>,
        read: ReadSet,
        schema_ops: Vec<SchemaOp>,
        marks: IngestMarks,
    ) -> Result<CommitOutcome, CommitFailure> {
        let files: Vec<Path> = prepared.iter().flat_map(|p| p.files.clone()).collect();
        let recovered = prepared.iter().any(|p| p.recovered);
        let done = self
            .commit_parts(key.clone(), prepared, read, schema_ops, marks)
            .await;
        let (committed, counts) = self.settle(&key, files, recovered, done).await?;
        Ok(CommitOutcome { committed, counts })
    }

    /// Commits `staged` as it is: a write that also changes the table (its schema, metadata or
    /// protocol), so it cannot be a part. `files` are settled as [`Self::commit`] settles the
    /// files of fresh parts.
    pub(crate) async fn commit_whole(
        &self,
        staged: StagedCommit,
        files: Vec<Path>,
    ) -> Result<Committed, CommitFailure> {
        let key = CommitKey::Batch {
            write_id: staged.write_id.clone(),
            user_key: staged.idempotency_key.clone(),
        };
        let snapshot = Arc::clone(self.snapshot);
        let done = commit_known(self.engine, snapshot, staged, self.limits)
            .await
            .map(|committed| (committed, ()));
        let (committed, ()) = self.settle(&key, files, false, done).await?;
        Ok(committed)
    }

    /// Deletes or keeps `files` by how the commit of `key` ended (see [`Self::commit`]), and
    /// writes a checkpoint when one is due.
    async fn settle<T>(
        &self,
        key: &CommitKey,
        files: Vec<Path>,
        recovered: bool,
        done: Result<(Committed, T), CommitFailure>,
    ) -> Result<(Committed, T), CommitFailure> {
        let (committed, rest) = match done {
            Ok(done) => done,
            Err(failure) => {
                if failure.not_landed && !recovered {
                    self.delete(files).await;
                }
                return Err(failure);
            }
        };
        if committed.deduplicated && !recovered {
            self.delete(files).await;
        } else if committed.deduplicated || committed.found_by_landed_check {
            self.delete_unused(key, &committed, files).await;
        }
        if !committed.deduplicated {
            checkpoint_if_due(self.engine, self.snapshot, &committed, self.name.to_owned());
        }
        Ok((committed, rest))
    }

    async fn commit_parts(
        &self,
        key: CommitKey,
        prepared: Vec<PreparedCommit>,
        read: ReadSet,
        schema_ops: Vec<SchemaOp>,
        marks: IngestMarks,
    ) -> Result<(Committed, TaskCounts), CommitFailure> {
        let (mut staged, counts) = PreparedCommit::merge(prepared, key, read, self.snapshot)
            .map_err(|error| CommitFailure {
                error,
                not_landed: true,
            })?;
        staged.actions.schema_ops = schema_ops;
        staged.ingest_marks = marks;
        let snapshot = Arc::clone(self.snapshot);
        let committed = commit_known(self.engine, snapshot, staged, self.limits).await?;
        Ok((committed, counts))
    }

    /// Deletes those of `files` that the landed commit of `key` does not name; none when that
    /// commit cannot be found or read.
    async fn delete_unused(&self, key: &CommitKey, committed: &Committed, mut files: Vec<Path>) {
        let (key, version, table) = (key.clone(), committed.version, self.name.to_owned());
        let by_key = committed.deduplicated;
        let named = self
            .engine
            .delta_blocking(move |engine| {
                let landed = if by_key {
                    landed_version(engine, &key, version, &table)?
                } else {
                    Some(version)
                };
                landed.map(|v| files_of(engine, v, &table)).transpose()
            })
            .await
            .flatten();
        match named {
            Ok(Some(named)) => {
                files.retain(|path| !named.contains(path));
                self.delete(files).await;
            }
            Ok(None) => tracing::warn!(
                table = self.name,
                "the landed commit of a repeated Delta write was not found; its files are kept"
            ),
            Err(error) => tracing::warn!(
                %error,
                table = self.name,
                "the landed commit of a Delta write could not be read; its files are kept"
            ),
        }
    }

    /// Deletes the files of parts that were never given to [`Self::commit`] (best effort).
    #[cfg_attr(not(test), expect(dead_code, reason = "for the Delta streaming sink"))]
    pub(crate) async fn abort(&self, prepared: Vec<PreparedCommit>) {
        // A part read back from bytes may name any file under the table, a live one
        // included, so its files are left to VACUUM.
        let files = prepared
            .into_iter()
            .filter(|p| !p.recovered)
            .flat_map(|p| p.files)
            .collect();
        self.delete(files).await;
    }

    /// Deletes `files` (best effort). A part may come from bytes, so a path outside the table or
    /// in its log is left alone.
    async fn delete(&self, mut files: Vec<Path>) {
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

/// The version of the commit that carries `key`, looked for from `newest` back over at most
/// [`WINNERS_PER_READ`] commits. Runs on the log pool.
fn landed_version(
    engine: &DeltaEngine,
    key: &CommitKey,
    newest: u64,
    table: &str,
) -> Result<Option<u64>, KrishivError> {
    let CommitKey::Batch { write_id, user_key } = key;
    let app_id = user_key.as_deref().map(idempotency_app_id);
    for version in (0..=newest).rev().take(WINNERS_PER_READ) {
        // The log before this version was cleaned up.
        let Some(commit) = read_one(engine, version, table)? else {
            return Ok(None);
        };
        let keyed = |(id, _): &(String, Option<i64>)| Some(id) == app_id.as_ref();
        if commit.tag(WRITE_ID_TAG) == Some(write_id.as_str()) || commit.txns.iter().any(keyed) {
            return Ok(Some(version));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
