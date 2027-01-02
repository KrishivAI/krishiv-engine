// SPDX-License-Identifier: Apache-2.0
//! The commit of one epoch: the files that its tasks prepared, in one append snapshot.
//!
//! The snapshot's summary carries the sink's mark (query, sink, epoch), and with a commit from a
//! run that names itself also its writer and its fence. Every group is decided against the mark
//! that the table holds ([`GroupCommit::decide`]), and the commit loop looks for the mark again
//! at each attempt, so an epoch that landed is never added twice.
//!
//! A mark that is certainly lost ([`HeldMark::on`]: the table was put back to an older snapshot)
//! fails every group unless `onLostCommitMark` says otherwise, also a new epoch and a
//! recovered one without files: its mark would move past the rows that are gone, and no later
//! start could tell. A mark that `expire_snapshots` may have removed is written again. The table
//! may also be put back while a commit is under way: the loop compares the mark at each rebase
//! with the one the group was decided from, and another one starts the commit again.
//!
//! The prepared files are never deleted here, whatever the outcome: the checkpoint names them and
//! a later attempt commits them.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, ManifestContentType, ManifestStatus, SnapshotRetention, TableMetadata,
};
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivIcebergCommitConflict,
    KrishivStreamStagedFileMissing,
};
use krishiv_exec::mv_table::{
    GroupAction, GroupCommit, OnLostMark, SINK_FENCE, SINK_WRITER, SinkFence, SinkLineage,
    SinkMark, mark_lost,
};
use krishiv_stream::StreamCommitOutcome;
use krishiv_types::stream::{QueryId, SinkId};

use super::super::append::{WRITE_ID_PROP, WriteIds, write_new_manifests};
use super::super::commit::{CommitClock, CommitContext, CommitTable, commit_validated};
use super::super::data_file::data_file;
use super::super::dynamic::records::{RecordsError, missing_files};
use super::super::dynamic::staged::StagedFile;
use super::super::filter::widen_partition;
use super::super::maintenance::expire::Defaults;
use super::super::manifest_avro;
use super::super::manifest_read::read_manifest;
use super::super::scan::{read_manifest_files, snapshot_refs};
use super::super::sink::{random_uuid, snapshot_id};
use super::super::storage::{Registered, from_iceberg};
use super::super::validate::{HeldMark, SeenHistory, Validation, marked, ref_history};
use super::compat::incompatible;
use super::payload::Payload;
use super::recover::OwnFiles;

/// How often a commit starts again because the table's schema or the sink's mark changed under it.
const TABLE_CHANGES: usize = 5;

/// What a group does whose files the table can no longer take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OnIncompatible {
    /// The query fails.
    Fail,
    /// The group's files are left out; its mark is committed.
    Skip,
}

/// One group to commit.
pub(super) struct Group {
    /// The group's epoch.
    pub(super) epoch: u64,
    /// The newest epoch whose mark the table must hold.
    pub(super) committed_through: Option<u64>,
    /// Whether a recovery commits it.
    pub(super) recovered: bool,
    /// Whether any group of the recovery has files.
    pub(super) recovered_set_has_files: bool,
    /// The highest generation that prepared one of its transactions.
    pub(super) generation: Option<u32>,
}

/// Commits the groups of one sink.
pub(super) struct Committer {
    pub(super) registered: Registered,
    pub(super) file_io: FileIO,
    pub(super) table: Arc<dyn CommitTable>,
    pub(super) clock: Arc<dyn CommitClock>,
    pub(super) max_metadata_bytes: u64,
    pub(super) branch: String,
    /// The uuid of the table that the query started on.
    pub(super) uuid: String,
    pub(super) mark: SinkMark,
    pub(super) query: QueryId,
    pub(super) sink: SinkId,
    pub(super) writer: Option<SinkLineage>,
    /// `krishiv.stream.writerScope`; none for the query's own id.
    pub(super) scope: Option<String>,
    /// `krishiv.stream.writerToken`.
    pub(super) token: Option<u64>,
    /// This run's generation, known from its first live commit on.
    pub(super) generation: Mutex<Option<u32>>,
    pub(super) on_lost: OnLostMark,
    pub(super) on_incompatible: OnIncompatible,
    /// The mark that an earlier group of this recovery found lost.
    pub(super) lost: Mutex<Option<u64>>,
    /// What this sink has seen of the table's history.
    pub(super) seen: Mutex<Arc<SeenHistory>>,
}

/// The writer token and generation that a commit is checked with.
struct Fence {
    check: SinkFence,
    /// Whether the commit stores it.
    store: bool,
}

/// The sink's newest mark in the table.
#[derive(Debug, Clone, Copy)]
struct Stored {
    epoch: u64,
    timestamp_ms: i64,
}

impl Committer {
    /// Tells the sink its run's generation, which only [`super::recover`] is given.
    pub(super) fn run_as(&self, generation: u32) {
        let mut own = self
            .generation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *own = (*own).max(Some(generation));
    }

    /// The fence of `group`'s commit.
    ///
    /// A start commits the restored groups before the sink knows its generation. They carry the
    /// one that prepared them: the table cannot hold a higher one, as every run commits what it
    /// restored before its own epochs. A restored group without transactions has none; it is
    /// checked by its token alone and stores nothing.
    fn fence(&self, group: &Group) -> Result<Fence, KrishivError> {
        let own = *self
            .generation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let known = own.max(group.generation);
        Ok(Fence {
            check: SinkFence::new(
                self.mark.clone(),
                self.scope.as_deref(),
                self.token,
                known.map_or(i64::MAX.unsigned_abs(), u64::from),
            )?,
            store: known.is_some(),
        })
    }

    /// Commits `group` with the files of `payloads`.
    ///
    /// # Errors
    /// A lost mark, a replaced run, files that the table cannot take or that are gone, and the
    /// commit loop's errors.
    pub(super) async fn commit(
        &self,
        group: &Group,
        payloads: &[Payload],
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let mut changes = 0;
        loop {
            let base = self.table.load(true).await?;
            self.see(&base);
            let result = self.attempt(group, payloads, &base).await;
            let error = match &result {
                Err(error) => error,
                // The table holds the group's mark, perhaps only since `base` was read: no loss.
                Ok(StreamCommitOutcome::NoOp) => return result,
                Ok(_) => {
                    self.record_loss(group, &base);
                    return result;
                }
            };
            // The two conflicts that an append has: the schema or the sink's mark changed during
            // the loop. The files may still fit the new schema, and a lost mark is for the option
            // to decide, which the next round does.
            if error.error_class() != ErrorClass::KrishivIcebergCommitConflict
                || changes == TABLE_CHANGES
            {
                return result;
            }
            let now = self.table.load(true).await?;
            if now.current_schema_id() == base.current_schema_id()
                && self.held(group, &now, &self.seen()) == self.held(group, &base, &self.seen())
            {
                return result;
            }
            changes += 1;
        }
    }

    async fn attempt(
        &self,
        group: &Group,
        payloads: &[Payload],
        base: &TableMetadata,
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let name = self.table.name();
        self.same_table(base, payloads)?;
        let fence = self.fence(group)?;
        let seen = self.seen();
        let held = self.held(group, base, &seen);
        let validation = Validation {
            own_mark: Some((self.mark.clone(), group.epoch)),
            writer: self.writer.clone(),
            fence: Some(fence.check.clone()),
            staged_schema_id: Some(base.current_schema_id()),
            decided_from: Some((held, seen)),
            ..Validation::none()
        };
        validation.admit_fence(base, &name)?;
        validation.admit_writer(base, &self.branch, &name)?;

        let stored = self.stored(base);
        let at = stored.map(|s| s.epoch);
        if let Some(expected) = group.committed_through.filter(|c| at < Some(*c))
            && self.on_lost == OnLostMark::Fail
        {
            if held.rolled_back {
                return Err(mark_lost(&self.mark, &name, group.epoch, at, expected));
            }
            tracing::warn!(
                table = name,
                epoch = group.epoch,
                expected,
                "the mark of the stream's last commit is not in the table's history, which \
                 expire_snapshots cut: the rows of that commit cannot be checked"
            );
        }
        // A file set that landed under an older mark is not committed again with this one.
        let staged: Vec<(&Payload, &StagedFile)> = payloads
            .iter()
            .filter(|p| at.is_none_or(|at| p.files.epoch > at))
            .flat_map(|p| p.files.files.iter().map(move |f| (p, f)))
            .collect();
        let action = GroupCommit {
            group: group.epoch,
            committed_through: group.committed_through,
            recovered: group.recovered,
            recovered_set_has_files: group.recovered_set_has_files,
            lost_before: self.lost_before(group),
        }
        .decide(at, self.on_lost, staged.is_empty());
        let files = match action {
            GroupAction::Replay => return Ok(StreamCommitOutcome::NoOp),
            GroupAction::Fail { stored, expected } => {
                return Err(mark_lost(&self.mark, &name, group.epoch, stored, expected));
            }
            GroupAction::SkipEmpty if !self.mark_ages(base, stored)? => {
                return Ok(StreamCommitOutcome::SkippedEmpty);
            }
            GroupAction::SkipEmpty | GroupAction::MarkOnly => Vec::new(),
            GroupAction::CommitAll => staged,
            GroupAction::CommitUnseen => self.unseen(base, staged).await?,
        };
        let files = match self.refusal(base, &files) {
            None => files,
            Some(_) if self.on_incompatible == OnIncompatible::Skip => Vec::new(),
            Some(reason) => {
                let message = format!(
                    "{reason}. To go on without the rows of these files, set the sink option \
                     onIncompatibleGroup to skip."
                );
                return Err(self.conflict(base, message, &files));
            }
        };
        if group.recovered {
            self.check_owned(base, &files)?;
            self.check_files(&files).await?;
        }
        let stored_fence = fence.store.then_some(&fence.check);
        self.append(group.epoch, base, &files, &validation, stored_fence)
            .await
    }

    /// Refuses a table that was made again under the same name, and a branch that is gone.
    fn same_table(&self, base: &TableMetadata, payloads: &[Payload]) -> Result<(), KrishivError> {
        let name = self.table.name();
        let uuid = base.uuid().to_string();
        let staged_for = payloads
            .iter()
            .map(|p| p.table.as_str())
            .chain([self.uuid.as_str()])
            .find(|staged| *staged != uuid);
        if let Some(staged) = staged_for {
            return Err(self.conflict(
                base,
                format!(
                    "the table {name} was dropped and created again: the stream's files are for \
                     the table with the uuid {staged}, and the table now has {uuid}"
                ),
                &[],
            ));
        }
        if let Some(p) = payloads.iter().find(|p| p.branch != self.branch) {
            return Err(internal(format!(
                "the files of epoch {} are for the branch {:?} of the table {name}, the query \
                 writes {:?}",
                p.files.epoch, p.branch, self.branch
            )));
        }
        if self.branch != "main" && !snapshot_refs(base)?.contains_key(&self.branch) {
            return Err(self.conflict(
                base,
                format!("the table {name} has no branch {:?}", self.branch),
                &[],
            ));
        }
        Ok(())
    }

    /// The epoch of this sink's newest mark on the branch.
    pub(super) fn stored_epoch(&self, base: &TableMetadata) -> Option<u64> {
        self.stored(base).map(|s| s.epoch)
    }

    /// The newest mark of this sink on the branch.
    fn stored(&self, base: &TableMetadata) -> Option<Stored> {
        ref_history(base, &self.branch)
            .into_iter()
            .filter_map(|id| base.snapshot_by_id(id))
            .find_map(|s| {
                let (mark, epoch) = marked(&s.summary().additional_properties)?;
                (mark == self.mark).then(|| Stored {
                    epoch,
                    timestamp_ms: s.timestamp_ms(),
                })
            })
    }

    /// What `group` is decided from in `base`.
    fn held(&self, group: &Group, base: &TableMetadata, seen: &SeenHistory) -> HeldMark {
        let through = group.committed_through;
        HeldMark::on(base, &self.branch, &self.mark, through, seen)
    }

    /// What this sink has seen of the table's history.
    pub(super) fn seen(&self) -> Arc<SeenHistory> {
        Arc::clone(&self.seen.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Remembers the history that `m` shows.
    fn see(&self, m: &TableMetadata) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        *seen = Arc::new(seen.with(m, &self.branch, &self.mark));
    }

    /// What an earlier group of this recovery found lost.
    fn lost_before(&self, group: &Group) -> Option<u64> {
        let mut lost = self.lost.lock().unwrap_or_else(PoisonError::into_inner);
        if !group.recovered {
            *lost = None;
            return None;
        }
        *lost
    }

    /// Records the loss that `group`, which is written now, found in `base`: its own mark hides it
    /// from the later groups. An attempt that failed records nothing, as the mark may be back when
    /// the next one looks.
    fn record_loss(&self, group: &Group, base: &TableMetadata) {
        if !group.recovered {
            return;
        }
        let stored = self.stored_epoch(base);
        let mut lost = self.lost.lock().unwrap_or_else(PoisonError::into_inner);
        if lost.is_none() {
            *lost = group.committed_through.filter(|c| stored < Some(*c));
        }
    }

    /// Whether the snapshot with the mark is so old that `expire_snapshots` may soon remove it: a
    /// quiet stream then commits its mark again, or the next start would find it lost.
    fn mark_ages(
        &self,
        base: &TableMetadata,
        stored: Option<Stored>,
    ) -> Result<bool, KrishivError> {
        let Some(stored) = stored else {
            return Ok(false);
        };
        let now = self.clock.now_ms();
        let own = snapshot_refs(base)?
            .remove(&self.branch)
            .and_then(|r| match r.retention {
                SnapshotRetention::Branch {
                    max_snapshot_age_ms,
                    ..
                } => max_snapshot_age_ms,
                SnapshotRetention::Tag { .. } => None,
            });
        let keep = own.unwrap_or_else(|| Defaults::of(base, now).max_snapshot_age_ms);
        Ok(now.saturating_sub(stored.timestamp_ms) > keep / 2)
    }

    /// `staged` without the files that are live on the branch.
    async fn unseen<'a>(
        &self,
        base: &TableMetadata,
        mut staged: Vec<(&'a Payload, &'a StagedFile)>,
    ) -> Result<Vec<(&'a Payload, &'a StagedFile)>, KrishivError> {
        let Some(head) = base.snapshot_for_ref(&self.branch) else {
            return Ok(staged);
        };
        let max = self.max_metadata_bytes;
        let version = base.format_version() as u8;
        for f in read_manifest_files(&self.file_io, head.manifest_list(), version, max).await? {
            if staged.is_empty() {
                break;
            }
            if f.content != ManifestContentType::Data {
                continue;
            }
            let refused = "a streaming write to an Iceberg table with encrypted manifests";
            let bytes = read_manifest(&self.file_io, &f, refused, max).await?;
            let (entries, _) = manifest_avro::parse_avro(&bytes)
                .map_err(from_iceberg)?
                .into_parts();
            let live: BTreeSet<&str> = entries
                .iter()
                .filter(|e| e.status() != ManifestStatus::Deleted)
                .map(|e| e.data_file().file_path())
                .collect();
            staged.retain(|(_, file)| !live.contains(file.location()));
        }
        Ok(staged)
    }

    /// Why the table cannot take `files`.
    fn refusal(&self, base: &TableMetadata, files: &[(&Payload, &StagedFile)]) -> Option<String> {
        files
            .iter()
            .map(|(p, _)| (p.files.schema_id, p.files.spec_id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .find_map(|(schema, spec)| incompatible(base, schema, spec))
    }

    /// Refuses files that this sink did not stage: the locations come from the checkpoint, and a
    /// damaged or changed one could name any file that the server can read.
    fn check_owned(
        &self,
        base: &TableMetadata,
        files: &[(&Payload, &StagedFile)],
    ) -> Result<(), KrishivError> {
        if files.is_empty() {
            return Ok(());
        }
        let own = OwnFiles::of(&self.registered, base, self.query, &self.sink)?;
        for (p, f) in files {
            if !own.holds(f.location())? {
                let message = format!(
                    "the checkpoint names the file {} for epoch {}, which is not a file that this \
                     query staged in the table's data folder. If write.data.path was changed \
                     while the query had files to commit, set it back, start the query once, and \
                     change it again",
                    f.location(),
                    p.files.epoch
                );
                return Err(self.conflict(base, message, &[(*p, *f)]));
            }
        }
        Ok(())
    }

    /// Refuses files that are gone: the append would name them, and every read would then fail.
    async fn check_files(&self, files: &[(&Payload, &StagedFile)]) -> Result<(), KrishivError> {
        let urls = files.iter().map(|(_, f)| f.location());
        let missing = missing_files(&self.registered.io, self.registered.paths.as_ref(), urls)
            .await
            .map_err(|e| match e {
                RecordsError::Storage(e) => e,
                other => internal(other.to_string()),
            })?;
        let gone: BTreeSet<&str> = missing.iter().map(String::as_str).collect();
        let first = files
            .iter()
            .filter(|(_, f)| gone.contains(f.location()))
            .map(|(p, f)| (p.files.epoch, f.location()))
            .min();
        match first {
            None => Ok(()),
            Some((epoch, path)) => Err(KrishivStreamStagedFileMissing {
                epoch: epoch.to_string(),
                table: self.table.name(),
                count: gone.len().to_string(),
                path: path.to_owned(),
            }
            .into()),
        }
    }

    async fn append(
        &self,
        epoch: u64,
        base: &TableMetadata,
        files: &[(&Payload, &StagedFile)],
        validation: &Validation,
        fence: Option<&SinkFence>,
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let entries = files
            .iter()
            .map(|(p, f)| self.entry(base, p, f))
            .collect::<Result<Vec<_>, _>>()?;
        let mut manifests = Vec::new();
        let made = write_new_manifests(
            &self.file_io,
            base,
            entries,
            snapshot_id(base),
            &random_uuid(),
            &mut manifests,
        )
        .await;
        let mut new = match made {
            Ok(new) => new,
            Err(e) => {
                for path in &manifests {
                    super::super::storage::delete_or_warn(&self.file_io, path).await;
                }
                return Err(e);
            }
        };
        new.keep_data_files = true;
        if let Some(fence) = fence {
            new.properties.push((fence.property(), fence.to_text()));
        }
        let [(_, query_id), sink, epoch] = self.mark.iceberg_summary(epoch);
        let mut extra = vec![sink, epoch];
        extra.extend(
            self.writer
                .as_ref()
                .map(|w| (SINK_WRITER, w.current().to_text())),
        );
        extra.extend(fence.map(|f| (SINK_FENCE, f.to_tag())));
        let write_id = random_uuid();
        let ids = WriteIds {
            branch: &self.branch,
            write_id: &write_id,
            query_id: Some(&query_id),
            idempotency_key: None,
            extra: &extra,
        };
        let cx = CommitContext {
            io: &self.file_io,
            clock: self.clock.as_ref(),
            max_metadata_bytes: self.max_metadata_bytes,
        };
        let after =
            commit_validated(self.table.as_ref(), cx, base, &mut new, ids, validation).await?;
        self.see(&after);
        let ours = after
            .snapshots()
            .any(|s| s.summary().additional_properties.get(WRITE_ID_PROP) == Some(&write_id));
        if ours {
            Ok(StreamCommitOutcome::Committed)
        } else if validation.replay_in(&after, &self.branch).is_some() {
            Ok(StreamCommitOutcome::NoOp)
        } else {
            Err(internal(format!(
                "the commit to the table {} answered without the snapshot it made",
                self.table.name()
            )))
        }
    }

    /// The manifest entry of `file`: written with the payload's schema and spec, its partition
    /// values in the types that the columns have today.
    fn entry(
        &self,
        base: &TableMetadata,
        payload: &Payload,
        file: &StagedFile,
    ) -> Result<(i32, DataFile), KrishivError> {
        let (schema_id, spec_id) = (payload.files.schema_id, payload.files.spec_id);
        let schema = base.schema_by_id(schema_id).ok_or_else(|| {
            internal(format!(
                "the table {} no longer has the schema {schema_id}",
                self.table.name()
            ))
        })?;
        let written = file.written(base, schema_id, spec_id)?;
        let entry = widen_partition(data_file(&written, schema)?, base, spec_id)?;
        Ok((spec_id, entry))
    }

    fn conflict(
        &self,
        base: &TableMetadata,
        message: String,
        files: &[(&Payload, &StagedFile)],
    ) -> KrishivError {
        let head = base
            .snapshot_for_ref(&self.branch)
            .map_or_else(|| "none".to_owned(), |s| s.snapshot_id().to_string());
        let files: Vec<&str> = files.iter().take(10).map(|(_, f)| f.location()).collect();
        KrishivIcebergCommitConflict {
            table: self.table.name(),
            snapshot_id: head,
            conflicting_snapshot_id: "none".to_owned(),
            check: "staged files".to_owned(),
            message,
            files: files.join(", "),
        }
        .into()
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
