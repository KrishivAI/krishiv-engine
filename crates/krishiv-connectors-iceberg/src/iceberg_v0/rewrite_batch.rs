// SPDX-License-Identifier: Apache-2.0
//! One `rewrite_data_files` call: its groups' staged files, the commits that replace the old files, and the removal of
//! the delete files that no longer apply to anything.
//!
//! A group's query writes through a sink that stages its files instead of committing them. [`IcebergRewriteBatch`]
//! owns the staged files until a commit takes them, [`RewriteBatch::abort`] deletes them, or the batch is dropped.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::future::BoxFuture;
use iceberg::spec::TableMetadata;
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivIcebergCommitConflict,
    KrishivUnsupportedFeature,
};
use krishiv_exec::planner::{
    PartialProgress, RewriteBatch, RewriteCadence, RewriteCommit, RowLevelWrite, TableWriteOutcome,
};
use krishiv_exec::{Result, Sink};
use krishiv_io::PushdownExpr;

use super::append::WriteIds;
use super::commit::{CommitClock, REMOVED};
use super::filter::{Compaction, DeleteKey, Removals};
use super::maintenance::rewrite_options::RewriteOptions;
use super::row_level::{IcebergRowLevel, compaction_of, overwrite_of};
use super::scan::{PlanEnv, plan, schema_fields, table_snapshot};
use super::sink::{
    Overwrite, StageSlot, WriteTarget, Written, commit_overwrite, io_clock, random_uuid,
};
use super::validate::{Isolation, Validation};
use crate::plan::deletes::TaskDeletes;
use crate::plan::entry::{DataFileEntry, ManifestFilter};
use crate::plan::metrics::WriterMetrics;
use crate::plan::prune::PruneOptions;
use crate::plan::snapshot::VersionSpec;

/// How often the dangling deletes are derived before a table that keeps moving is a conflict: Iceberg's default
/// `commit.retry.num-retries` (4) and the first attempt.
const REMOVAL_ATTEMPTS: usize = 5;

/// A group between the start of its query and its commit.
struct Staged {
    /// Filled by the group's sink once every file is written.
    slot: StageSlot,
    /// The files the group replaces.
    touched: Vec<(Arc<DataFileEntry>, TaskDeletes)>,
    /// The filter the group was read with, which bounds the conflict check.
    filter: Option<PushdownExpr>,
    compaction: Compaction,
}

/// The groups of one rewrite, planned at one snapshot.
pub(crate) struct IcebergRewriteBatch {
    level: IcebergRowLevel,
    target: Arc<WriteTarget>,
    isolation: Isolation,
    cadence: RewriteCadence,
    clock: Arc<dyn CommitClock>,
    staged: Mutex<HashMap<usize, Staged>>,
    /// Whether a commit was attempted: the table may have moved past the snapshot the rewrite read.
    attempted: AtomicBool,
    /// What the last commit that landed made ([`RewriteBatch::committed_outcome`]).
    committed: Mutex<Option<TableWriteOutcome>>,
    /// Snapshot summary entries that say what ran the rewrite.
    marks: Vec<(&'static str, String)>,
    /// [`Validation::stopped`] of its commits.
    stopped: fn() -> Option<KrishivError>,
}

/// The snapshot summary entry of a compaction no user asked for.
const AUTO_COMPACT_PROP: &str = "krishiv.auto-compact";

impl fmt::Debug for IcebergRewriteBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergRewriteBatch")
            .field("cadence", &self.cadence)
            .field("staged", &lock(&self.staged).len())
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl IcebergRewriteBatch {
    pub(super) fn new(
        level: IcebergRowLevel,
        target: Arc<WriteTarget>,
        isolation: Isolation,
        options: &BTreeMap<String, String>,
    ) -> Result<Self> {
        // `plan_rewrite` refused the options the strategy does not take; a z-order's are the largest set.
        // Without a snapshot it read none of them, and neither does this.
        let cadence = if target.base.current_snapshot().is_some() {
            let table_target = target
                .base
                .properties()
                .get(super::write::TARGET_FILE_SIZE)
                .map(String::as_str);
            let o = RewriteOptions::parse(
                options,
                krishiv_exec::planner::RewriteStrategy::ZOrder,
                table_target,
                &|id| target.base.partition_spec_by_id(id).is_some(),
            )?;
            RewriteCadence {
                max_concurrent: o.max_concurrent_groups,
                partial: o.partial_progress.then_some(PartialProgress {
                    max_commits: o.max_commits,
                    max_failed_commits: o.max_failed_commits,
                }),
                remove_dangling_deletes: o.remove_dangling_deletes,
            }
        } else {
            RewriteCadence {
                max_concurrent: 1,
                partial: None,
                remove_dangling_deletes: false,
            }
        };
        Self::with_cadence(level, target, isolation, cadence, Vec::new())
    }

    /// The batch of an automatic compaction: one group at a time, all in one commit, which says
    /// in its summary that no user asked for it.
    pub(super) fn automatic(
        level: IcebergRowLevel,
        target: Arc<WriteTarget>,
        isolation: Isolation,
        stopped: fn() -> Option<KrishivError>,
    ) -> Result<Self> {
        let cadence = RewriteCadence {
            max_concurrent: 1,
            partial: None,
            remove_dangling_deletes: false,
        };
        let marks = vec![(AUTO_COMPACT_PROP, "true".to_owned())];
        let mut batch = Self::with_cadence(level, target, isolation, cadence, marks)?;
        batch.stopped = stopped;
        Ok(batch)
    }

    fn with_cadence(
        level: IcebergRowLevel,
        target: Arc<WriteTarget>,
        isolation: Isolation,
        cadence: RewriteCadence,
        marks: Vec<(&'static str, String)>,
    ) -> Result<Self> {
        // The groups were planned on the branch the table was opened at, and the commits below
        // replace files of `main`.
        if target.branch != super::append::MAIN_BRANCH {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "rewriting data files of the Iceberg branch {}: only main is rewritten",
                    target.branch
                ),
            }
            .into());
        }
        let clock = io_clock(&target.registered)?;
        Ok(Self {
            level,
            target,
            isolation,
            cadence,
            clock,
            staged: Mutex::new(HashMap::new()),
            attempted: AtomicBool::new(false),
            committed: Mutex::new(None),
            marks,
            stopped: || None,
        })
    }

    fn take(&self, groups: &[usize]) -> Vec<(usize, Option<Staged>)> {
        let mut staged = lock(&self.staged);
        groups.iter().map(|g| (*g, staged.remove(g))).collect()
    }

    async fn commit_groups(&self, groups: &[usize]) -> Result<RewriteCommit> {
        // One owner for every staged file first, so that whatever fails below deletes them all.
        let mut written = Written::new(self.target.file_io.clone(), &self.target.registered);
        let mut entries = Vec::new();
        let mut touched = Vec::new();
        let mut filters = Vec::new();
        let mut compaction = None;
        let mut query_id = None;
        let mut missing = None;
        for (group, staged) in self.take(groups) {
            let Some(staged) = staged else {
                missing = Some(group);
                continue;
            };
            let files = lock(&staged.slot).take();
            let Some(mut files) = files else {
                missing = Some(group);
                continue;
            };
            written.data.append(&mut files.written.data);
            written.manifests.append(&mut files.written.manifests);
            files.written.armed = false;
            entries.append(&mut files.entries);
            query_id.get_or_insert(files.query_id);
            touched.extend(staged.touched);
            filters.push(staged.filter);
            compaction = Some(staged.compaction);
        }
        if let Some(group) = missing {
            written.delete().await;
            return Err(internal(format!(
                "group {group} of an Iceberg rewrite is committed without staged files"
            )));
        }
        // Different filters: check the whole table, which can only refuse more.
        let filter = match filters.split_first() {
            Some((first, rest)) if rest.iter().all(|f| f == first) => first.clone(),
            _ => None,
        };
        let mut overwrite = overwrite_of(
            &touched,
            &self.target,
            self.isolation,
            filter,
            compaction,
            self.level.lineage(),
        );
        overwrite.validation.stopped = self.stopped;
        // After the first attempt the table has moved (by this rewrite itself, usually): start from its current state
        // and check everything since the snapshot the groups were read at.
        let fresh = if self.attempted.swap(true, Ordering::AcqRel) {
            let now = self.target.committer.load(true).await;
            match now.and_then(|m| {
                same_table(
                    &self.target.base,
                    &self.target.committer.name(),
                    &m,
                    REMOVED,
                )
                .map(|()| m)
            }) {
                Ok(m) => Some(m),
                Err(e) => {
                    written.delete().await;
                    return Err(e);
                }
            }
        } else {
            None
        };
        if fresh.is_some() {
            overwrite.validation.start = Some(self.target.base.current_snapshot_id());
        }
        let base = fresh.as_ref().unwrap_or(&self.target.base);
        let added_files = entries.len();
        self.commit(base, entries, written, &overwrite, query_id.as_deref())
            .await?;
        Ok(RewriteCommit { added_files })
    }

    async fn commit(
        &self,
        base: &TableMetadata,
        entries: Vec<(i32, iceberg::spec::DataFile)>,
        written: Written,
        overwrite: &Overwrite,
        query_id: Option<&str>,
    ) -> Result<()> {
        let write_id = random_uuid();
        let ids = WriteIds {
            branch: "main",
            write_id: &write_id,
            query_id,
            idempotency_key: None,
            extra: &self.marks,
        };
        let outcome = commit_overwrite(
            &self.target,
            self.clock.as_ref(),
            base,
            entries,
            written,
            overwrite,
            ids,
        )
        .await?;
        if let Some(outcome) = outcome {
            *lock(&self.committed) = Some(outcome);
        }
        Ok(())
    }

    async fn abort_groups(&self, groups: &[usize]) {
        for (_, staged) in self.take(groups) {
            let Some(mut files) = staged.and_then(|s| lock(&s.slot).take()) else {
                continue;
            };
            files.written.delete().await;
        }
    }

    /// Removes the delete files of the current snapshot that apply to none of its data files.
    ///
    /// A delete that applies to nothing now may apply again after another writer's commit (a rollback, or files added
    /// with an older sequence number), so a table that moves meanwhile is planned again, never rebased on.
    async fn remove_dangling(&self) -> Result<usize> {
        let mut attempt = 1;
        loop {
            let metadata = self.target.committer.load(true).await?;
            same_table(
                &self.target.base,
                &self.target.committer.name(),
                &metadata,
                "no file was written",
            )?;
            match self.remove_dangling_from(&metadata).await {
                Err(e)
                    if attempt < REMOVAL_ATTEMPTS
                        && e.error_class() == ErrorClass::KrishivIcebergCommitConflict =>
                {
                    attempt += 1;
                }
                answer => return answer,
            }
        }
    }

    async fn remove_dangling_from(&self, metadata: &TableMetadata) -> Result<usize> {
        if metadata.current_snapshot().is_none() {
            return Ok(0);
        }
        let dangling = self.dangling(metadata).await?;
        // The commit also drops the deletes older than every live data file. They apply to nothing, so they are among
        // these: the head is pinned to the snapshot planned here.
        let removed = dangling.len();
        if removed == 0 {
            return Ok(0);
        }
        let overwrite = Overwrite {
            removals: Removals {
                delete_files: dangling,
                compaction: Some(Compaction {
                    data_sequence_number: None,
                }),
                ..Removals::default()
            },
            validation: Validation {
                pinned_head: true,
                ..Validation::none()
            },
            lineage: self.level.lineage(),
        };
        let written = Written::new(self.target.file_io.clone(), &self.target.registered);
        self.commit(metadata, Vec::new(), written, &overwrite, None)
            .await?;
        Ok(removed)
    }

    async fn dangling(&self, metadata: &TableMetadata) -> Result<BTreeSet<DeleteKey>> {
        let snapshot = table_snapshot(metadata, &VersionSpec::Current)?;
        let fields = schema_fields(metadata.current_schema());
        let metrics = WriterMetrics::from_properties(
            metadata
                .properties()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            &fields,
        );
        let env = PlanEnv {
            max_metadata_bytes: self.target.max_metadata_bytes,
            metrics: &metrics,
            cache: None,
        };
        // `plan`, not `plan_files`: that one leaves every task's deletes empty.
        let plan = plan(
            &self.target.file_io,
            &snapshot,
            None,
            ManifestFilter::All,
            PruneOptions::default(),
            env,
        )
        .await?;
        let used: BTreeSet<DeleteKey> = plan
            .tasks
            .iter()
            .flat_map(|t| {
                t.deletes
                    .deletion_vector
                    .iter()
                    .chain(&t.deletes.position_deletes)
                    .chain(&t.deletes.equality_deletes)
            })
            .map(|d| delete_key(&d.entry))
            .collect();
        Ok(plan
            .delete_files
            .iter()
            .map(|d| delete_key(&d.entry))
            .filter(|k| !used.contains(k))
            .collect())
    }
}

/// Refuses `now` when it is not the table `base` that the call planned: replaced, or upgraded meanwhile. `table` is its
/// name, and `files` says what became of the files of the refused commit.
pub(super) fn same_table(
    base: &TableMetadata,
    table: &str,
    now: &TableMetadata,
    files: &str,
) -> Result<()> {
    let (check, message) = if now.uuid() != base.uuid() {
        (
            "table UUID",
            format!(
                "the table was replaced: its UUID is {}, not {}.",
                now.uuid(),
                base.uuid()
            ),
        )
    } else if now.format_version() != base.format_version() {
        (
            "format version",
            format!(
                "the table's format version changed from {} to {} after the write started.",
                base.format_version() as u8,
                now.format_version() as u8
            ),
        )
    } else {
        return Ok(());
    };
    Err(KrishivIcebergCommitConflict {
        table: table.to_owned(),
        snapshot_id: "none".to_owned(),
        conflicting_snapshot_id: now
            .current_snapshot_id()
            .map_or_else(|| "none".to_owned(), |id| id.to_string()),
        check: check.to_owned(),
        message,
        files: files.to_owned(),
    }
    .into())
}

/// What names a live delete file: deletion vectors share a path.
pub(super) fn delete_key(entry: &DataFileEntry) -> DeleteKey {
    DeleteKey {
        path: entry.file.path.clone(),
        referenced_data_file: entry.file.referenced_data_file.clone(),
        content_offset: entry.file.content_offset,
        content_size: entry.file.content_size_in_bytes,
    }
}

impl RewriteBatch for IcebergRewriteBatch {
    fn cadence(&self) -> RewriteCadence {
        self.cadence
    }

    fn group_sink(&self, group: usize, request: &RowLevelWrite) -> Result<Arc<dyn Sink>> {
        let slot = StageSlot::default();
        let touched = self.level.touched(request)?;
        let sink = self
            .level
            .cow_sink(request, Arc::clone(&self.target), true)?
            .with_stage(Arc::clone(&slot));
        let staged = Staged {
            slot,
            touched,
            filter: request.conflict_filter_pushdown(),
            compaction: compaction_of(&self.target, &request.options),
        };
        if lock(&self.staged).insert(group, staged).is_some() {
            return Err(internal(format!(
                "group {group} of an Iceberg rewrite is written twice"
            )));
        }
        Ok(Arc::new(sink))
    }

    fn commit<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, Result<RewriteCommit>> {
        Box::pin(self.commit_groups(groups))
    }

    fn abort<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, ()> {
        Box::pin(self.abort_groups(groups))
    }

    fn committed_outcome(&self) -> Option<TableWriteOutcome> {
        lock(&self.committed).clone()
    }

    fn remove_dangling_deletes(&self) -> BoxFuture<'_, Result<usize>> {
        Box::pin(self.remove_dangling())
    }
}

impl Drop for IcebergRewriteBatch {
    fn drop(&mut self) {
        let files: usize = lock(&self.staged)
            .values()
            .filter_map(|s| lock(&s.slot).as_ref().map(|f| f.written.data.len()))
            .sum();
        if files > 0 {
            // Dropping the staged files deletes them on the I/O runtime.
            tracing::warn!(
                files,
                "an Iceberg rewrite was dropped with uncommitted files; deleting them in the background"
            );
        }
    }
}
