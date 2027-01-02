// SPDX-License-Identifier: Apache-2.0
//! The write half of the MV table on Delta (design `0.4-M3-lake-mvs.md` §3.1, §3.2):
//! [`DeltaMvTable`] implements krishiv-exec's [`MvSink`] when it carries an [`MvWriter`]
//! ([`DeltaMvTable::with_writer`]).
//!
//! `append(commit, head, rows)` writes `rows` as data files under the snapshot at `head` (the
//! version `check` read) through the write path's `DriverWriter`, then commits them with the
//! shared commit loop on that snapshot as a [`SinkTxn`]: a `txn` action `(appId = "<query
//! id>/<sink id>", version = epoch)` and the `commitInfo.tags` `krishiv.writeId` and
//! `krishiv.mv.sourceVersions`. The sink's conflict rule (`commit::conflict`) is §3.2 step 5
//! on Delta: a winner after `head` that changes data and is not the MV's own conflicts (the
//! kernel's check alone would let a foreign blind append through), a compaction is rebased
//! over, and a winner holding this mark at the epoch or above means the group already landed
//! (the files written are then deleted and its version returned). A failure while writing
//! deletes the files; after the commit started they stay (the outcome may be a landed commit).
//!
//! Until commit 3 pins delta-spark's `MERGE` metrics from a Spark run, the commit is a
//! `WRITE` in `Append` mode with the write path's metrics.
//!
//! `overwrite(commit, table_id, q, rows)` is a full refresh (§2.5). Each attempt reads the
//! latest snapshot and classifies its state first (r7 F1, in this order): a `metaData.id`
//! other than `table_id` is `TableReplaced`, a `delta.constraints.*` property a `CHECK`
//! constraint, a field `nullable = false` at any depth a `NOT NULL` constraint; all three are
//! `NotClean(MetadataChanged)` and write nothing. Then the writer allow-list. A head whose
//! schema is §2.5-equal to Q's ([`shape`]: names, order and types at every level;
//! nullability, comments and column-mapping metadata not compared) takes a `WRITE` in
//! `Overwrite` mode on that snapshot: every live file removed, Q's rows added under the head's
//! metadata (partitioning and column mapping absorbed), the `SinkTxn`, no data condition. A
//! lost race (a foreign append, a compaction, any conflict the commit loop raises) starts the
//! next attempt on the new head, within the commit loop's bounds; the files are written again
//! only when the head's schema, partitioning or column mapping changed. A winner holding this
//! mark is a duplicate (`NoOp`; each attempt first looks for the mark in the head's `txn`
//! state).
//!
//! A head that lost Q's schema or §2.4's properties (`delta.enableDeletionVectors`,
//! `delta.enableChangeDataFeed`, `delta.appendOnly`, and `delta.setTransactionRetentionDuration`
//! when the writer carries the catalog's retention, [`MvWriter::with_retention`]) is **not**
//! rewritten (owner decision c22c2c391): putting them back would need a metadata commit that
//! checks the table's identity atomically with its publish, which a path-only table cannot do
//! (the log's only atomic primitive is "this file name is absent"), and coordinated commits and
//! catalog-managed tables are refused by `features.rs`. The refresh fails with
//! `KRISHIV_MV_DELTA_TABLE_NEEDS_REPAIR` naming the table root, id and version before any file
//! is committed, and the table is repaired by hand (`docs/guides/delta-dml.md`). A redesign that
//! needs no undo commit is 0.5 work (row MV-OVERWRITE-NO-UNDO-0.5).

use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use delta_kernel::{Snapshot, SnapshotRef};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{DeltaMetadataChanged, ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    ConstraintChange, DELTA_MV_SOURCE_VERSIONS, DeltaAttempt, MetadataChange, MvCommit, MvDelta,
    MvSink, SinkCommit, TableCheck, TableVersion,
};
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};
use serde_json::Value;

use super::delta_apply::FileGuard;
use super::locate::{self, Ordered, SortKeys};
use super::{DeltaMvTable, LogState, delta, internal};
use crate::commit::writer::WriterTxn;
use crate::commit::{CommitOperation, ReadSet, RetryLimits, SinkTxn, StagedCommit, commit};
use crate::engine::DeltaEngine;
use crate::engine::schema::to_kernel_schema;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write, snapshot_error};
use crate::write::files::{DriverWriter, FileLimits, Plan, Written, delete_files, file_uuid};
use crate::write::sink::{select_removes, snapshot_plan};

/// `f` on the log pool, holding `held` until it is done: a query cancelled meanwhile drops the
/// future, and `f` runs on with the memory it was given.
pub(super) async fn held_blocking<T, F>(
    engine: &DeltaEngine,
    held: Reservation,
    f: F,
) -> Result<(T, Reservation), KrishivError>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    // The result comes first: it is dropped before the reservation when nobody takes it.
    engine.delta_blocking(move |_| (f(), held)).await
}

/// What an MV sink writes with: the memory pool its writer reserves from and the commit
/// loop's bounds.
#[derive(Clone)]
#[expect(missing_debug_implementations, reason = "MemoryPool is not Debug")]
pub struct MvWriter {
    pub(super) pool: Arc<dyn MemoryPool>,
    pub(super) retry: RetryLimits,
    retention: Option<String>,
    order: Vec<usize>,
}

impl MvWriter {
    /// A writer reserving from `pool`, committing within `retry`.
    #[must_use]
    pub fn new(pool: Arc<dyn MemoryPool>, retry: RetryLimits) -> Self {
        Self {
            pool,
            retry,
            retention: None,
            order: Vec::new(),
        }
    }

    /// This writer putting `retention` (Delta's interval text, `interval 14 days`: the
    /// catalog's computed retention, §2.4) in `delta.setTransactionRetentionDuration` on a
    /// full refresh. Without it a full refresh leaves the property as the head has it.
    #[must_use]
    pub fn with_retention(mut self, retention: impl Into<String>) -> Self {
        self.retention = Some(retention.into());
        self
    }

    /// This writer putting the rows of a full refresh in the order of `columns` (positions in the
    /// view's schema), as a merge does with the rows it adds. Give it the columns a merge will look
    /// for rows by, the output key or every column without one: it then skips the files and pages
    /// whose bounds leave its rows out. Columns whose bounds say nothing are left out of the order.
    /// For speed only: without the memory to sort, the rows are written as they come.
    #[must_use]
    pub fn with_order(mut self, columns: Vec<usize>) -> Self {
        self.order = columns;
        self
    }
}

impl DeltaMvTable {
    /// This table with the writes of an MV sink.
    #[must_use]
    pub fn with_writer(mut self, writer: MvWriter) -> Self {
        self.writer = Some(writer);
        self
    }

    pub(super) fn writer(&self) -> Result<&MvWriter, KrishivError> {
        self.writer.as_ref().ok_or_else(|| {
            internal(format!(
                "the MV table {} was opened for checks only",
                self.label()
            ))
        })
    }

    async fn snapshot(&self, version: u64) -> Result<SnapshotRef, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<SnapshotRef, KrishivError> {
                Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .at_version(version)
                    .build(e)
                    .map_err(|err| snapshot_error(&err, &root))
            })
            .await?
    }

    /// The table's id (`metaData.id`), as a sink commit names it.
    ///
    /// # Errors
    /// The table's read errors.
    pub async fn table_id(&self) -> Result<String, KrishivError> {
        let snapshot = self.latest().await?;
        Ok(snapshot.table_configuration().metadata().id().to_owned())
    }

    /// The head snapshot, as a new read of the log.
    async fn latest(&self) -> Result<SnapshotRef, KrishivError> {
        let root = self.label();
        self.engine
            .delta_blocking(move |e| -> Result<SnapshotRef, KrishivError> {
                Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .build(e)
                    .map_err(|err| snapshot_error(&err, &root))
            })
            .await?
    }

    /// The write plan of `snapshot`: its schema, partition columns and column mapping.
    pub(super) async fn plan_on(
        &self,
        engine: &DeltaEngine,
        snapshot: &SnapshotRef,
    ) -> Result<Plan, KrishivError> {
        let (s, n) = (Arc::clone(snapshot), self.label());
        let partitions = snapshot
            .table_configuration()
            .metadata()
            .partition_columns()
            .to_vec();
        engine
            .delta_blocking(move |e| {
                snapshot_plan(e, &s, &n, partitions, FileLimits::default(), None, None)
            })
            .await?
    }

    /// `rows` written as data files under `plan`; a failure deletes what was written.
    pub(super) async fn write_rows(
        engine: &DeltaEngine,
        w: &MvWriter,
        plan: &Plan,
        rows: &[RecordBatch],
    ) -> Result<Written, KrishivError> {
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sink", None);
        let mut writer = DriverWriter::new(engine.clone(), consumer.reservation());
        for batch in rows.iter().filter(|b| b.num_rows() > 0) {
            if let Err(e) = Self::write_batch(&mut writer, plan, batch).await {
                writer.abort().await;
                return Err(e);
            }
        }
        Self::finish_rows(writer, plan).await
    }

    async fn write_batch(
        writer: &mut DriverWriter,
        plan: &Plan,
        batch: &RecordBatch,
    ) -> Result<(), KrishivError> {
        Self::reserve_batch(writer, batch).await?;
        writer.write(plan, batch).await
    }

    async fn finish_rows(mut writer: DriverWriter, plan: &Plan) -> Result<Written, KrishivError> {
        match writer.finish(plan).await {
            Ok(written) => Ok(written),
            Err(e) => {
                writer.abort().await;
                Err(e)
            }
        }
    }

    /// A full refresh's `rows` as data files, in the order of `columns` ([`Ordered`]) when there is
    /// memory for it, else as they are.
    async fn write_view(
        engine: &DeltaEngine,
        w: &MvWriter,
        plan: &Plan,
        columns: Vec<usize>,
        rows: &[RecordBatch],
    ) -> Result<Written, KrishivError> {
        if let Some(room) = SortKeys::room(rows, &columns) {
            // A consumer of its own, as in `write_inserts`: it goes with the reservation, and the
            // whole grant goes back.
            let mut held =
                ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sort", None).reservation();
            // The room first: many small batches have many references to their columns.
            if held.try_grow(room).is_ok()
                && let Some(keys) = SortKeys::of(rows, &columns)
            {
                let (order, mut held) = held_blocking(engine, held, move || keys.order()).await?;
                if let Some(ordered) = order.and_then(|order| Ordered::of(rows, order))
                    && let Some(written) =
                        Self::write_ordered(engine, w, plan, &ordered, &mut held).await?
                {
                    return Ok(written);
                }
            }
        }
        Self::write_rows(engine, w, plan, rows).await
    }

    /// The rows of `ordered` as data files. `None` when the memory for it ran out or a chunk could
    /// not be made: what was written is deleted.
    async fn write_ordered(
        engine: &DeltaEngine,
        w: &MvWriter,
        plan: &Plan,
        ordered: &Ordered<'_>,
        held: &mut Reservation,
    ) -> Result<Option<Written>, KrishivError> {
        let refused = |e: &KrishivError| e.error_class() == ErrorClass::UnableToAcquireMemory;
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sink", None);
        let mut writer = DriverWriter::new(engine.clone(), consumer.reservation());
        let mut start = 0;
        while start < ordered.len() {
            // The writer reserves for its own copies; the chunk is one more, and has its room
            // before it is made.
            held.shrink(held.size().saturating_sub(ordered.held()));
            let chunk = ordered
                .pick(start)
                .filter(|pick| held.try_grow(pick.room()).is_ok())
                .and_then(|pick| Some((pick.len(), pick.batch()?)));
            let Some((rows, chunk)) = chunk else {
                writer.abort().await;
                return Ok(None);
            };
            let kept = ordered.held().saturating_add(chunk.get_array_memory_size());
            held.shrink(held.size().saturating_sub(kept));
            if let Err(e) = Self::write_batch(&mut writer, plan, &chunk).await {
                writer.abort().await;
                return if refused(&e) { Ok(None) } else { Err(e) };
            }
            start += rows;
        }
        match Self::finish_rows(writer, plan).await {
            Err(e) if refused(&e) => Ok(None),
            done => done.map(Some),
        }
    }

    /// Reserves what `batch` needs (twice its size, plus the last batch's unreserved bytes)
    /// before it is written, as the ordinary sink does. A refusal first ships the open files'
    /// buffered row groups; a second refusal is the pool's error. `write` then fits the
    /// reservation to what the open files hold.
    async fn reserve_batch(
        writer: &mut DriverWriter,
        batch: &RecordBatch,
    ) -> Result<(), KrishivError> {
        let need = |deficit: usize| {
            batch
                .get_array_memory_size()
                .saturating_mul(2)
                .saturating_add(deficit)
        };
        let first = need(writer.deficit);
        if writer.reservation().try_grow(first).is_err() {
            writer.flush().await?;
            // Sized from the state after the flush, which may have settled the deficit.
            let bytes = need(writer.deficit);
            writer
                .reservation()
                .try_grow(bytes)
                .map_err(KrishivError::from)?;
        }
        writer.deficit = 0;
        Ok(())
    }

    async fn run_append(
        &self,
        commit_of: &MvCommit,
        table_id: &str,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> Result<TableVersion, KrishivError> {
        let w = self.writer()?;
        let TableVersion::Delta { version } = head else {
            return Err(internal(format!(
                "the MV append to the Delta table {} was given {head:?}",
                self.label()
            )));
        };
        let txn = sink_txn(commit_of)?;
        let snapshot = self.snapshot(version).await?;
        // The root may hold another table than the one checked: refuse before planning.
        refuse_other_table(&snapshot, table_id)?;
        let plan = self.plan_on(&self.engine, &snapshot).await?;
        // The table's partition columns, as the overwrite writes them (review of 0a3a8ada6 nit 1).
        let partition_by = serde_json::to_string(
            snapshot
                .table_configuration()
                .metadata()
                .partition_columns(),
        )
        .map_err(|e| internal(format!("partitionBy as JSON: {e}")))?;
        let written = Self::write_rows(&self.engine, w, &plan, &rows).await?;
        let staged = StagedCommit {
            table: self.label(),
            write_id: file_uuid(),
            idempotency_key: None,
            ingest_marks: krishiv_exec::planner::IngestMarks::default(),
            operation: CommitOperation::Write,
            operation_parameters: vec![
                ("mode".to_owned(), Some("Append".to_owned())),
                ("partitionBy".to_owned(), Some(partition_by)),
            ],
            operation_metrics: output_metrics(&written),
            adds: written.adds,
            removes: Vec::new(),
            dv_updates: Vec::new(),
            dv_descriptors: std::collections::HashMap::new(),
            read_set: ReadSet::default(),
            user_metadata: None,
            actions: crate::commit::actions::TableActions::default(),
            sink: Some(txn.clone()),
        };
        let done = match commit(&self.engine, snapshot, staged, w.retry).await {
            Ok(done) => done,
            Err(e) => {
                // A known conflict landed nothing: the files are orphans. Any other
                // error may hide a landed commit, so the files stay.
                if is_conflict(&e) {
                    delete_files(&self.engine, &written.paths).await;
                }
                return Err(e);
            }
        };
        if done.deduplicated {
            // The group landed in another attempt: these files are orphans.
            delete_files(&self.engine, &written.paths).await;
            let marked = self
                .marked_version(&txn.app_id, txn.version, done.version)
                .await;
            return Ok(delta(marked));
        }
        Ok(delta(done.version))
    }

    async fn run_overwrite(
        &self,
        commit_of: &MvCommit,
        table_id: &str,
        q: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> Result<SinkCommit, KrishivError> {
        let w = self.writer()?;
        let txn = sink_txn(commit_of)?;
        let name = self.label();
        let q_json = {
            let kernel = to_kernel_schema(&q).map_err(|e| from_kernel(&e, &name))?;
            serde_json::to_value(&kernel)
                .map_err(|e| internal(format!("Q's schema as Delta JSON: {e}")))?
        };
        let q_shape = shape(&q_json);
        let started = Instant::now();
        // The files of the last attempt and the write context they were written under.
        let mut files: Option<(WriteKey, Written)> = None;
        // Deletes the files in `files` when this future is dropped before a commit starts
        // (a cancelled query); disarmed at each commit attempt, armed again after a known
        // lost race.
        let mut guard = FileGuard {
            engine: self.engine.clone(),
            paths: Vec::new(),
            dv_files: Arc::new(std::sync::Mutex::new(Vec::new())),
            armed: false,
        };
        let mut attempt = 0_u64;
        // A failure deletes the files an earlier attempt kept for this one.
        macro_rules! or_discard {
            ($e:expr) => {
                match $e {
                    Ok(v) => v,
                    Err(err) => {
                        discard(&self.engine, files.take()).await;
                        guard.armed = false;
                        return Err(err);
                    }
                }
            };
        }
        loop {
            attempt += 1;
            let snapshot = or_discard!(self.latest().await);
            let state = or_discard!(LogState::of(&snapshot));
            let partition_by = or_discard!(
                serde_json::to_string(&state.partition_columns)
                    .map_err(|e| internal(format!("partitionBy as JSON: {e}")))
            );
            let head = delta(snapshot.version());
            // Another table's mark is not this table's replay: the id is checked first, the
            // constraint refusals stay after the replay shortcut.
            if state.id == table_id && or_discard!(self.holds_mark(&snapshot, &txn).await) {
                discard(&self.engine, files.take()).await;
                guard.armed = false;
                let marked = self
                    .marked_version(&txn.app_id, txn.version, snapshot.version())
                    .await;
                return Ok(SinkCommit::NoOp {
                    version: delta(marked),
                });
            }
            let refused = refused_head(&state, table_id);
            let allowed = check_write(&name, &WriteProtocol::of(&snapshot));
            if refused.is_some() || allowed.is_err() {
                discard(&self.engine, files.take()).await;
                guard.armed = false;
            }
            if let Some(change) = refused {
                return Ok(SinkCommit::NotClean(TableCheck::MetadataChanged {
                    version: head.clone(),
                    head,
                    change,
                    writer: None,
                }));
            }
            allowed?;
            // §2.5: a head that lost Q's schema or §2.4's properties is not rewritten: the new
            // metadata would need a commit that checks the table's identity atomically with its
            // publish, which a path-only table (the only kind Krishiv writes; coordinated commits
            // and catalog-managed tables are refused, `features.rs`) cannot do. The refresh fails
            // and the table is repaired by hand.
            if shape(&state.schema) != q_shape
                || !properties_hold(&state.configuration, w.retention.as_deref())
            {
                discard(&self.engine, files.take()).await;
                guard.armed = false;
                return Err(needs_repair(&name, &snapshot, &state, &q_shape));
            }
            let (engine, target) = (self.engine.clone(), Arc::clone(&snapshot));
            let key = WriteKey::of(&target);
            if files.as_ref().is_some_and(|(k, _)| *k != key) {
                discard(&self.engine, files.take()).await;
                guard.armed = false;
            }
            let written = match files.take() {
                Some((_, written)) => written,
                None => {
                    let plan = self.plan_on(&engine, &target).await?;
                    // The head has Q's types (`shape`), so its bounds are those of Q's columns.
                    let columns = locate::bounded(&target, &state.partition_columns, &q, &w.order)
                        .into_iter()
                        .map(|(i, ..)| i)
                        .collect();
                    let written = Self::write_view(&engine, w, &plan, columns, &rows).await?;
                    guard.paths.clone_from(&written.paths);
                    guard.armed = true;
                    written
                }
            };
            let removes = {
                let (s, n) = (Arc::clone(&target), name.clone());
                let partitions = state.partition_columns.clone();
                engine
                    .delta_blocking(move |e| select_removes(e, &s, &n, &partitions, None, None))
                    .await
                    .and_then(|r| r)
            };
            let (removes, removed_files, removed_bytes) = match removes {
                Ok(r) => r,
                Err(e) => {
                    delete_files(&self.engine, &written.paths).await;
                    guard.armed = false;
                    return Err(e);
                }
            };
            let mut metrics = output_metrics(&written);
            metrics.push((
                "numRemovedFiles".to_owned(),
                Some(removed_files.to_string()),
            ));
            metrics.push((
                "numRemovedBytes".to_owned(),
                Some(removed_bytes.to_string()),
            ));
            let staged = StagedCommit {
                table: name.clone(),
                write_id: file_uuid(),
                idempotency_key: None,
                ingest_marks: krishiv_exec::planner::IngestMarks::default(),
                operation: CommitOperation::Write,
                operation_parameters: vec![
                    ("mode".to_owned(), Some("Overwrite".to_owned())),
                    // The table's partition columns, which the overwrite keeps.
                    ("partitionBy".to_owned(), Some(partition_by)),
                ],
                operation_metrics: metrics,
                adds: written.adds.clone(),
                removes,
                dv_updates: Vec::new(),
                dv_descriptors: std::collections::HashMap::new(),
                read_set: ReadSet {
                    whole_table: true,
                    ..ReadSet::default()
                },
                user_metadata: None,
                actions: crate::commit::actions::TableActions::default(),
                sink: Some(txn.clone()),
            };
            #[cfg(test)]
            super::test_hooks::before_commit(self.engine.table_root());
            // A retry starts a submission only inside the budget: nothing has been submitted yet,
            // so the staged files are unreferenced and go.
            if attempt > 1 && started.elapsed() >= w.retry.timeout {
                delete_files(&self.engine, &written.paths).await;
                guard.armed = false;
                return Err(lost_race(snapshot.version() + 1));
            }
            // From here the commit may land: no cleanup on drop.
            guard.armed = false;
            let lost = match commit(&self.engine, snapshot, staged, w.retry).await {
                Ok(done) if done.deduplicated => {
                    delete_files(&self.engine, &written.paths).await;
                    guard.armed = false;
                    let marked = self
                        .marked_version(&txn.app_id, txn.version, done.version)
                        .await;
                    return Ok(SinkCommit::NoOp {
                        version: delta(marked),
                    });
                }
                Ok(done) => {
                    return Ok(SinkCommit::Committed {
                        version: delta(done.version),
                    });
                }
                // A known lost race: this attempt did not land, so its files may serve the
                // next.
                Err(e) if is_conflict(&e) => e,
                // The outcome may be a landed commit: the files stay.
                Err(e) => return Err(e),
            };
            if attempt > w.retry.max_attempts || started.elapsed() >= w.retry.timeout {
                delete_files(&self.engine, &written.paths).await;
                guard.armed = false;
                return Err(lost);
            }
            guard.paths.clone_from(&written.paths);
            guard.armed = true;
            files = Some((key, written));
        }
    }

    /// Whether `snapshot` already holds this sink's mark at its epoch or above (a duplicate).
    /// Another run's newest commit is refused first.
    async fn holds_mark(
        &self,
        snapshot: &SnapshotRef,
        txn: &SinkTxn,
    ) -> Result<bool, KrishivError> {
        let (s, app, name) = (Arc::clone(snapshot), txn.app_id.clone(), self.label());
        let (epoch, writer) = (txn.version, txn.writer.clone());
        self.engine
            .delta_blocking(move |e| {
                if let Some(writer) = &writer {
                    writer.check_snapshot(e, &s, &name)?;
                }
                s.get_app_id_version(&app, e)
                    .map(|v| v.is_some_and(|v| v >= epoch))
                    .map_err(|err| from_kernel(&err, &name))
            })
            .await?
    }
}

/// Whether `config` holds §2.4's properties (and `retention`, when given).
fn properties_hold(
    config: &std::collections::HashMap<String, String>,
    retention: Option<&str>,
) -> bool {
    MV_PROPERTIES
        .iter()
        .all(|(k, v)| config.get(*k).is_some_and(|x| x.eq_ignore_ascii_case(v)))
        && retention.is_none_or(|r| config.get(RETENTION).map(String::as_str) == Some(r))
}

/// A revert that found a commit at `version` already: Delta's concurrent-modification error
/// for the next attempt (or for the caller, past the bounds).
fn lost_race(version: u64) -> KrishivError {
    krishiv_common::error::DeltaConcurrentTransaction {
        conflicting_commit: format!("{{\"version\":{version}}}"),
        doc_link: crate::commit::conflict::DOC_LINK.to_owned(),
    }
    .into()
}

/// The write context files are written under: a head that keeps it keeps them valid.
#[derive(Debug, PartialEq, Eq)]
struct WriteKey {
    schema: String,
    partitions: Vec<String>,
    column_mapping: Option<String>,
}

impl WriteKey {
    fn of(snapshot: &Snapshot) -> Self {
        let metadata = snapshot.table_configuration().metadata();
        Self {
            schema: metadata.schema_string().to_owned(),
            partitions: metadata.partition_columns().to_vec(),
            column_mapping: metadata
                .configuration()
                .get("delta.columnMapping.mode")
                .cloned(),
        }
    }
}

async fn discard(engine: &crate::engine::DeltaEngine, files: Option<(WriteKey, Written)>) {
    if let Some((_, written)) = files {
        delete_files(engine, &written.paths).await;
    }
}

/// The sink's `txn` and tags for `commit_of`.
pub(super) fn sink_txn(commit_of: &MvCommit) -> Result<SinkTxn, KrishivError> {
    let version = i64::try_from(commit_of.epoch()).map_err(|_| {
        internal(format!(
            "the MV epoch {} does not fit a Delta txn version",
            commit_of.epoch()
        ))
    })?;
    let writer = WriterTxn::of(commit_of);
    let mut tags = vec![(
        DELTA_MV_SOURCE_VERSIONS.to_owned(),
        commit_of.source_versions_json(),
    )];
    tags.extend(writer.as_ref().map(WriterTxn::tag));
    Ok(SinkTxn {
        app_id: commit_of.mark().delta_app_id(),
        version,
        tags,
        writer,
    })
}

fn output_metrics(written: &Written) -> Vec<(String, Option<String>)> {
    vec![
        ("numFiles".to_owned(), Some(written.files.to_string())),
        ("numOutputRows".to_owned(), Some(written.rows.to_string())),
        ("numOutputBytes".to_owned(), Some(written.bytes.to_string())),
    ]
}

/// Refuses a reopened `snapshot` that is not the catalog entry's table: the root was replaced
/// between the check and the reopen. `DeltaMetadataChanged`, a lost race (`is_conflict`).
pub(super) fn refuse_other_table(snapshot: &Snapshot, table_id: &str) -> Result<(), KrishivError> {
    let found = snapshot.table_configuration().metadata().id();
    if found == table_id {
        return Ok(());
    }
    Err(DeltaMetadataChanged {
        table_name: snapshot.table_root().to_string(),
        conflicting_commit: format!("the table at this path now has id {found}, not {table_id}"),
        doc_link: crate::commit::conflict::DOC_LINK.to_owned(),
    }
    .into())
}

/// Whether `e` is the commit loop's answer to a lost race (Delta's concurrent-modification
/// classes): the attempt did not land.
pub(super) fn is_conflict(e: &KrishivError) -> bool {
    matches!(
        e.error_class(),
        ErrorClass::DeltaConcurrentAppendWithoutHint
            | ErrorClass::DeltaConcurrentAppendWithPartitionHint
            | ErrorClass::DeltaConcurrentDeleteDeleteWithoutHint
            | ErrorClass::DeltaConcurrentDeleteDeleteWithPartitionHint
            | ErrorClass::DeltaConcurrentDeleteReadWithoutHint
            | ErrorClass::DeltaConcurrentDeleteReadWithPartitionHint
            | ErrorClass::DeltaConcurrentTransaction
            | ErrorClass::DeltaMetadataChanged
            | ErrorClass::DeltaProtocolChanged
    )
}

/// §2.5's refused heads, in its order: another table, a `CHECK` constraint, a non-nullable
/// field at any depth. `None`: the overwrite may go ahead.
fn refused_head(state: &LogState, table_id: &str) -> Option<MetadataChange> {
    if state.id != table_id {
        return Some(MetadataChange::TableReplaced);
    }
    let mut checks: Vec<&String> = state
        .configuration
        .keys()
        .filter(|k| k.starts_with("delta.constraints."))
        .collect();
    checks.sort();
    if let Some(key) = checks.first() {
        let name = key.trim_start_matches("delta.constraints.").to_owned();
        return Some(MetadataChange::Constraint(ConstraintChange::Check { name }));
    }
    first_required(&state.schema, "")
        .map(|column| MetadataChange::Constraint(ConstraintChange::NotNull { column }))
}

/// The first field (dotted path; `element` and `value` inside arrays and maps) that is not
/// nullable in a Delta schema JSON value.
fn first_required(v: &Value, path: &str) -> Option<String> {
    let not_null = |v: &Value, key: &str| v.get(key).and_then(Value::as_bool) == Some(false);
    match v.get("type").and_then(Value::as_str) {
        Some("struct") => v.get("fields")?.as_array()?.iter().find_map(|f| {
            let at = super::join(path, f.get("name").and_then(Value::as_str)?);
            if not_null(f, "nullable") {
                return Some(at);
            }
            first_required(f.get("type")?, &at)
        }),
        Some("array") => {
            let at = super::join(path, "element");
            if not_null(v, "containsNull") {
                return Some(at);
            }
            first_required(v.get("elementType")?, &at)
        }
        Some("map") => {
            let at = super::join(path, "value");
            if not_null(v, "valueContainsNull") {
                return Some(at);
            }
            first_required(v.get("keyType")?, &super::join(path, "key"))
                .or_else(|| first_required(v.get("valueType")?, &at))
        }
        _ => None,
    }
}

/// A Delta schema JSON value with what §2.5's equality does not compare removed: nullability
/// and field metadata (comments, column-mapping ids and physical names) at every level.
pub(super) fn shape(v: &Value) -> Value {
    match v {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| {
                    !matches!(
                        k.as_str(),
                        "nullable" | "containsNull" | "valueContainsNull" | "metadata"
                    )
                })
                .map(|(k, v)| (k.clone(), shape(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(shape).collect()),
        other => other.clone(),
    }
}

impl MvSink for DeltaMvTable {
    fn append<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, krishiv_exec::Result<TableVersion>> {
        self.run_append(commit, table_id, head, rows).boxed()
    }

    fn overwrite<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, krishiv_exec::Result<SinkCommit>> {
        self.run_overwrite(commit, table_id, schema, rows).boxed()
    }

    fn apply_delta<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        head: TableVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, krishiv_exec::Result<DeltaAttempt>> {
        self.apply_boxed(commit, table_id, head, delta)
    }
}

/// The properties §2.4 puts on every MV table, with their values.
pub(crate) const MV_PROPERTIES: [(&str, &str); 3] = [
    ("delta.enableDeletionVectors", "true"),
    ("delta.enableChangeDataFeed", "false"),
    ("delta.appendOnly", "false"),
];

/// `delta.setTransactionRetentionDuration`, which carries Krishiv's computed retention.
pub(crate) const RETENTION: &str = "delta.setTransactionRetentionDuration";

/// The refusal of a refresh whose table lost Q's schema or §2.4's properties: it names the table
/// root, its id and its version, so the table is repaired by hand.
fn needs_repair(
    name: &str,
    snapshot: &Snapshot,
    state: &LogState,
    q_shape: &Value,
) -> KrishivError {
    let reason = if shape(&state.schema) == *q_shape {
        "a property the view puts on its table (deletion vectors on, change data feed off, \
         append-only off, the view's retention) was changed"
    } else {
        "its schema is not the view's query schema"
    };
    krishiv_common::error::KrishivMvDeltaTableNeedsRepair {
        mv_name: name.to_owned(),
        table_root: snapshot.table_root().to_string(),
        table_id: state.id.clone(),
        version: snapshot.version().to_string(),
        reason: reason.to_owned(),
    }
    .into()
}
