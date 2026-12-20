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
//! when the writer carries the catalog's retention, [`MvWriter::with_retention`]) is put back
//! in the overwrite's own commit (§2.5, §3.1): `mv/revert.rs` builds the new `metaData` (Q's
//! schema nullable everywhere, the head's comments and column-mapping ids by path), a
//! `protocol` is added only when the head's lacks `deletionVectors` (or `timestampNtz` for
//! such a column), and `commit/revert.rs` writes it at `head + 1` through the kernel's
//! transaction on a virtual head carrying the new metadata, so the files are written under
//! the new schema and column mapping. A file already at `head + 1` is a lost race (the next
//! attempt); a store failure is followed by a look for this write id at `head + 1`.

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
use krishiv_memory::{ConsumerHandle, MemoryPool};
use serde_json::Value;

use super::delta_apply::FileGuard;
use super::revert::{MV_PROPERTIES, RETENTION, revert_metadata};
use super::{DeltaMvTable, LogState, delta, internal};
use crate::commit::metadata::landed;
use crate::commit::replace::ProtocolSummary;
use crate::commit::revert::{RevertActions, RevertCommitter, RevertState, pending_head};
use crate::commit::{
    CommitOperation, ReadSet, RetryLimits, SinkTxn, StagedCommit, commit, commit_once,
};
use crate::engine::DeltaEngine;
use crate::engine::schema::to_kernel_schema;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write, snapshot_error};
use crate::write::files::{DriverWriter, FileLimits, Plan, Written, delete_files, file_uuid};
use crate::write::sink::{select_removes, snapshot_plan};

/// What an MV sink writes with: the memory pool its writer reserves from and the commit
/// loop's bounds.
#[derive(Clone)]
#[expect(missing_debug_implementations, reason = "MemoryPool is not Debug")]
pub struct MvWriter {
    pub(super) pool: Arc<dyn MemoryPool>,
    pub(super) retry: RetryLimits,
    retention: Option<String>,
}

impl MvWriter {
    /// A writer reserving from `pool`, committing within `retry`.
    #[must_use]
    pub fn new(pool: Arc<dyn MemoryPool>, retry: RetryLimits) -> Self {
        Self {
            pool,
            retry,
            retention: None,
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
                snapshot_plan(e, &s, &n, partitions, FileLimits::default(), None)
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
            if let Err(e) = Self::reserve_batch(&mut writer, batch).await {
                writer.abort().await;
                return Err(e);
            }
            if let Err(e) = writer.write(plan, batch).await {
                writer.abort().await;
                return Err(e);
            }
        }
        match writer.finish(plan).await {
            Ok(written) => Ok(written),
            Err(e) => {
                writer.abort().await;
                Err(e)
            }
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
            // §2.5: Q's schema and §2.4's properties go back in the same commit when the head
            // lost either; otherwise the files are written under the head's own metadata.
            let revert = if shape(&state.schema) == q_shape
                && properties_hold(&state.configuration, w.retention.as_deref())
            {
                None
            } else {
                Some(or_discard!(
                    self.revert_state(&snapshot, &q_json, w.retention.as_deref())
                        .await
                ))
            };
            let (engine, target) = match &revert {
                None => (self.engine.clone(), Arc::clone(&snapshot)),
                Some(r) => {
                    let e = or_discard!(
                        pending_head(&self.engine, r).map_err(|e| from_kernel(&e, &name))
                    );
                    let at = snapshot.version() + 1;
                    let v = or_discard!(virtual_snapshot(&e, &name, at).await);
                    if let Err(err) = check_write(&name, &WriteProtocol::of(&v)) {
                        discard(&self.engine, files.take()).await;
                        guard.armed = false;
                        return Err(err);
                    }
                    (e, v)
                }
            };
            let key = WriteKey::of(&target);
            if files.as_ref().is_some_and(|(k, _)| *k != key) {
                discard(&self.engine, files.take()).await;
                guard.armed = false;
            }
            let written = match files.take() {
                Some((_, written)) => written,
                None => {
                    let plan = self.plan_on(&engine, &target).await?;
                    let written = Self::write_rows(&engine, w, &plan, &rows).await?;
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
            if revert.is_none() {
                crate::commit::revert::test_hooks::before_commit(self.engine.table_root());
            }
            // A retry starts a submission only inside the budget: nothing has been submitted yet,
            // so the staged files are unreferenced and go.
            if attempt > 1 && started.elapsed() >= w.retry.timeout {
                delete_files(&self.engine, &written.paths).await;
                guard.armed = false;
                return Err(lost_race(snapshot.version() + 1));
            }
            // From here the commit may land: no cleanup on drop.
            guard.armed = false;
            let lost = match revert {
                None => match commit(&self.engine, snapshot, staged, w.retry).await {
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
                },
                Some(r) => {
                    let version = snapshot.version() + 1;
                    let write_id = staged.write_id.clone();
                    let (s, rs) = (Arc::clone(&target), Arc::clone(&r));
                    let outcome = engine
                        .delta_blocking(move |e| {
                            commit_once(e, s, staged, version - 1, Box::new(RevertCommitter(rs)))
                        })
                        .await
                        .and_then(|r| r);
                    if r.landed() {
                        return Ok(SinkCommit::Committed {
                            version: delta(version),
                        });
                    }
                    match outcome {
                        _ if r.lost() => lost_race(version),
                        // Nothing was put: the attempt failed before its commit file.
                        Ok(()) => {
                            return Err(internal(format!(
                                "the MV full refresh of {name} ended without writing its commit"
                            )));
                        }
                        Err(e) => {
                            // A store failure while putting: the file may be there.
                            let n = name.clone();
                            let found = self
                                .engine
                                .delta_blocking(move |e| landed(e, version, &n, &write_id))
                                .await
                                .and_then(|r| r)?;
                            return match found {
                                Some(v) => Ok(SinkCommit::Committed { version: delta(v) }),
                                None => Err(e),
                            };
                        }
                    }
                }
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
    async fn holds_mark(
        &self,
        snapshot: &SnapshotRef,
        txn: &SinkTxn,
    ) -> Result<bool, KrishivError> {
        let (s, app, name) = (Arc::clone(snapshot), txn.app_id.clone(), self.label());
        let epoch = txn.version;
        self.engine
            .delta_blocking(move |e| {
                s.get_app_id_version(&app, e)
                    .map(|v| v.is_some_and(|v| v >= epoch))
                    .map_err(|err| from_kernel(&err, &name))
            })
            .await?
    }

    /// The revert of the head `snapshot` to Q's schema `q` and §2.4's properties.
    async fn revert_state(
        &self,
        snapshot: &SnapshotRef,
        q: &Value,
        retention: Option<&str>,
    ) -> Result<Arc<RevertState>, KrishivError> {
        // Delta's in-commit timestamps strictly increase: the virtual head's must pass the head's.
        let head_ict = if snapshot.table_properties().enable_in_commit_timestamps == Some(true) {
            let (s, name) = (Arc::clone(snapshot), self.label());
            let ts = self
                .engine
                .delta_blocking(move |e| s.get_timestamp(e).map_err(|err| from_kernel(&err, &name)))
                .await
                .and_then(|r| r)?;
            Some(ts)
        } else {
            None
        };
        let head = serde_json::to_value(snapshot.table_configuration().metadata())
            .map_err(|e| internal(format!("the head's metaData as JSON: {e}")))?;
        let metadata = revert_metadata(&head, q, retention, &mut || format!("col-{}", file_uuid()))
            .map_err(|e| internal(format!("the MV's revert metadata: {e}")))?;
        // §2.4's deletion vectors, and `timestamp_ntz` columns, need their table features.
        let mut needed = vec!["deletionVectors".to_owned()];
        if uses_timestamp_ntz(q) {
            needed.push("timestampNtz".to_owned());
        }
        let new = ProtocolSummary::new(3, 7, Some(needed.clone()), Some(needed));
        let protocol = ProtocolSummary::of_snapshot(snapshot)
            .union(&new)
            .map(|p| p.to_json());
        Ok(RevertState::new(
            self.engine.table_root().clone(),
            snapshot.version(),
            head_ict,
            RevertActions { protocol, metadata },
            *self.engine.limits(),
        ))
    }
}

/// Whether a type node of the schema `ty` (a struct, array element, map key or value, at any
/// depth) is `timestamp_ntz`; a field *named* `timestamp_ntz` does not count.
fn uses_timestamp_ntz(ty: &Value) -> bool {
    match ty {
        Value::String(name) => name == "timestamp_ntz",
        Value::Object(node) => {
            node.get("fields")
                .and_then(Value::as_array)
                .is_some_and(|fields| {
                    fields
                        .iter()
                        .any(|f| f.get("type").is_some_and(uses_timestamp_ntz))
                })
                || ["elementType", "keyType", "valueType"]
                    .iter()
                    .any(|k| node.get(*k).is_some_and(uses_timestamp_ntz))
        }
        _ => false,
    }
}

/// The snapshot at `version` of the virtual-head engine `e`.
async fn virtual_snapshot(
    e: &DeltaEngine,
    name: &str,
    version: u64,
) -> Result<SnapshotRef, KrishivError> {
    let root = name.to_owned();
    e.delta_blocking(move |e| -> Result<SnapshotRef, KrishivError> {
        Snapshot::builder_for(&root)
            .with_cancellation_token(e.kernel_cancellation())
            .at_version(version)
            .build(e)
            .map_err(|err| snapshot_error(&err, &root))
    })
    .await?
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
    Ok(SinkTxn {
        app_id: commit_of.mark().delta_app_id(),
        version,
        tags: vec![(
            DELTA_MV_SOURCE_VERSIONS.to_owned(),
            commit_of.source_versions_json(),
        )],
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

#[cfg(test)]
mod ntz_tests {
    use serde_json::json;

    use super::uses_timestamp_ntz;

    #[test]
    fn only_a_type_node_makes_timestamp_ntz() {
        let named = json!({"type":"struct","fields":[{"name":"timestamp_ntz","type":"long"}]});
        assert!(!uses_timestamp_ntz(&named));
        let top = json!({"type":"struct","fields":[{"name":"t","type":"timestamp_ntz"}]});
        assert!(uses_timestamp_ntz(&top));
        let nested = json!({"type":"struct","fields":[{"name":"a","type":
            {"type":"array","elementType":{"type":"map","keyType":"string","valueType":
                {"type":"struct","fields":[{"name":"x","type":"timestamp_ntz"}]}}}}]});
        assert!(uses_timestamp_ntz(&nested));
    }
}
