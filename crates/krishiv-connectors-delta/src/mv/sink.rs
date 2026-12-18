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
//! mark is a duplicate (`NoOp`). Not done yet: a head whose schema differs from Q's
//! (the revert, M3 commit 2f part 2b) is `INTERNAL_ERROR`, and §2.4's properties are not put
//! back.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use delta_kernel::{Snapshot, SnapshotRef};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    ConstraintChange, DELTA_MV_SOURCE_VERSIONS, MetadataChange, MvCommit, MvSink, SinkCommit,
    TableCheck, TableVersion,
};
use krishiv_memory::{ConsumerHandle, MemoryPool};
use serde_json::Value;

use super::{DeltaMvTable, LogState, delta, internal};
use crate::commit::{CommitOperation, ReadSet, RetryLimits, SinkTxn, StagedCommit, commit};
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
    pool: Arc<dyn MemoryPool>,
    retry: RetryLimits,
}

impl MvWriter {
    /// A writer reserving from `pool`, committing within `retry`.
    #[must_use]
    pub fn new(pool: Arc<dyn MemoryPool>, retry: RetryLimits) -> Self {
        Self { pool, retry }
    }
}

impl DeltaMvTable {
    /// This table with the writes of an MV sink.
    #[must_use]
    pub fn with_writer(mut self, writer: MvWriter) -> Self {
        self.writer = Some(writer);
        self
    }

    fn writer(&self) -> Result<&MvWriter, KrishivError> {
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
    async fn plan_on(&self, snapshot: &SnapshotRef) -> Result<Plan, KrishivError> {
        let (s, n) = (Arc::clone(snapshot), self.label());
        let partitions = snapshot
            .table_configuration()
            .metadata()
            .partition_columns()
            .to_vec();
        self.engine
            .delta_blocking(move |e| {
                snapshot_plan(e, &s, &n, partitions, FileLimits::default(), None)
            })
            .await?
    }

    /// `rows` written as data files under `plan`; a failure deletes what was written.
    async fn write_rows(
        &self,
        w: &MvWriter,
        plan: &Plan,
        rows: &[RecordBatch],
    ) -> Result<Written, KrishivError> {
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sink", None);
        let mut writer = DriverWriter::new(self.engine.clone(), consumer.reservation());
        for batch in rows.iter().filter(|b| b.num_rows() > 0) {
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

    async fn run_append(
        &self,
        commit_of: &MvCommit,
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
        let plan = self.plan_on(&snapshot).await?;
        let written = self.write_rows(w, &plan, &rows).await?;
        let staged = StagedCommit {
            table: self.label(),
            write_id: file_uuid(),
            idempotency_key: None,
            operation: CommitOperation::Write,
            operation_parameters: vec![
                ("mode".to_owned(), Some("Append".to_owned())),
                ("partitionBy".to_owned(), Some("[]".to_owned())),
            ],
            operation_metrics: output_metrics(&written),
            adds: written.adds,
            removes: Vec::new(),
            dv_updates: Vec::new(),
            dv_descriptors: std::collections::HashMap::new(),
            read_set: ReadSet::default(),
            user_metadata: None,
            sink: Some(txn),
        };
        let done = commit(&self.engine, snapshot, staged, w.retry).await?;
        if done.deduplicated {
            // The group landed in another attempt: these files are orphans.
            delete_files(&self.engine, &written.paths).await;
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
        let q_shape = {
            let kernel = to_kernel_schema(&q).map_err(|e| from_kernel(&e, &name))?;
            let value = serde_json::to_value(&kernel)
                .map_err(|e| internal(format!("Q's schema as Delta JSON: {e}")))?;
            shape(&value)
        };
        let started = Instant::now();
        // The files of the last attempt and the write context they were written under.
        let mut files: Option<(WriteKey, Written)> = None;
        let mut attempt = 0_u64;
        loop {
            attempt += 1;
            let snapshot = self.latest().await?;
            let state = LogState::of(&snapshot)?;
            let head = delta(snapshot.version());
            let refused = refused_head(&state, table_id);
            let allowed = check_write(&name, &WriteProtocol::of(&snapshot));
            let same = shape(&state.schema) == q_shape;
            if refused.is_some() || allowed.is_err() || !same {
                discard(&self.engine, files.take()).await;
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
            if !same {
                return Err(internal(format!(
                    "the MV full refresh of the Delta table {name} must replace its schema, \
                     which is not built yet (M3 commit 2f part 2b)"
                )));
            }
            let key = WriteKey::of(&snapshot);
            if files.as_ref().is_some_and(|(k, _)| *k != key) {
                discard(&self.engine, files.take()).await;
            }
            let written = match files.take() {
                Some((_, written)) => written,
                None => {
                    let plan = self.plan_on(&snapshot).await?;
                    self.write_rows(w, &plan, &rows).await?
                }
            };
            let removes = {
                let (s, n) = (Arc::clone(&snapshot), name.clone());
                let partitions = state.partition_columns.clone();
                self.engine
                    .delta_blocking(move |e| select_removes(e, &s, &n, &partitions, None, None))
                    .await
                    .and_then(|r| r)
            };
            let (removes, removed_files, removed_bytes) = match removes {
                Ok(r) => r,
                Err(e) => {
                    delete_files(&self.engine, &written.paths).await;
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
                    ("partitionBy".to_owned(), Some("[]".to_owned())),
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
                sink: Some(txn.clone()),
            };
            match commit(&self.engine, snapshot, staged, w.retry).await {
                Ok(done) if done.deduplicated => {
                    delete_files(&self.engine, &written.paths).await;
                    return Ok(SinkCommit::NoOp {
                        version: delta(done.version),
                    });
                }
                Ok(done) => {
                    return Ok(SinkCommit::Committed {
                        version: delta(done.version),
                    });
                }
                // A known lost race: this attempt did not land, so its files may serve the next.
                Err(e) if is_conflict(&e) => {
                    if attempt > w.retry.max_attempts || started.elapsed() >= w.retry.timeout {
                        delete_files(&self.engine, &written.paths).await;
                        return Err(e);
                    }
                    files = Some((key, written));
                }
                // The outcome may be a landed commit: the files stay.
                Err(e) => return Err(e),
            }
        }
    }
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
fn sink_txn(commit_of: &MvCommit) -> Result<SinkTxn, KrishivError> {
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

/// Whether `e` is the commit loop's answer to a lost race (Delta's concurrent-modification
/// classes): the attempt did not land.
fn is_conflict(e: &KrishivError) -> bool {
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
    if !state.id.trim().eq_ignore_ascii_case(table_id.trim()) {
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
fn shape(v: &Value) -> Value {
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
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, krishiv_exec::Result<TableVersion>> {
        self.run_append(commit, head, rows).boxed()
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
}
