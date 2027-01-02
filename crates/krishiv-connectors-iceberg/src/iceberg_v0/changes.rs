// SPDX-License-Identifier: Apache-2.0
//! [`IcebergChanges`]: what an Iceberg table changed between two snapshots, for the refresh of a view over
//! it (krishiv-exec's [`ChangeSource`]).
//!
//! # Units
//! With no first snapshot the units are the live data files of the last one, each read with its deletes
//! applied: the history before it is not needed. Otherwise the snapshots after the first, up to the last,
//! are diffed against their parents ([`super::changelog`]) and each one's changed files are cut, in path
//! order, into slices of [`SLICE_FILES`]. A `replace` snapshot changes no rows and gives no unit.
//!
//! A unit names a snapshot and a slice, not the files: a snapshot never changes, so the reader finds the same
//! files again.
//!
//! Snapshot ids are in no order, so whether one follows another is a walk through the parents
//! ([`ChangeSource::reaches`]).
//!
//! All rows are read under the table's current schema. An Iceberg column is its field id, so one that was
//! dropped and added again is another column under the old name; [`ChangeSource::same_columns`] tells.
//! Whether a range can be applied at all (another table, a changed schema, an expired snapshot) is the
//! refresh's to decide before it reads; here a range whose snapshots are not all there, or whose first is no
//! ancestor of its last, is an error.
//!
//! A changed snapshot's files are read with all their columns and projected after; only the live files of a
//! first read decode the projected columns alone.

use std::fmt;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::future::{self, BoxFuture};
use iceberg::spec::{NestedField, Schema, TableMetadata};
use krishiv_common::config::Config;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::change_source::{ChangeReader, ChangeSource, ChangeUnit};
use krishiv_exec::{
    ExecConfig, Executor, GlobalState, LocalState, OperatorId, QueryContext, QueryId,
    ScanPushdowns, Source, TaskContext, TaskHandle, WorkloadClass,
};
use krishiv_io::{ColumnPath, project_batch};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_plan::TableVersion;
use krishiv_types::batch::Batch;
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use super::changelog::rows::{open_under, snapshot_source};
use super::changelog::{SnapshotChanges, file_changes};
use super::provider::IcebergTableProvider;
use super::table::IcebergTable;
use crate::plan::VersionSpec;

#[cfg(test)]
#[cfg(unix)]
mod tests;

/// The version of [`Unit`]'s form.
const UNIT_VERSION: u16 = 1;

/// The most changed files of one unit.
const SLICE_FILES: usize = 64;

/// The snapshots whose files are kept: each holds its file listing.
const KEPT_SNAPSHOTS: usize = 4;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The changes of one Iceberg table, some of its columns (see the module docs).
pub(crate) struct IcebergChanges {
    table: IcebergTable,
    config: Config,
    projection: Vec<ColumnPath>,
    schema: SchemaRef,
    /// The snapshots last opened for their live files.
    opened: Recent<IcebergTableProvider>,
    /// The snapshots last diffed against their parents.
    diffed: Recent<SnapshotChanges>,
}

impl fmt::Debug for IcebergChanges {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergChanges")
            .field("projection", &self.projection)
            .finish_non_exhaustive()
    }
}

/// What one [`ChangeUnit`] reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Unit {
    /// The live rows of the data file `path` in `snapshot`, each an insertion.
    Live { snapshot: i64, path: String },
    /// What `snapshot` did to `count` of the files it changed, from the `first` in path order.
    Changes {
        snapshot: i64,
        first: usize,
        count: usize,
    },
}

/// The values last made for a snapshot, the newest last. The lock is held while one is made, so readers of
/// one snapshot make it once.
struct Recent<T>(Mutex<Vec<(i64, Arc<T>)>>);

impl<T> Recent<T> {
    fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    async fn get(
        &self,
        id: i64,
        make: impl Future<Output = Result<T, KrishivError>>,
    ) -> Result<Arc<T>, KrishivError> {
        let mut kept = self.0.lock().await;
        if let Some(i) = kept.iter().position(|(at, _)| *at == id) {
            let entry = kept.remove(i);
            let value = Arc::clone(&entry.1);
            kept.push(entry);
            return Ok(value);
        }
        let value = Arc::new(make.await?);
        if kept.len() == KEPT_SNAPSHOTS {
            kept.remove(0);
        }
        kept.push((id, Arc::clone(&value)));
        Ok(value)
    }
}

impl IcebergChanges {
    /// The changes of `projection`'s columns of `table`; `schema` is what its scan gives for them.
    pub(super) fn new(
        table: IcebergTable,
        config: Config,
        projection: Vec<ColumnPath>,
        schema: SchemaRef,
    ) -> Self {
        Self {
            table,
            config,
            projection,
            schema,
            opened: Recent::new(),
            diffed: Recent::new(),
        }
    }

    /// Snapshot `id` under the current schema.
    async fn at(&self, id: i64) -> Result<Arc<IcebergTableProvider>, KrishivError> {
        let open = async {
            let read = self.table.snapshot(&VersionSpec::Current)?;
            open_under(&self.table, id, &read, &self.config).await
        };
        self.opened.get(id, open).await
    }

    /// What snapshot `id` changed.
    async fn made_by(&self, id: i64) -> Result<Arc<SnapshotChanges>, KrishivError> {
        let diff = async {
            let metadata = self.table.table.metadata();
            let parent = metadata
                .snapshot_by_id(id)
                .and_then(|s| s.parent_snapshot_id());
            let mut changes = file_changes(&self.table, parent, id).await?;
            changes
                .pop()
                .ok_or_else(|| internal(format!("the snapshot {id} changed no rows")))
        };
        self.diffed.get(id, diff).await
    }

    async fn plan(&self, from: Option<i64>, to: i64) -> Result<Vec<Unit>, KrishivError> {
        if from.is_none() {
            let provider = self.at(to).await?;
            let mut paths: Vec<_> = provider.pinned_files().map(|f| f.path.clone()).collect();
            paths.sort_unstable();
            return Ok(paths
                .into_iter()
                .map(|path| Unit::Live { snapshot: to, path })
                .collect());
        }
        let snapshots = file_changes(&self.table, from, to).await?;
        Ok(snapshots
            .iter()
            .flat_map(|s| slices(s.snapshot_id, s.changes.len(), SLICE_FILES))
            .collect())
    }

    async fn source(&self, unit: Unit) -> Result<Arc<dyn Source>, KrishivError> {
        match unit {
            Unit::Live { snapshot, path } => {
                let provider = self.at(snapshot).await?;
                provider.file_scan_of(&path)?.build(ScanPushdowns {
                    projection: Some(self.projection.clone()),
                    ..ScanPushdowns::default()
                })
            }
            Unit::Changes {
                snapshot,
                first,
                count,
            } => {
                let all = self.made_by(snapshot).await?;
                let changes = first
                    .checked_add(count)
                    .and_then(|end| all.changes.get(first..end))
                    .ok_or_else(|| {
                        internal(format!(
                            "the snapshot {snapshot} changed {} files, not {count} from {first}",
                            all.changes.len()
                        ))
                    })?;
                let slice = SnapshotChanges {
                    snapshot_id: snapshot,
                    ordinal: all.ordinal,
                    changes: changes.to_vec(),
                };
                snapshot_source(&self.table, &slice, &self.config).await
            }
        }
    }

    async fn open(&self, unit: Unit) -> Result<Reading, KrishivError> {
        // Only a changed snapshot's source gives every column.
        let projection = match unit {
            Unit::Live { .. } => None,
            Unit::Changes { .. } => Some(self.projection.clone()),
        };
        let source = self.source(unit).await?;
        let io = &self.table.registered.io;
        // The query's pool, else the process's, else one of the read's own.
        let pool: Arc<dyn MemoryPool> = io
            .memory_pool()
            .or_else(|| io.runtime_memory().cloned())
            .unwrap_or_else(|| TreePool::new(&MemoryConfig::default()));
        let query = QueryContext::new(
            QueryId(0),
            WorkloadClass::Background,
            ExecConfig::from_config(&self.config),
            pool,
        );
        let compute = Handle::try_current()
            .map_err(|e| internal(format!("changes are read outside a runtime: {e}")))?;
        let executor = Arc::new(OneReader {
            io: io
                .scheduler()
                .runtime()
                .cloned()
                .unwrap_or_else(|| compute.clone()),
            compute,
        });
        let ctx = TaskContext::for_stream(query, executor, OperatorId(0), "IcebergChanges");
        let global = source.global_state(&ctx)?;
        let local = source.local_state(&ctx, &global)?;
        Ok(Reading {
            local,
            global,
            source,
            projection,
            schema: Arc::clone(&self.schema),
            _ctx: ctx,
        })
    }
}

/// Whether `from` is `to` or one of its ancestors; `parent` gives a snapshot's parent, `None` for a snapshot
/// that is not there. An expired snapshot ends the walk, `from` itself too, since its files are needed. At
/// most `snapshots` steps, so a cycle of parents ends.
fn descends(
    from: i64,
    to: i64,
    snapshots: usize,
    parent: impl Fn(i64) -> Option<Option<i64>>,
) -> bool {
    from == to
        || parent(from).is_some()
            && std::iter::successors(Some(to), |id| parent(*id).flatten())
                .take(snapshots)
                .any(|id| id == from)
}

/// Whether the `columns` that `metadata`'s current schema gives are, by field id and type, those of the schema
/// that snapshot `from` was written under. A snapshot that names no schema (format version 1) is of the
/// current one only when the table never had another.
///
/// A schema that was current between the two, with `from` still the newest snapshot, leaves no trace in the
/// snapshots and is not seen.
fn same_columns(metadata: &TableMetadata, from: i64, columns: &[ColumnPath]) -> bool {
    let Some(snapshot) = metadata.snapshot_by_id(from) else {
        return false;
    };
    let Some(then) = snapshot.schema_id() else {
        return metadata.schemas_iter().len() == 1;
    };
    metadata
        .schema_by_id(then)
        .is_some_and(|then| same_fields(then, metadata.current_schema(), columns))
}

fn same_fields(then: &Schema, now: &Schema, columns: &[ColumnPath]) -> bool {
    fn field<'a>(schema: &'a Schema, name: &str) -> Option<&'a NestedField> {
        let mut fields = schema.as_struct().fields().iter();
        fields.find(|f| f.name == name).map(AsRef::as_ref)
    }
    columns.iter().all(|column| {
        // The whole column, also when a part of it is read: its type holds the ids of its parts.
        match (field(then, column.root()), field(now, column.root())) {
            (Some(then), Some(now)) => then.id == now.id && then.field_type == now.field_type,
            // A column the table gives beside its schema.
            (None, None) => true,
            _ => false,
        }
    })
}

/// The units of the `files` files that `snapshot` changed, at most `most` in each.
fn slices(snapshot: i64, files: usize, most: usize) -> impl Iterator<Item = Unit> {
    (0..files).step_by(most).map(move |first| Unit::Changes {
        snapshot,
        first,
        count: most.min(files - first),
    })
}

impl ChangeSource for IcebergChanges {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filters_exactly(&self) -> bool {
        false
    }

    fn reaches(
        &self,
        from: TableVersion,
        to: TableVersion,
    ) -> BoxFuture<'_, krishiv_exec::Result<bool>> {
        let metadata = self.table.table.metadata();
        let parent = |id| metadata.snapshot_by_id(id).map(|s| s.parent_snapshot_id());
        let reached = descends(from.0, to.0, metadata.snapshots().len(), parent);
        Box::pin(future::ready(Ok(reached)))
    }

    fn same_columns(&self, from: TableVersion) -> BoxFuture<'_, krishiv_exec::Result<bool>> {
        let same = same_columns(self.table.table.metadata(), from.0, &self.projection);
        Box::pin(future::ready(Ok(same)))
    }

    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, krishiv_exec::Result<Vec<ChangeUnit>>> {
        Box::pin(async move {
            let units = self.plan(from.map(|v| v.0), to.0).await?;
            units.iter().map(encode).collect()
        })
    }

    fn reader(
        &self,
        unit: ChangeUnit,
    ) -> BoxFuture<'_, krishiv_exec::Result<Box<dyn ChangeReader>>> {
        Box::pin(async move {
            let reading = self.open(decode(&unit)?).await?;
            let reader: Box<dyn ChangeReader> = Box::new(Reader {
                state: State::Idle(Box::new(reading)),
            });
            Ok(reader)
        })
    }
}

/// Reads one unit. A read is a future that owns what it reads from, kept here until it ends, so a caller
/// that drops its own loses no rows.
struct Reader {
    state: State,
}

enum State {
    Idle(Box<Reading>),
    Busy(BoxFuture<'static, (Box<Reading>, krishiv_exec::Result<Option<Batch>>)>),
    /// The unit ended or failed.
    Done,
}

impl ChangeReader for Reader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            self.state = match std::mem::replace(&mut self.state, State::Done) {
                State::Idle(mut reading) => State::Busy(Box::pin(async move {
                    let read = reading.next().await;
                    (reading, read)
                })),
                other => other,
            };
            let State::Busy(read) = &mut self.state else {
                return Ok(None);
            };
            let (reading, read) = read.await;
            self.state = match read {
                Ok(Some(_)) => State::Idle(reading),
                _ => State::Done,
            };
            read
        })
    }
}

/// An open unit: its source, driven by this reader alone.
struct Reading {
    // The states go before what they were made from.
    local: LocalState,
    global: GlobalState,
    source: Arc<dyn Source>,
    /// What to keep of the source's columns; all of them when `None`.
    projection: Option<Vec<ColumnPath>>,
    schema: SchemaRef,
    _ctx: TaskContext,
}

impl Reading {
    async fn next(&mut self) -> Result<Option<Batch>, KrishivError> {
        let Some(batch) = self.source.get_data(&mut self.local, &self.global).await? else {
            return Ok(None);
        };
        let (data, weights) = batch.into_parts();
        let data = match &self.projection {
            Some(projection) => project_batch(&data, projection)?,
            None => data,
        };
        Ok(Some(Batch::with_weights(
            conform(&self.schema, data)?,
            weights,
        )?))
    }
}

/// `batch` under `schema`, whose columns it must have.
fn conform(schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch, KrishivError> {
    let from = batch.schema();
    if from == *schema {
        return Ok(batch);
    }
    if !from
        .fields()
        .iter()
        .map(|f| f.name())
        .eq(schema.fields().iter().map(|f| f.name()))
    {
        return Err(internal(format!(
            "the change has the columns {from}, the scan {schema}"
        )));
    }
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), batch.columns().to_vec(), &rows)
        .map_err(|e| internal(format!("a batch of changes: {e}")))
}

fn encode(unit: &Unit) -> Result<ChangeUnit, KrishivError> {
    let bytes = serde_json::to_vec(unit)
        .map_err(|e| internal(format!("a unit of changes cannot be written: {e}")))?;
    Ok(ChangeUnit {
        version: UNIT_VERSION,
        descriptor: bytes.into(),
    })
}

fn decode(unit: &ChangeUnit) -> Result<Unit, KrishivError> {
    if unit.version != UNIT_VERSION {
        return Err(internal(format!(
            "a unit of Iceberg changes of version {}; this build reads {UNIT_VERSION}",
            unit.version
        )));
    }
    serde_json::from_slice(&unit.descriptor)
        .map_err(|e| internal(format!("a unit of Iceberg changes cannot be read: {e}")))
}

/// What a source run outside a query's drivers works on: the runtime of the task that reads it.
#[derive(Debug)]
struct OneReader {
    io: Handle,
    compute: Handle,
}

impl Executor for OneReader {
    fn spawn(&self, _: WorkloadClass, fut: BoxFuture<'static, ()>) -> TaskHandle {
        TaskHandle::new(self.compute.spawn(fut))
    }

    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> BoxFuture<'static, krishiv_exec::Result<()>> {
        Box::pin(TaskHandle::new(self.compute.spawn_blocking(f)))
    }

    fn io_handle(&self) -> &Handle {
        &self.io
    }

    fn compute_handle(&self) -> &Handle {
        &self.compute
    }

    fn parallelism(&self) -> usize {
        1
    }
}
