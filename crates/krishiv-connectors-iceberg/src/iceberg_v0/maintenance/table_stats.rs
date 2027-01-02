// SPDX-License-Identifier: Apache-2.0
//! `compute_table_stats`: the distinct counts of one snapshot's columns, as Java's
//! `ComputeTableStatsSparkAction` (Iceberg 1.12.0) computes them.
//!
//! - The session scans the snapshot (its live rows, deletes applied) and hands every batch to
//!   [`IcebergTableStats::update`]; this file checks the arguments, feeds the Theta sketches, writes the Puffin
//!   file and commits it.
//! - **Arguments** are checked in Java's order and with Java's texts: the snapshot, an empty column list, then each
//!   column against the **snapshot's** schema (not the current one). Without a list every top-level primitive
//!   column is counted; a nested column can be named (`a.b`). A column inside a list or a map is refused: Java
//!   resolves its name but Spark cannot select it.
//! - **uuid** is sketched as its 36-character text, the value Spark reads for it.
//! - **Commit**: `set-statistics` only, no new snapshot; it replaces the snapshot's earlier statistics. A conflict is
//!   retried on the table's reloaded metadata under the `commit.retry.*` properties. The file is deleted only when no
//!   request can have been applied; after an unknown outcome it stays and the error says so.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::future::BoxFuture;
use iceberg::spec::{NestedFieldRef, Schema, StatisticsFile, TableMetadata, Type};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    InternalError, KrishivCatalogTableUnsupported, KrishivError, KrishivIcebergCommitFailed,
    KrishivIcebergCommitStateUnknown, KrishivIcebergProcedureArgument,
};
use krishiv_exec::planner::TableProvider;
use krishiv_memory::Reservation;

use crate::plan::types::IcebergType;

use super::super::append::metadata_dir;
use super::super::commit::{
    Budget, CommitClock, CommitOutcome, CommitTable, REMOVED, refused_error,
};
use super::super::provider::{IcebergTableProvider, SnapshotSource};
use super::super::scan::iceberg_type;
use super::super::sink::{WriteTarget, io_clock, random_uuid};
use super::super::statistics_file::{SketchColumn, TaskSketches, write_puffin};
use super::super::storage::delete_or_warn;
use super::sort_order::{field_text, type_text};

fn bad(message: String) -> KrishivError {
    KrishivIcebergProcedureArgument { message }.into()
}

fn unsupported(table: &str, feature: &str) -> KrishivError {
    let (catalog, relation) = table.split_once('.').unwrap_or(("", table));
    KrishivCatalogTableUnsupported {
        catalog: catalog.to_owned(),
        relation_name: relation.to_owned(),
        feature: feature.to_owned(),
    }
    .into()
}

/// A schema as Java's `Schema.toString` writes it.
fn schema_text(schema: &Schema) -> String {
    let ids: Vec<i32> = schema.identifier_field_ids().collect();
    let fields: Vec<String> = schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| {
            let id = if ids.contains(&f.id) { " (id)" } else { "" };
            format!("  {}{id}", field_text(f))
        })
        .collect();
    format!("table {{\n{}\n}}", fields.join("\n"))
}

/// The names from the top-level column down to field `id`, through structs only.
fn struct_path(fields: &[NestedFieldRef], id: i32) -> Option<Vec<String>> {
    fields.iter().find_map(|f| {
        if f.id == id {
            return Some(vec![f.name.clone()]);
        }
        let Type::Struct(s) = f.field_type.as_ref() else {
            return None;
        };
        let mut path = struct_path(s.fields(), id)?;
        path.insert(0, f.name.clone());
        Some(path)
    })
}

/// The columns to count: their paths and sketch columns, in select order.
type Columns = (Vec<Vec<String>>, Vec<SketchColumn>);

/// The columns of a call, checked as Java's `ComputeTableStatsSparkAction` does.
fn resolve(
    table: &str,
    schema: &Schema,
    columns: Option<&[String]>,
) -> Result<Columns, KrishivError> {
    let fields: Vec<NestedFieldRef> = match columns {
        None => schema
            .as_struct()
            .fields()
            .iter()
            .filter(|f| matches!(f.field_type.as_ref(), Type::Primitive(p) if iceberg_type(p).is_ordered()))
            .map(Arc::clone)
            .collect(),
        Some(names) => {
            let mut found: Vec<NestedFieldRef> = Vec::with_capacity(names.len());
            for (i, name) in names.iter().enumerate() {
                if names.iter().take(i).any(|earlier| earlier == name) {
                    continue;
                }
                let Some(field) = schema.field_by_name(name) else {
                    return Err(bad(format!(
                        "Can't find column {name} in {}",
                        schema_text(schema)
                    )));
                };
                if !field.field_type.is_primitive() {
                    return Err(bad(format!(
                        "Can't compute stats on non-primitive type column: {name} ({})",
                        type_text(&field.field_type)
                    )));
                }
                if matches!(field.field_type.as_ref(), Type::Primitive(p) if !iceberg_type(p).is_ordered())
                {
                    return Err(unsupported(
                        table,
                        "statistics of an unknown, geometry or geography column",
                    ));
                }
                found.push(Arc::clone(field));
            }
            found
        }
    };
    if fields.is_empty() {
        return Err(bad("No columns found to compute stats".to_owned()));
    }
    let mut paths = Vec::with_capacity(fields.len());
    let mut sketched = Vec::with_capacity(fields.len());
    for (index, field) in fields.iter().enumerate() {
        let Type::Primitive(p) = field.field_type.as_ref() else {
            continue;
        };
        let Some(path) = struct_path(schema.as_struct().fields(), field.id) else {
            return Err(unsupported(
                table,
                "statistics of a column inside a list or a map",
            ));
        };
        let ty = match iceberg_type(p) {
            IcebergType::Uuid => IcebergType::String,
            ty => ty,
        };
        paths.push(path);
        sketched.push(SketchColumn {
            index,
            field_id: field.id,
            ty,
        });
    }
    Ok((paths, sketched))
}

/// `batch` with its dictionary columns as their values: the sketches read plain arrays.
fn plain(batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
    let internal = |e: arrow_schema::ArrowError| {
        KrishivError::from(InternalError {
            message: format!("a statistics batch could not be decoded: {e}"),
        })
    };
    if !batch
        .columns()
        .iter()
        .any(|c| matches!(c.data_type(), DataType::Dictionary(..)))
    {
        return Ok(batch.clone());
    }
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut arrays = Vec::with_capacity(batch.num_columns());
    for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let array = match array.data_type() {
            DataType::Dictionary(_, value) => arrow_cast::cast(array, value).map_err(internal)?,
            _ => Arc::clone(array),
        };
        fields.push(Field::new(field.name(), array.data_type().clone(), true));
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).map_err(internal)
}

/// One `compute_table_stats` call between its argument checks and its commit.
pub(crate) struct IcebergTableStats {
    target: Arc<WriteTarget>,
    /// The metadata the snapshot was found in: the target's base, or one loaded with every snapshot.
    base: TableMetadata,
    snapshot_id: i64,
    paths: Vec<Vec<String>>,
    sketches: TaskSketches,
    budget: Budget,
    /// The snapshot's rows.
    rows: Arc<IcebergTableProvider>,
}

impl std::fmt::Debug for IcebergTableStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergTableStats")
            .field("snapshot_id", &self.snapshot_id)
            .field("columns", &self.paths)
            .finish_non_exhaustive()
    }
}

impl IcebergTableStats {
    /// Checks the arguments; `None` for a table without a snapshot (Java returns no row).
    ///
    /// # Errors
    /// Java's argument errors, and the memory error of a refused reservation.
    pub(in crate::iceberg_v0) async fn new(
        target: Arc<WriteTarget>,
        source: &SnapshotSource,
        snapshot_id: Option<i64>,
        columns: Option<&[String]>,
        memory: Reservation,
    ) -> Result<Option<Self>, KrishivError> {
        // A REST catalog may have answered with the snapshots of refs only: ask for all of them before
        // a snapshot is said to be missing.
        let base = match snapshot_id {
            Some(id) if target.base.snapshot_by_id(id).is_none() => {
                let all = target.committer.load(true).await?;
                // Another table of the same name now: the target's own answer stands.
                if all.uuid() == target.base.uuid() {
                    all
                } else {
                    target.base.clone()
                }
            }
            _ => target.base.clone(),
        };
        let meta = &base;
        let snapshot = match snapshot_id {
            Some(id) => Some(
                meta.snapshot_by_id(id)
                    .ok_or_else(|| bad(format!("Snapshot not found: {id}")))?,
            ),
            None => meta.current_snapshot(),
        };
        if columns.is_some_and(<[String]>::is_empty) {
            return Err(bad("Columns cannot be null/empty".to_owned()));
        }
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let table = target.committer.name();
        let schema = snapshot.schema(meta).map_err(|e| {
            KrishivError::from(InternalError {
                message: format!("the schema of snapshot {}: {e}", snapshot.snapshot_id()),
            })
        })?;
        let (paths, sketched) = resolve(&table, &schema, columns)?;
        let count = sketched.len();
        let sketches = TaskSketches::new(sketched.into(), memory).ok_or_else(|| {
            unsupported(
                &table,
                &format!("statistics of {count} columns in the memory the query may use"),
            )
        })?;
        let snapshot_id = snapshot.snapshot_id();
        let budget = Budget::from_properties(meta.properties())?;
        let rows = Arc::new(source.open(base.clone(), snapshot_id).await?);
        Ok(Some(Self {
            target,
            base,
            snapshot_id,
            paths,
            sketches,
            budget,
            rows,
        }))
    }

    async fn run(self) -> Result<String, KrishivError> {
        let meta = &self.base;
        let sequence_number = meta
            .snapshot_by_id(self.snapshot_id)
            .ok_or_else(|| bad(format!("Snapshot not found: {}", self.snapshot_id)))?
            .sequence_number();
        let clock = io_clock(&self.target.registered)?;
        let write_id = random_uuid();
        let path = format!(
            "{}/{}-{write_id}.stats",
            metadata_dir(meta),
            self.snapshot_id
        );
        let io = &self.target.file_io;
        let blobs = self.sketches.compact()?;
        let file = match write_puffin(io, self.snapshot_id, sequence_number, blobs, &path).await {
            Ok(file) => file,
            Err(e) => {
                delete_or_warn(io, &path).await;
                return Err(e);
            }
        };
        let commit = StatisticsCommit {
            table: self.target.committer.as_ref(),
            clock: clock.as_ref(),
            budget: &self.budget,
            write_id: &write_id,
        };
        match commit.run(meta, file).await {
            Ok(()) => Ok(path),
            Err(Failure::NotApplied(e)) => {
                delete_or_warn(io, &path).await;
                Err(e)
            }
            Err(Failure::Unknown(e)) => Err(e),
        }
    }
}

impl krishiv_exec::planner::TableStats for IcebergTableStats {
    fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    fn rows(&self) -> Arc<dyn TableProvider> {
        Arc::clone(&self.rows) as Arc<dyn TableProvider>
    }

    fn columns(&self) -> &[Vec<String>] {
        &self.paths
    }

    fn update(&mut self, batch: &RecordBatch) -> krishiv_exec::Result<()> {
        let batch = plain(batch)?;
        if self.sketches.update(&batch) {
            return Ok(());
        }
        let columns: Vec<String> = self
            .paths
            .iter()
            .zip(batch.columns())
            .map(|(p, c)| format!("{} {}", p.join("."), c.data_type()))
            .collect();
        Err(unsupported(
            &self.target.committer.name(),
            &format!("statistics of the columns ({})", columns.join(", ")),
        ))
    }

    fn finish(self: Box<Self>) -> BoxFuture<'static, krishiv_exec::Result<String>> {
        Box::pin(self.run())
    }
}

/// Why a statistics commit failed, and with it whether its file may be deleted.
#[derive(Debug)]
pub(super) enum Failure {
    /// No request was applied.
    NotApplied(KrishivError),
    /// A request may have been applied.
    Unknown(KrishivError),
}

/// The commit loop of one statistics file.
pub(super) struct StatisticsCommit<'a> {
    pub(super) table: &'a dyn CommitTable,
    pub(super) clock: &'a dyn CommitClock,
    pub(super) budget: &'a Budget,
    pub(super) write_id: &'a str,
}

impl StatisticsCommit<'_> {
    pub(super) async fn run(
        &self,
        base: &TableMetadata,
        file: StatisticsFile,
    ) -> Result<(), Failure> {
        let started = self.clock.now_ms();
        let name = self.table.name();
        let snapshot_id = file.snapshot_id;
        let unknown = |reason: String| {
            Failure::Unknown(
                KrishivIcebergCommitStateUnknown {
                    table: name.clone(),
                    snapshot_id: snapshot_id.to_string(),
                    write_id: self.write_id.to_owned(),
                    reason,
                }
                .into(),
            )
        };
        let mut attempts = 0_u32;
        loop {
            attempts = attempts.saturating_add(1);
            let requirements = vec![TableRequirement::UuidMatch { uuid: base.uuid() }];
            let updates = vec![TableUpdate::SetStatistics {
                statistics: file.clone(),
            }];
            let conflict = match self.table.commit(requirements, updates).await {
                CommitOutcome::Committed(_) => return Ok(()),
                CommitOutcome::Conflict { stale, class } => {
                    let answer = if stale {
                        "a stale request (the table moved on another branch)"
                    } else {
                        "a conflict (the table changed)"
                    };
                    class.map_or_else(|| answer.to_owned(), |c| format!("{answer}, class {c}"))
                }
                CommitOutcome::Unknown(reason) => return Err(unknown(reason)),
                CommitOutcome::Failed(e) => return Err(Failure::NotApplied(e)),
                CommitOutcome::Refused { class, status } => {
                    // Final. A copy of the request may have landed first, and
                    // then the file must stay: only the table tells.
                    let refused = refused_error(name.clone(), class, status);
                    let now = match self.table.load(true).await {
                        Ok(now) if now.uuid() == base.uuid() => now,
                        Ok(_) => return Err(unknown(format!("{refused}; the table was replaced"))),
                        Err(e) => return Err(unknown(format!("{refused}; then the table: {e}"))),
                    };
                    let landed = now
                        .statistics_for_snapshot(snapshot_id)
                        .is_some_and(|s| s.statistics_path == file.statistics_path);
                    return if landed {
                        Ok(())
                    } else {
                        Err(Failure::NotApplied(refused))
                    };
                }
            };
            let elapsed = u64::try_from(self.clock.now_ms().saturating_sub(started)).unwrap_or(0);
            let exhausted = attempts > self.budget.num_retries || elapsed > self.budget.total_ms;
            if !exhausted {
                self.clock
                    .sleep(self.budget.retry.wait(attempts, self.clock))
                    .await;
            }
            // A conflict may answer a duplicate of a request that applied: only the table tells.
            let now = match self.table.load(true).await {
                Ok(now) => now,
                Err(e) => return Err(unknown(format!("{conflict}; then the table: {e}"))),
            };
            if now.uuid() != base.uuid() {
                return Err(Failure::NotApplied(unsupported(
                    &name,
                    "a table replaced by another while its statistics were computed",
                )));
            }
            if now
                .statistics_for_snapshot(snapshot_id)
                .is_some_and(|s| s.statistics_path == file.statistics_path)
            {
                return Ok(());
            }
            if now.snapshot_by_id(snapshot_id).is_none() {
                return Err(Failure::NotApplied(bad(format!(
                    "Snapshot not found: {snapshot_id}"
                ))));
            }
            if exhausted {
                return Err(Failure::NotApplied(
                    KrishivIcebergCommitFailed {
                        table: name.clone(),
                        snapshot_id: snapshot_id.to_string(),
                        write_id: self.write_id.to_owned(),
                        attempts: attempts.to_string(),
                        reason: conflict,
                        files: REMOVED.to_owned(),
                    }
                    .into(),
                ));
            }
        }
    }
}

#[cfg(test)]
#[path = "table_stats_tests.rs"]
mod tests;
