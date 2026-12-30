// SPDX-License-Identifier: Apache-2.0
//! The restore commit of a rewind (design 0.4-M4 §3): one Delta commit on top of the planned
//! head that removes the files the target version does not have and adds back the ones the head
//! does not have, each with the deletion vector it had. The commit's `txn` carries the rewind's
//! mark, so a replay finds it. History is never rewritten.
//!
//! The files are compared by path and deletion vector, and only the differences are kept in
//! memory with the head's file keys. A re-added file, and its deletion vector's file, must still
//! be in storage; one a `VACUUM` took is refused before anything is written.
//!
//! The commit writes no `metaData` and no `protocol`: owner decision c22c2c391 (`sink.rs`) leaves
//! the repair of an MV table's metadata to a person. A target whose schema, column mapping,
//! or partitioning is not the head's, and a head that lost an MV property, is refused with
//! `KRISHIV_MV_DELTA_TABLE_NEEDS_REPAIR`. So `delta.columnMapping.maxColumnId` never goes back,
//! and a protocol feature enabled after the target stays on: it must be one Krishiv may write.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr as _;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array as _, MapArray, RecordBatch, StringArray, StructArray};
use delta_kernel::StorageHandler as _;
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::{Snapshot, SnapshotRef};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    MetadataChange, RestoreOutcome, RestoreRequest, TableCheck, TableVersion,
};
use serde_json::Value;
use url::Url;

use super::sink::{MV_PROPERTIES, is_conflict, refused_head, shape};
use super::{DeltaMvTable, LogState, delta, internal};
use crate::commit::actions::{RestoredFile, RestoredVector, TableActions};
use crate::commit::{
    CommitOperation, ReadSet, RetryLimits, SinkTxn, StagedCommit, StagedRemoves, commit, map_row,
};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write};
use crate::write::dml::partition_values_of;
use crate::write::files::file_uuid;
use crate::write::sink::for_each_scan_batch;

/// Column mapping's mode, which decides how a file's columns are found.
const MAPPING_MODE: &str = "delta.columnMapping.mode";

/// A live file: its path as the log spells it, and its deletion vector's storage type, path (or
/// inline data) and offset.
type FileKey = (String, Option<(String, String, Option<i32>)>);

/// What separates the head's files from the target's.
#[derive(Default)]
struct Difference {
    /// The head's files the target does not have.
    removes: Vec<StagedRemoves>,
    /// The target's files the head does not have.
    restored: Vec<RestoredFile>,
    removed_files: u64,
    removed_bytes: i64,
    restored_bytes: i64,
    /// The target's files and their bytes.
    target_files: u64,
    target_bytes: i64,
}

impl Difference {
    fn is_empty(&self) -> bool {
        self.removes.is_empty() && self.restored.is_empty()
    }

    /// The commit's operation metrics.
    fn metrics(&self) -> Vec<(String, Option<String>)> {
        [
            ("tableSizeAfterRestore", self.target_bytes.to_string()),
            ("numOfFilesAfterRestore", self.target_files.to_string()),
            ("numRemovedFiles", self.removed_files.to_string()),
            ("numRestoredFiles", self.restored.len().to_string()),
            ("removedFilesSize", self.removed_bytes.to_string()),
            ("restoredFilesSize", self.restored_bytes.to_string()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), Some(v)))
        .collect()
    }
}

impl DeltaMvTable {
    /// Commits `request`: the target's files on top of the planned head, or nothing.
    pub(super) async fn run_restore(
        &self,
        request: &RestoreRequest,
    ) -> Result<RestoreOutcome, KrishivError> {
        let name = self.label();
        let head = version_of(&request.head, "head")?;
        let target = version_of(&request.target, "target")?;
        if target > head {
            return Err(internal(format!(
                "a rewind of the Delta table {name} asks for version {target}, above its head {head}"
            )));
        }
        let epoch = i64::try_from(request.mark.epoch()).map_err(|_| {
            internal(format!(
                "epoch {} is beyond a Delta txn version",
                request.mark.epoch()
            ))
        })?;
        let txn = SinkTxn {
            app_id: request.mark.to_string(),
            version: epoch,
            tags: vec![(
                krishiv_exec::mv_table::ICEBERG_REWIND.to_owned(),
                request.mark.to_string(),
            )],
        };

        let snapshot = self.latest().await?;
        if let Some(done) = self.settled(&snapshot, request, &txn, head).await? {
            return Ok(done);
        }
        let state = LogState::of(&snapshot)?;
        if let Some(change) = refused_head(&state, &request.table_id) {
            return Ok(changed(snapshot.version(), change));
        }
        check_write(&name, &WriteProtocol::of(&snapshot))?;
        if target == head {
            return Ok(RestoreOutcome::Unchanged {
                version: delta(head),
            });
        }
        let old = self.snapshot(target).await?;
        let old_state = LogState::of(&old)?;
        if old_state.id != request.table_id {
            // The table was replaced between the two: the target's files are another table's.
            return Ok(changed(snapshot.version(), MetadataChange::TableReplaced));
        }
        if let Some(what) = metadata_difference(&state, &old_state, target) {
            return Err(needs_repair(&name, &snapshot, &state, what));
        }

        let (live, wanted, table) = (Arc::clone(&snapshot), old, name.clone());
        let found = self
            .engine
            .delta_blocking(move |e| -> Result<Difference, KrishivError> {
                let found = difference(e, &live, &wanted, &table)?;
                files_exist(e, &found.restored, &table)?;
                Ok(found)
            })
            .await??;
        if found.is_empty() {
            return Ok(RestoreOutcome::Unchanged {
                version: delta(head),
            });
        }

        let staged = StagedCommit {
            table: name,
            write_id: file_uuid(),
            idempotency_key: None,
            operation: CommitOperation::Custom("RESTORE"),
            operation_parameters: vec![
                ("version".to_owned(), Some(target.to_string())),
                ("timestamp".to_owned(), None),
            ],
            operation_metrics: found.metrics(),
            adds: Vec::new(),
            removes: found.removes,
            dv_updates: Vec::new(),
            dv_descriptors: HashMap::new(),
            read_set: ReadSet {
                whole_table: true,
                ..ReadSet::default()
            },
            user_metadata: None,
            actions: TableActions {
                restored: found.restored,
                ..TableActions::default()
            },
            sink: Some(txn.clone()),
        };
        // No second attempt: the commit lands right after the planned head or not at all.
        let limits = RetryLimits {
            max_attempts: 0,
            ..self.writer()?.retry
        };
        #[cfg(test)]
        super::test_hooks::before_commit(self.engine.table_root());
        match commit(&self.engine, snapshot, staged, limits).await {
            Ok(done) if done.deduplicated => Ok(RestoreOutcome::NoOp {
                version: delta(
                    self.marked_version(&txn.app_id, txn.version, done.version)
                        .await,
                ),
            }),
            Ok(done) => Ok(RestoreOutcome::Committed {
                version: delta(done.version),
            }),
            Err(e)
                if is_conflict(&e)
                    || e.error_class() == ErrorClass::DeltaMaxCommitRetriesExceeded =>
            {
                // The commit that won may be this restore's own, from another server.
                let now = self.latest().await?;
                match self.settled(&now, request, &txn, head).await? {
                    Some(done) => Ok(done),
                    None => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// The outcome `snapshot` already decides: the restore landed before, the table is another
    /// one, or the head is not the planned one. `None` when the restore can go on.
    async fn settled(
        &self,
        snapshot: &SnapshotRef,
        request: &RestoreRequest,
        txn: &SinkTxn,
        head: u64,
    ) -> Result<Option<RestoreOutcome>, KrishivError> {
        let state = LogState::of(snapshot)?;
        if state.id != request.table_id {
            return Ok(Some(changed(
                snapshot.version(),
                MetadataChange::TableReplaced,
            )));
        }
        if self.holds_mark(snapshot, txn).await? {
            let version = self
                .marked_version(&txn.app_id, txn.version, snapshot.version())
                .await;
            return Ok(Some(RestoreOutcome::NoOp {
                version: delta(version),
            }));
        }
        Ok(
            (snapshot.version() != head).then(|| RestoreOutcome::HeadMoved {
                head: delta(snapshot.version()),
            }),
        )
    }
}

/// `version` as a Delta version; anything else is a plan for another table.
fn version_of(version: &TableVersion, what: &str) -> Result<u64, KrishivError> {
    match version {
        TableVersion::Delta { version } => Ok(*version),
        other => Err(internal(format!(
            "the {what} of a Delta table's rewind is {other:?}"
        ))),
    }
}

fn changed(head: u64, change: MetadataChange) -> RestoreOutcome {
    RestoreOutcome::NotClean(TableCheck::MetadataChanged {
        head: delta(head),
        version: delta(head),
        change,
        writer: None,
    })
}

/// What of `head`'s metadata would misread the target's files, or is not what the view put on
/// its table (its properties are compared with the values every MV table has, not the target's). Comments, nullability and other properties are not compared: they stay the head's.
fn metadata_difference(head: &LogState, target: &LogState, version: u64) -> Option<String> {
    let differs = |what: &str| {
        Some(format!(
            "{what} of version {version}, which a rewind restores, and a rewind does not change \
             a Delta table's metadata"
        ))
    };
    if shape(&head.schema) != shape(&target.schema) {
        return differs("its schema is not the one");
    }
    if mapping(&head.schema) != mapping(&target.schema)
        || head.configuration.get(MAPPING_MODE) != target.configuration.get(MAPPING_MODE)
    {
        return differs("its column mapping is not the one");
    }
    if head.partition_columns != target.partition_columns {
        return differs("its partition columns are not the ones");
    }
    MV_PROPERTIES
        .iter()
        .find(|(key, value)| {
            !head
                .configuration
                .get(*key)
                .is_some_and(|v| v.eq_ignore_ascii_case(value))
        })
        .map(|(key, value)| format!("its property {key} is not '{value}'"))
}

/// The column-mapping ids and physical names of a Delta schema's JSON, in schema order.
fn mapping(schema: &Value) -> Vec<(&str, &Value)> {
    fn walk<'a>(v: &'a Value, out: &mut Vec<(&'a str, &'a Value)>) {
        match v {
            Value::Object(map) => {
                for (k, v) in map {
                    if k.starts_with("delta.columnMapping.") {
                        out.push((k, v));
                    } else {
                        walk(v, out);
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(schema, &mut out);
    out
}

fn needs_repair(name: &str, snapshot: &Snapshot, state: &LogState, reason: String) -> KrishivError {
    krishiv_common::error::KrishivMvDeltaTableNeedsRepair {
        mv_name: name.to_owned(),
        table_root: snapshot.table_root().to_string(),
        table_id: state.id.clone(),
        version: snapshot.version().to_string(),
        reason,
    }
    .into()
}

/// The files that differ between `head` and `target`: the head is listed twice, so that only its
/// file keys and the differing rows are held.
fn difference(
    e: &DeltaEngine,
    head: &SnapshotRef,
    target: &SnapshotRef,
    name: &str,
) -> Result<Difference, KrishivError> {
    let mut live: HashSet<FileKey> = HashSet::new();
    for_each_scan_batch(e, head, name, |batch, selected| {
        let rows = FileRows::of(&batch)?;
        for i in chosen(&selected) {
            live.insert(rows.key(i)?);
        }
        Ok(())
    })?;

    let mut out = Difference::default();
    for_each_scan_batch(e, target, name, |batch, selected| {
        let rows = FileRows::of(&batch)?;
        for i in chosen(&selected) {
            let size = rows.size.value(i);
            out.target_files += 1;
            out.target_bytes = out.target_bytes.saturating_add(size);
            // What stays in `live` is what the target does not have.
            if !live.remove(&rows.key(i)?) {
                out.restored_bytes = out.restored_bytes.saturating_add(size);
                out.restored.push(rows.file(&batch, i)?);
            }
        }
        Ok(())
    })?;
    if live.is_empty() {
        return Ok(out);
    }

    for_each_scan_batch(e, head, name, |batch, selected| {
        let rows = FileRows::of(&batch)?;
        let mut selection = vec![false; batch.num_rows()];
        let mut any = false;
        for i in chosen(&selected) {
            if live.contains(&rows.key(i)?) {
                selection[i] = true;
                any = true;
                out.removed_files += 1;
                out.removed_bytes = out.removed_bytes.saturating_add(rows.size.value(i));
            }
        }
        if any {
            out.removes.push(StagedRemoves {
                scan_rows: batch,
                selection,
            });
        }
        Ok(())
    })?;
    Ok(out)
}

fn chosen(selected: &[bool]) -> impl Iterator<Item = usize> + '_ {
    selected
        .iter()
        .enumerate()
        .filter_map(|(i, s)| s.then_some(i))
}

/// The columns of a scan batch that say which file a row is.
struct FileRows {
    path: StringArray,
    size: arrow_array::Int64Array,
    modified: arrow_array::Int64Array,
    stats: StringArray,
    vector: Option<StructArray>,
    tags: Option<MapArray>,
}

impl FileRows {
    fn of(batch: &RecordBatch) -> Result<Self, KrishivError> {
        let long = |name: &str| -> Result<arrow_array::Int64Array, KrishivError> {
            let column = batch.column_by_name(name).ok_or_else(|| missing(name))?;
            Ok(arrow_cast::cast(column, &arrow_schema::DataType::Int64)
                .map_err(|_| missing(name))?
                .as_primitive::<Int64Type>()
                .clone())
        };
        let text = |name: &str| -> Result<StringArray, KrishivError> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_string_opt::<i32>())
                .cloned()
                .ok_or_else(|| missing(name))
        };
        Ok(Self {
            path: text("path")?,
            size: long("size")?,
            modified: long("modificationTime")?,
            stats: text("stats")?,
            vector: batch
                .column_by_name("deletionVector")
                .and_then(|c| c.as_struct_opt())
                .cloned(),
            tags: batch
                .column_by_name("fileConstantValues")
                .and_then(|c| c.as_struct_opt())
                .and_then(|c| c.column_by_name("tags"))
                .and_then(|c| c.as_map_opt())
                .cloned(),
        })
    }

    fn key(&self, i: usize) -> Result<FileKey, KrishivError> {
        Ok((
            self.path.value(i).to_owned(),
            self.vector(i)?
                .map(|v| (v.storage_type, v.path_or_inline_dv, v.offset)),
        ))
    }

    fn vector(&self, i: usize) -> Result<Option<RestoredVector>, KrishivError> {
        let Some(v) = self.vector.as_ref().filter(|v| v.is_valid(i)) else {
            return Ok(None);
        };
        let text = |name: &str| {
            v.column_by_name(name)
                .and_then(|c| c.as_string_opt::<i32>())
                .filter(|c| c.is_valid(i))
                .map(|c| c.value(i).to_owned())
        };
        let int = |name: &str| {
            v.column_by_name(name)
                .and_then(|c| c.as_primitive_opt::<Int32Type>())
                .filter(|c| c.is_valid(i))
                .map(|c| c.value(i))
        };
        // The struct is null for a file without a vector; some checkpoints leave its fields null
        // instead.
        let Some(storage_type) = text("storageType") else {
            return Ok(None);
        };
        Ok(Some(RestoredVector {
            storage_type,
            path_or_inline_dv: text("pathOrInlineDv").ok_or_else(|| missing("pathOrInlineDv"))?,
            offset: int("offset"),
            size_in_bytes: int("sizeInBytes").ok_or_else(|| missing("sizeInBytes"))?,
            cardinality: v
                .column_by_name("cardinality")
                .and_then(|c| c.as_primitive_opt::<Int64Type>())
                .filter(|c| c.is_valid(i))
                .map(|c| c.value(i))
                .ok_or_else(|| missing("cardinality"))?,
        }))
    }

    fn file(&self, batch: &RecordBatch, i: usize) -> Result<RestoredFile, KrishivError> {
        let tags: BTreeMap<String, String> = match self.tags.as_ref().filter(|t| t.is_valid(i)) {
            Some(tags) => map_row(tags, i)?
                .into_iter()
                .filter_map(|(k, v)| v.map(|v| (k, v)))
                .collect(),
            None => BTreeMap::new(),
        };
        Ok(RestoredFile {
            path: self.path.value(i).to_owned(),
            partition_values: partition_values_of(batch, i)?,
            size: self.size.value(i),
            modification_time: self.modified.value(i),
            stats: self
                .stats
                .is_valid(i)
                .then(|| self.stats.value(i).to_owned()),
            tags,
            deletion_vector: self.vector(i)?,
        })
    }
}

fn missing(column: &str) -> KrishivError {
    internal(format!("a Delta scan row has no usable column {column}"))
}

/// Fails unless every file `restored` names, and every deletion vector's file, is in storage.
fn files_exist(e: &DeltaEngine, restored: &[RestoredFile], name: &str) -> Result<(), KrishivError> {
    let root = e.table_root();
    let storage = e.storage();
    let mut seen: HashSet<Url> = HashSet::new();
    for file in restored {
        let data = root.join(&file.path).map_err(|_| {
            internal(format!(
                "the Delta table {name} has a file whose path is not a URL path"
            ))
        })?;
        let vector = match &file.deletion_vector {
            Some(v) => vector_url(v, root)?,
            None => None,
        };
        for url in std::iter::once(data).chain(vector) {
            if seen.contains(&url) {
                continue;
            }
            match storage.head(&url) {
                Ok(_) => {}
                // A file that is gone fails as `FAILED_READ_FILE.FILE_NOT_EXIST`, with its path.
                Err(err) => return Err(from_kernel(&err, root.as_str())),
            }
            seen.insert(url);
        }
    }
    Ok(())
}

/// The file a deletion vector is in; `None` for one the log holds inline.
fn vector_url(v: &RestoredVector, root: &Url) -> Result<Option<Url>, KrishivError> {
    let kernel = |err: delta_kernel::Error| from_kernel(&err, root.as_str());
    DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::from_str(&v.storage_type).map_err(kernel)?,
        path_or_inline_dv: v.path_or_inline_dv.clone(),
        offset: v.offset,
        size_in_bytes: v.size_in_bytes,
        cardinality: v.cardinality,
    }
    .absolute_path(root)
    .map_err(kernel)
}
