// SPDX-License-Identifier: Apache-2.0
//! The scan tasks a REST catalog plans itself (`design/0.4-ice-rest-plan.md`
//! §4.2; REST spec 1.12, `ScanTasks`), read into the planner's own values: a
//! [`ScanPlan`] and a [`DeleteIndex`] that holds the deletes the catalog named
//! for each data file.
//!
//! A catalog is input, not a trusted party, so a task that could give wrong
//! rows is refused rather than read: an unknown partition spec, a partition
//! tuple that does not fit its spec, a delete reference outside its answer, a
//! data file named twice, a deletion vector that is incomplete or named by two
//! data files, an encrypted file. An answer that says less than a manifest is
//! taken for what it says: there are no sequence numbers and no snapshot id of
//! a file, column bounds that could be read two ways are dropped, and the
//! residual filters are not used (Krishiv applies its whole filter itself).
//!
//! Two forms are read where the spec and Java's client library differ: a
//! partition tuple as an array in spec order or an object keyed by partition
//! field id, and names in either case (`position-deletes`, `POSITION_DELETES`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use super::deletes::{DeleteIndex, TaskDeletes};
use super::entry::{
    ContentFile, ContentKind, DataFileEntry, DeleteFileEntry, DeleteKind, EntryStatus,
    FileFormatKind, FileScanTask, PartitionValue, ScanPlan,
};
use super::single_value::{bound, partition_value};
use super::snapshot::TableSnapshot;
use super::types::{IcebergType, PartitionSpecs};

/// `ScanTasks`: what a completed plan, a finished poll and a `tasks` answer hold.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct ScanTasks {
    /// The delete files the tasks of this answer refer to by index.
    pub(crate) delete_files: Option<Vec<WireFile>>,
    /// The data files to read.
    pub(crate) file_scan_tasks: Option<Vec<WireTask>>,
    /// Opaque names of tasks still to fetch.
    pub(crate) plan_tasks: Option<Vec<String>>,
}

/// `FileScanTask`; its `residual-filter` is not read.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct WireTask {
    data_file: WireFile,
    delete_file_references: Option<Vec<u64>>,
}

/// `DataFile`, `PositionDeleteFile` and `EqualityDeleteFile`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct WireFile {
    spec_id: i32,
    partition: Option<Value>,
    content: String,
    file_path: String,
    file_format: String,
    file_size_in_bytes: u64,
    record_count: u64,
    key_metadata: Option<Value>,
    split_offsets: Option<Vec<i64>>,
    sort_order_id: Option<i32>,
    first_row_id: Option<i64>,
    column_sizes: Option<CountMap>,
    value_counts: Option<CountMap>,
    null_value_counts: Option<CountMap>,
    nan_value_counts: Option<CountMap>,
    lower_bounds: Option<ValueMap>,
    upper_bounds: Option<ValueMap>,
    equality_ids: Option<Vec<i32>>,
    referenced_data_file: Option<String>,
    content_offset: Option<i64>,
    content_size_in_bytes: Option<i64>,
}

/// Counts by field id: two lists of the same length.
#[derive(Debug, Deserialize)]
struct CountMap {
    #[serde(default)]
    keys: Vec<i32>,
    #[serde(default)]
    values: Vec<u64>,
}

/// Column values by field id: two lists of the same length.
#[derive(Debug, Deserialize)]
struct ValueMap {
    #[serde(default)]
    keys: Vec<i32>,
    #[serde(default)]
    values: Vec<Value>,
}

/// Where a delete file is: a Puffin file holds many deletion vectors.
type DeleteKey = (String, Option<i64>);

/// Collects the answers of one planned scan. Every error is a text that says
/// what is wrong with the catalog's answer, without the table's name.
#[derive(Debug)]
pub(crate) struct PlanBuilder {
    snapshot_id: Option<i64>,
    specs: PartitionSpecs,
    types: HashMap<i32, IcebergType>,
    tasks: Vec<FileScanTask>,
    by_path: HashMap<String, Arc<TaskDeletes>>,
    deletes: HashMap<DeleteKey, Arc<DeleteFileEntry>>,
    equality: bool,
}

impl PlanBuilder {
    /// A builder for a scan of `snapshot`.
    pub(crate) fn new(snapshot: &TableSnapshot) -> Self {
        Self {
            snapshot_id: snapshot.snapshot_id,
            specs: snapshot.partition_specs.clone(),
            types: snapshot
                .fields
                .iter()
                .map(|f| (f.id, f.ty.clone()))
                .collect(),
            tasks: Vec::new(),
            by_path: HashMap::new(),
            deletes: HashMap::new(),
            equality: false,
        }
    }

    /// Adds the files of one answer (its `plan_tasks` are the caller's).
    pub(crate) fn add(
        &mut self,
        delete_files: Vec<WireFile>,
        tasks: Vec<WireTask>,
    ) -> Result<(), String> {
        let deletes = delete_files
            .into_iter()
            .map(|f| self.delete_file(f))
            .collect::<Result<Vec<_>, _>>()?;
        for task in tasks {
            let file = self.content_file(task.data_file)?;
            if file.content != ContentKind::Data {
                return Err(format!(
                    "the scan task of {} reads a delete file as data",
                    file.path
                ));
            }
            let assigned = self.assign(
                &file.path,
                task.delete_file_references.as_deref().unwrap_or_default(),
                &deletes,
            )?;
            let assigned = Arc::new(assigned);
            if self
                .by_path
                .insert(file.path.clone(), Arc::clone(&assigned))
                .is_some()
            {
                return Err(format!("the data file {} is in two scan tasks", file.path));
            }
            self.tasks.push(FileScanTask {
                file: Arc::new(self.entry(file)),
                residual: None,
                deletes: assigned,
            });
        }
        Ok(())
    }

    /// The plan and the deletes of its files. The tasks are in path order:
    /// answers arrive in any order, and a plan should not depend on it.
    pub(crate) fn finish(mut self) -> (ScanPlan, DeleteIndex) {
        self.tasks
            .sort_by(|a, b| a.file.file.path.cmp(&b.file.file.path));
        let mut delete_files: Vec<_> = self.deletes.into_iter().collect();
        delete_files.sort_by(|a, b| a.0.cmp(&b.0));
        let plan = ScanPlan {
            snapshot_id: self.snapshot_id,
            tasks: self.tasks,
            delete_files: delete_files.into_iter().map(|(_, d)| d).collect(),
            ..ScanPlan::default()
        };
        let index =
            DeleteIndex::assigned(self.by_path, !plan.delete_files.is_empty(), self.equality);
        (plan, index)
    }

    /// The deletes `references` name for the data file `path`.
    fn assign(
        &mut self,
        path: &str,
        references: &[u64],
        deletes: &[DeleteFileEntry],
    ) -> Result<TaskDeletes, String> {
        let mut out = TaskDeletes::default();
        let mut seen = HashSet::new();
        for &at in references {
            let delete = usize::try_from(at)
                .ok()
                .and_then(|i| deletes.get(i))
                .ok_or_else(|| {
                    format!(
                        "the scan task of {path} refers to delete file {at} of an answer with {}",
                        deletes.len()
                    )
                })?;
            if !seen.insert(at) {
                continue;
            }
            let file = &delete.entry.file;
            if let Some(named) = &file.referenced_data_file
                && named != path
            {
                return Err(format!(
                    "the scan task of {path} refers to the delete file {}, which is for {named}",
                    file.path
                ));
            }
            match delete.kind {
                DeleteKind::DeletionVector => {
                    let mut vector = delete.clone();
                    vector.entry.file.referenced_data_file = Some(path.to_owned());
                    let key = (file.path.clone(), file.content_offset);
                    let vector = Arc::new(vector);
                    if self.deletes.insert(key, Arc::clone(&vector)).is_some() {
                        return Err(format!(
                            "a deletion vector of {} is named by two data files",
                            file.path
                        ));
                    }
                    if out.deletion_vector.replace(vector).is_some() {
                        return Err(format!("the data file {path} has two deletion vectors"));
                    }
                }
                DeleteKind::PositionDelete => out.position_deletes.push(self.shared(delete)),
                DeleteKind::EqualityDelete => {
                    self.equality = true;
                    out.equality_deletes.push(self.shared(delete));
                }
            }
        }
        // A deletion vector holds what the position delete files say (table
        // spec v3: they are ignored next to one).
        if out.deletion_vector.is_some() {
            out.position_deletes.clear();
        }
        Ok(out)
    }

    /// `delete`, once for all the tasks and answers that name it.
    fn shared(&mut self, delete: &DeleteFileEntry) -> Arc<DeleteFileEntry> {
        let file = &delete.entry.file;
        Arc::clone(
            self.deletes
                .entry((file.path.clone(), file.content_offset))
                .or_insert_with(|| Arc::new(delete.clone())),
        )
    }

    fn delete_file(&self, wire: WireFile) -> Result<DeleteFileEntry, String> {
        let file = self.content_file(wire)?;
        let path = &file.path;
        let kind = match file.content {
            ContentKind::Data => {
                return Err(format!(
                    "the data file {path} is in the list of delete files"
                ));
            }
            ContentKind::PositionDeletes if file.format == FileFormatKind::Puffin => {
                let fits = |v: Option<i64>| v.is_some_and(|v| v >= 0);
                if !fits(file.content_offset) || !fits(file.content_size_in_bytes) {
                    return Err(format!(
                        "the deletion vector in {path} has no offset or no length"
                    ));
                }
                DeleteKind::DeletionVector
            }
            ContentKind::PositionDeletes => DeleteKind::PositionDelete,
            ContentKind::EqualityDeletes => {
                if file.equality_ids.as_ref().is_none_or(Vec::is_empty) {
                    return Err(format!("the equality delete file {path} names no columns"));
                }
                DeleteKind::EqualityDelete
            }
        };
        Ok(DeleteFileEntry {
            entry: self.entry(file),
            kind,
        })
    }

    /// The entry of `file`: live, with no sequence numbers (no answer has them).
    fn entry(&self, file: ContentFile) -> DataFileEntry {
        DataFileEntry {
            file,
            status: EntryStatus::Existing,
            snapshot_id: self.snapshot_id.unwrap_or_default(),
            data_sequence_number: None,
            file_sequence_number: None,
        }
    }

    fn content_file(&self, wire: WireFile) -> Result<ContentFile, String> {
        let path = wire.file_path;
        if wire.key_metadata.is_some_and(|v| !v.is_null()) {
            return Err(format!("the file {path} is encrypted"));
        }
        let content = match wire.content.to_ascii_lowercase().replace('_', "-").as_str() {
            "data" => ContentKind::Data,
            "position-deletes" => ContentKind::PositionDeletes,
            "equality-deletes" => ContentKind::EqualityDeletes,
            other => return Err(format!("the file {path} has the unknown content {other:?}")),
        };
        let format = match wire.file_format.to_ascii_lowercase().as_str() {
            "parquet" => FileFormatKind::Parquet,
            "orc" => FileFormatKind::Orc,
            "avro" => FileFormatKind::Avro,
            "puffin" => FileFormatKind::Puffin,
            other => return Err(format!("the file {path} has the unknown format {other:?}")),
        };
        let partition = self.partition(&path, wire.spec_id, wire.partition)?;
        let counts = |map| counts(map).map_err(|e| format!("the file {path} has {e}"));
        let bounds = |map| {
            self.bounds(map)
                .map_err(|e| format!("the file {path} has {e}"))
        };
        Ok(ContentFile {
            content,
            format,
            spec_id: wire.spec_id,
            partition,
            record_count: wire.record_count,
            size: wire.file_size_in_bytes,
            column_sizes: counts(wire.column_sizes)?,
            value_counts: counts(wire.value_counts)?,
            null_counts: counts(wire.null_value_counts)?,
            nan_counts: counts(wire.nan_value_counts)?,
            lower_bounds: bounds(wire.lower_bounds)?,
            upper_bounds: bounds(wire.upper_bounds)?,
            split_offsets: wire.split_offsets,
            sort_order_id: wire.sort_order_id,
            first_row_id: wire.first_row_id,
            equality_ids: wire.equality_ids,
            referenced_data_file: wire.referenced_data_file,
            content_offset: wire.content_offset,
            content_size_in_bytes: wire.content_size_in_bytes,
            path,
        })
    }

    fn partition(
        &self,
        path: &str,
        spec_id: i32,
        value: Option<Value>,
    ) -> Result<Vec<PartitionValue>, String> {
        let spec = self
            .specs
            .get(&spec_id)
            .ok_or_else(|| format!("the file {path} has the unknown partition spec {spec_id}"))?;
        let values = match value {
            // Java leaves the tuple out for a spec without fields.
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(values)) => values,
            // Java's object by partition field id: every field is there.
            Some(Value::Object(mut by_id)) => {
                let values: Vec<_> = spec
                    .fields
                    .iter()
                    .filter_map(|f| by_id.remove(&f.field_id.to_string()))
                    .collect();
                if !by_id.is_empty() {
                    return Err(format!(
                        "the partition of the file {path} has a field that is not in spec {spec_id}"
                    ));
                }
                values
            }
            Some(_) => return Err(format!("the partition of the file {path} is no tuple")),
        };
        if values.len() != spec.fields.len() {
            return Err(format!(
                "the partition of the file {path} has {} values, and spec {spec_id} has {} fields",
                values.len(),
                spec.fields.len()
            ));
        }
        values
            .iter()
            .zip(&spec.fields)
            .map(|(v, f)| {
                partition_value(v, f.result_type.as_ref()).ok_or_else(|| {
                    format!(
                        "the partition value of {} of the file {path} is not of its type",
                        f.name
                    )
                })
            })
            .collect()
    }

    /// The bounds of the columns the snapshot's schema has.
    fn bounds(&self, map: Option<ValueMap>) -> Result<BTreeMap<i32, Vec<u8>>, String> {
        let Some(ValueMap { keys, values }) = map else {
            return Ok(BTreeMap::new());
        };
        same_length(keys.len(), values.len())?;
        Ok(keys
            .into_iter()
            .zip(values)
            .filter_map(|(id, v)| Some((id, bound(&v, self.types.get(&id)?)?)))
            .collect())
    }
}

fn counts(map: Option<CountMap>) -> Result<BTreeMap<i32, u64>, String> {
    let Some(CountMap { keys, values }) = map else {
        return Ok(BTreeMap::new());
    };
    same_length(keys.len(), values.len())?;
    Ok(keys.into_iter().zip(values).collect())
}

fn same_length(keys: usize, values: usize) -> Result<(), String> {
    if keys == values {
        Ok(())
    } else {
        Err(format!(
            "a column metric with {keys} keys and {values} values"
        ))
    }
}
