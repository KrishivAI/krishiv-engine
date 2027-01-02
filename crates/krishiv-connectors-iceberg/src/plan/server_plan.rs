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
//! data files, a delete file described in two ways, an encrypted file, a
//! residual filter that asks for more than the filter sent. An answer that says
//! less than a manifest is taken for what it says: there are no sequence
//! numbers and no snapshot id of a file, and column bounds that could be read two ways are dropped.
//!
//! The residual filter of a task is what is left of the filter sent for that
//! file. One that does not follow from it names rows the catalog wants removed,
//! so the task is refused (`residual.rs`); with no filter sent, nothing but
//! `true` can be left. A task whose residual filter is `false` is not read.
//!
//! Partition values and bounds are read with the types of the snapshot's own
//! schema, and keep their width: a `float` column the read knows as `double`
//! says `0.1` for 0.10000000149011612, and as a `double` that would be a lower
//! value than the file holds.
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
use super::residual::{SentFilter, still_read};
use super::rest_filter::{Atom, Tree};
use super::single_value::{bound, partition_value};
use super::snapshot::TableSnapshot;
use super::types::{IcebergType, PartitionFieldInfo, PartitionSpecs, SchemaField};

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

/// `FileScanTask`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct WireTask {
    data_file: WireFile,
    delete_file_references: Option<Vec<u64>>,
    /// Kept when it is `null`, which the specification does not allow.
    #[serde(default, deserialize_with = "present")]
    residual_filter: Option<Value>,
}

fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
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
    /// The columns' types in the schema the catalog answers in.
    types: HashMap<i32, IcebergType>,
    tasks: Vec<FileScanTask>,
    by_path: HashMap<String, Arc<TaskDeletes>>,
    deletes: HashMap<DeleteKey, Arc<DeleteFileEntry>>,
    equality: bool,
    /// The filter of the request.
    sent: Option<SentFilter>,
}

impl PlanBuilder {
    /// A builder for a scan of `snapshot`; `sent` is the filter of the request and `recorded` the
    /// columns of the schema recorded with the snapshot. One that is not there has the type it is
    /// read with.
    pub(crate) fn new(
        snapshot: &TableSnapshot,
        recorded: &[SchemaField],
        sent: Option<Tree<Atom>>,
    ) -> Self {
        Self {
            sent: sent.map(|tree| SentFilter::new(tree, &snapshot.fields)),
            snapshot_id: snapshot.snapshot_id,
            specs: snapshot.partition_specs.clone(),
            types: snapshot
                .fields
                .iter()
                .chain(recorded)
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
                    file_name(&file.path)
                ));
            }
            let residual = task.residual_filter.as_ref();
            let read = still_read(residual, self.sent.as_ref(), &file, &self.specs)
                .map_err(|e| format!("the scan task of {} has {e}", file_name(&file.path)))?;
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
                return Err(format!(
                    "the data file {} is in two scan tasks",
                    file_name(&file.path)
                ));
            }
            if read {
                self.tasks.push(FileScanTask {
                    file: Arc::new(self.entry(file)),
                    residual: None,
                    deletes: assigned,
                });
            }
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
        let name = file_name(path);
        let mut out = TaskDeletes::default();
        let mut seen = HashSet::new();
        for &at in references {
            let delete = usize::try_from(at)
                .ok()
                .and_then(|i| deletes.get(i))
                .ok_or_else(|| {
                    format!(
                        "the scan task of {name} refers to delete file {at} of an answer with {}",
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
                    "the scan task of {name} refers to the delete file {}, which is for {}",
                    file_name(&file.path),
                    file_name(named)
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
                            file_name(&file.path)
                        ));
                    }
                    if out.deletion_vector.replace(vector).is_some() {
                        return Err(format!("the data file {name} has two deletion vectors"));
                    }
                }
                DeleteKind::PositionDelete => out.position_deletes.push(self.shared(delete)?),
                DeleteKind::EqualityDelete => {
                    self.equality = true;
                    out.equality_deletes.push(self.shared(delete)?);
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

    /// `delete`, once for all the tasks and answers that name it. They must
    /// agree on what it deletes: which answer comes first is chance.
    fn shared(&mut self, delete: &DeleteFileEntry) -> Result<Arc<DeleteFileEntry>, String> {
        let file = &delete.entry.file;
        let known = self
            .deletes
            .entry((file.path.clone(), file.content_offset))
            .or_insert_with(|| Arc::new(delete.clone()));
        if same_delete(&known.entry.file, file) {
            Ok(Arc::clone(known))
        } else {
            Err(format!(
                "the delete file {} is described in two ways",
                file_name(&file.path)
            ))
        }
    }

    fn delete_file(&self, wire: WireFile) -> Result<DeleteFileEntry, String> {
        let mut file = self.content_file(wire)?;
        // Only a deletion vector is a part of its file. The others are read whole and once per path, so a range
        // must not make two entries of one file.
        let vector =
            file.content == ContentKind::PositionDeletes && file.format == FileFormatKind::Puffin;
        if !vector {
            file.content_offset = None;
            file.content_size_in_bytes = None;
        }
        let path = file_name(&file.path);
        let kind = match file.content {
            ContentKind::Data => {
                return Err(format!(
                    "the data file {path} is in the list of delete files"
                ));
            }
            ContentKind::PositionDeletes if vector => {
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
        let full_path = wire.file_path;
        let path = file_name(&full_path);
        if wire.key_metadata.is_some_and(|v| !v.is_null()) {
            return Err(format!("the file {path} is encrypted"));
        }
        // The catalog's own text stays out of these errors.
        let content = match wire.content.to_ascii_lowercase().replace('_', "-").as_str() {
            "data" => ContentKind::Data,
            "position-deletes" => ContentKind::PositionDeletes,
            "equality-deletes" => ContentKind::EqualityDeletes,
            _ => return Err(format!("the file {path} has an unknown content")),
        };
        let format = match wire.file_format.to_ascii_lowercase().as_str() {
            "parquet" => FileFormatKind::Parquet,
            "orc" => FileFormatKind::Orc,
            "avro" => FileFormatKind::Avro,
            "puffin" => FileFormatKind::Puffin,
            _ => return Err(format!("the file {path} has an unknown format")),
        };
        let partition = self.partition(path, wire.spec_id, wire.partition)?;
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
            // An encrypted file is refused above.
            key_metadata: None,
            path: full_path,
        })
    }

    /// `path` is for the errors.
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
            // Java's object by partition field id leaves the null values out.
            Some(Value::Object(mut by_id)) => {
                let values: Vec<_> = spec
                    .fields
                    .iter()
                    .map(|f| by_id.remove(&f.field_id.to_string()).unwrap_or(Value::Null))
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
                self.partition_value(v, f).ok_or_else(|| {
                    format!(
                        "the partition value of {} of the file {path} is not of its type",
                        f.name
                    )
                })
            })
            .collect()
    }

    /// The value `v` of the partition field `f`, in the type its source column has in the snapshot's
    /// schema, or else in the one it is read with. A number that is no sure `float` is not taken as
    /// the `double` the column was promoted to: the file holds the float it was rounded to.
    fn partition_value(&self, v: &Value, f: &PartitionFieldInfo) -> Option<PartitionValue> {
        let recorded = self.types.get(&f.source_id).and_then(|ty| {
            let (name, ty) = (f.name.clone(), Some(ty.clone()));
            PartitionFieldInfo::new(f.field_id, f.source_id, name, f.transform, ty).result_type
        });
        let value = recorded
            .as_ref()
            .and_then(|ty| partition_value(v, Some(ty)));
        if value.is_some() || recorded == Some(IcebergType::Float) {
            return value;
        }
        partition_value(v, f.result_type.as_ref())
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

/// What an error says of a file: the plain start of its name. A catalog's path may hold credentials or be a signed
/// URL, and these errors come before the check of the locations.
fn file_name(path: &str) -> &str {
    let path = path.split(['?', '#']).next().unwrap_or_default();
    let name = path.rsplit(['/', '@']).next().unwrap_or_default();
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    let end = name.find(|c| !plain(c)).unwrap_or(name.len()).min(128);
    match &name[..end] {
        "" => "(name not shown)",
        name => name,
    }
}

/// Whether two entries describe one delete file alike: all but its metrics.
fn same_delete(a: &ContentFile, b: &ContentFile) -> bool {
    a.content == b.content
        && a.format == b.format
        && a.spec_id == b.spec_id
        && a.partition == b.partition
        && a.record_count == b.record_count
        && a.size == b.size
        && a.equality_ids == b.equality_ids
        && a.referenced_data_file == b.referenced_data_file
        && a.content_size_in_bytes == b.content_size_in_bytes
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
