// SPDX-License-Identifier: Apache-2.0
//! The metadata tables read from manifests: `files`, `entries`, `partitions`, `all_manifests` and their variants.
//!
//! Every entry is read again from the manifests (all statuses, unlike a scan's live entries), with the snapshot id, the
//! sequence numbers and the first row id inherited as Java's `ManifestReader` does.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::TryStreamExt as _;
use futures::stream::FuturesOrdered;
use iceberg::spec::{
    DataContentType, DataFile, ListType, ManifestContentType, ManifestFile, ManifestStatus,
    MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, TableMetadata,
    Transform, Type,
};
use krishiv_common::error::KrishivError;
use krishiv_io::ScalarValue;
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};

use super::manifest_avro::parse_avro;
use super::metadata_position_deletes::position_deletes_schema;
use super::metadata_tables::{
    MetadataTableKind, Value, internal, optional, partition_summaries, partition_types,
    record_batch, required, schema, unsupported,
};
use super::scan::{MANIFEST_CONCURRENCY, content_file, iceberg_type, read_capped};
use super::storage::from_iceberg;
use super::table::IcebergTable;
use crate::plan::bounds::decode;
use crate::plan::{ContentFile, PartitionValue};

/// What a manifest's entries are taken to hold per byte of the manifest, which is compressed Avro.
pub(super) const ENTRY_EXPANSION: usize = 4;

/// The memory consumer of the metadata tables read whole.
const CONSUMER: &str = "iceberg metadata";

/// The highest field id of a content file's own columns (`content_size_in_bytes`).
const LAST_FILE_FIELD: i32 = 145;

/// A field of the table's unified partition type (Java's `Partitioning.partitionType`).
#[derive(Debug)]
pub(super) struct PartitionColumn {
    id: i32,
    pub(super) name: String,
    pub(super) r#type: PrimitiveType,
}

/// A primitive column of the table and its struct in `readable_metrics`.
#[derive(Debug, PartialEq)]
struct MetricColumn {
    id: i32,
    name: String,
    r#type: PrimitiveType,
    /// The id of its struct; the six fields of the struct follow it.
    struct_id: i32,
}

/// What the rows of a table's manifest-backed metadata tables are shaped by.
#[derive(Debug)]
pub(super) struct Layout {
    pub(super) partition: Vec<PartitionColumn>,
    /// Per spec id, the position in a file's tuple of each unified partition column.
    positions: BTreeMap<i32, Vec<Option<usize>>>,
    /// Sorted by name.
    metrics: Vec<MetricColumn>,
    metrics_id: i32,
}

/// A manifest entry with its inherited fields.
#[derive(Debug)]
pub(super) struct Entry {
    status: ManifestStatus,
    snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
    file_sequence_number: Option<i64>,
    data: DataFile,
    pub(super) file: ContentFile,
}

impl Entry {
    pub(super) fn is_live(&self) -> bool {
        self.status != ManifestStatus::Deleted
    }
}

/// `String.hashCode` spread as `java.util.HashMap` does.
fn java_hash(name: &str) -> u32 {
    let hash = name.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// `names` in the iteration order of a `java.util.HashMap` they were put into in this order. Buckets that Java turns
/// into trees (more than eight colliding names) keep insertion order here.
fn java_map_order<T>(mut names: Vec<(String, T)>) -> Vec<(String, T)> {
    let mut capacity = 16_usize;
    while names.len() > capacity / 4 * 3 {
        capacity *= 2;
    }
    let mask = u32::try_from(capacity - 1).unwrap_or(u32::MAX);
    names.sort_by_key(|(name, _)| java_hash(name) & mask);
    names
}

/// Every field under `fields` by full name, children before their parent; the type of the primitive ones.
fn full_names(
    prefix: &str,
    fields: &[NestedFieldRef],
    out: &mut Vec<(String, (i32, Option<PrimitiveType>))>,
) {
    for field in fields {
        let name = if prefix.is_empty() {
            field.name.clone()
        } else {
            format!("{prefix}.{}", field.name)
        };
        let primitive = match field.field_type.as_ref() {
            Type::Primitive(primitive) => Some(primitive.clone()),
            Type::Variant(_) => None,
            Type::Struct(inner) => {
                full_names(&name, inner.fields(), out);
                None
            }
            Type::List(list) => {
                full_names(&name, std::slice::from_ref(&list.element_field), out);
                None
            }
            Type::Map(map) => {
                full_names(
                    &name,
                    &[Arc::clone(&map.key_field), Arc::clone(&map.value_field)],
                    out,
                );
                None
            }
        };
        out.push((name, (field.id, primitive)));
    }
}

/// The columns of `readable_metrics` and the id of the column itself. Java hands the ids out in the order of a
/// `HashMap` over all column names, from the one after `last_id`, and then sorts the columns by name.
fn metric_columns(table: &Schema, last_id: i32) -> (Vec<MetricColumn>, i32) {
    let mut names = Vec::new();
    full_names("", table.as_struct().fields(), &mut names);
    let mut next = last_id.saturating_add(1);
    let mut columns = Vec::new();
    for (name, (id, primitive)) in java_map_order(names) {
        if let Some(r#type) = primitive {
            columns.push(MetricColumn {
                id,
                name,
                r#type,
                struct_id: next,
            });
            next = next.saturating_add(7);
        }
    }
    columns.sort_by(|a, b| a.name.encode_utf16().cmp(b.name.encode_utf16()));
    (columns, next)
}

impl Layout {
    pub(super) fn new(metadata: &TableMetadata) -> Result<Self, KrishivError> {
        let mut specs: Vec<_> = metadata.partition_specs_iter().collect();
        specs.sort_by_key(|spec| std::cmp::Reverse(spec.spec_id()));
        // Field id -> name, type and whether the field is void; the newest spec names it.
        let mut unified: BTreeMap<i32, (String, Option<Type>, bool)> = BTreeMap::new();
        for spec in &specs {
            for (field, r#type) in spec.fields().iter().zip(partition_types(metadata, spec)) {
                let void = field.transform == Transform::Void;
                match unified.get_mut(&field.field_id) {
                    None => {
                        unified.insert(field.field_id, (field.name.clone(), r#type, void));
                    }
                    Some(known) if known.2 && !void => {
                        known.1 = r#type;
                        known.2 = false;
                    }
                    Some(_) => {}
                }
            }
        }
        let partition = unified
            .into_iter()
            .map(|(id, (name, r#type, _))| match r#type {
                Some(Type::Primitive(r#type)) => Ok(PartitionColumn { id, name, r#type }),
                _ => Err(unsupported(format!(
                    "a metadata table over the partition field {name}, whose source column was dropped"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let positions = specs
            .iter()
            .map(|spec| {
                let at = partition
                    .iter()
                    .map(|column| spec.fields().iter().position(|f| f.field_id == column.id))
                    .collect();
                (spec.spec_id(), at)
            })
            .collect();
        let last_id = partition
            .last()
            .map_or(LAST_FILE_FIELD, |column| column.id.max(LAST_FILE_FIELD));
        let (metrics, metrics_id) = metric_columns(metadata.current_schema(), last_id);
        Ok(Self {
            partition,
            positions,
            metrics,
            metrics_id,
        })
    }

    fn partition_type(&self) -> Type {
        let fields = self
            .partition
            .iter()
            .map(|column| optional(column.id, &column.name, column.r#type.clone()))
            .collect();
        Type::Struct(StructType::new(fields))
    }

    /// The fields of a content file, without `readable_metrics`.
    fn file_fields(&self) -> Vec<NestedFieldRef> {
        use PrimitiveType as P;
        let counts =
            |id, name, key, value| optional_field(id, name, map(key, P::Int, value, P::Long));
        let bounds =
            |id, name, key, value| optional_field(id, name, map(key, P::Int, value, P::Binary));
        let mut fields = vec![
            optional(134, "content", P::Int),
            required(100, "file_path", P::String),
            required(101, "file_format", P::String),
            optional(141, "spec_id", P::Int),
        ];
        if !self.partition.is_empty() {
            fields.push(NestedField::required(102, "partition", self.partition_type()).into());
        }
        fields.extend([
            required(103, "record_count", P::Long),
            required(104, "file_size_in_bytes", P::Long),
            counts(108, "column_sizes", 117, 118),
            counts(109, "value_counts", 119, 120),
            counts(110, "null_value_counts", 121, 122),
            counts(137, "nan_value_counts", 138, 139),
            bounds(125, "lower_bounds", 126, 127),
            bounds(128, "upper_bounds", 129, 130),
            optional(131, "key_metadata", P::Binary),
            optional_field(132, "split_offsets", list(133, P::Long)),
            optional_field(135, "equality_ids", list(136, P::Int)),
            optional(140, "sort_order_id", P::Int),
            optional(142, "first_row_id", P::Long),
            optional(143, "referenced_data_file", P::String),
            optional(144, "content_offset", P::Long),
            optional(LAST_FILE_FIELD, "content_size_in_bytes", P::Long),
        ]);
        fields
    }

    fn metrics_field(&self) -> NestedFieldRef {
        let columns = self
            .metrics
            .iter()
            .map(|column| {
                let at = |offset| column.struct_id.saturating_add(offset);
                let long = PrimitiveType::Long;
                let fields = vec![
                    optional(at(1), "column_size", long.clone()),
                    optional(at(2), "value_count", long.clone()),
                    optional(at(3), "null_value_count", long.clone()),
                    optional(at(4), "nan_value_count", long),
                    optional(at(5), "lower_bound", column.r#type.clone()),
                    optional(at(6), "upper_bound", column.r#type.clone()),
                ];
                optional_field(
                    column.struct_id,
                    &column.name,
                    Type::Struct(StructType::new(fields)),
                )
            })
            .collect();
        optional_field(
            self.metrics_id,
            "readable_metrics",
            Type::Struct(StructType::new(columns)),
        )
    }

    fn files_schema(&self) -> Result<Schema, KrishivError> {
        let mut fields = self.file_fields();
        fields.push(self.metrics_field());
        schema(fields)
    }

    fn entries_schema(&self) -> Result<Schema, KrishivError> {
        let file = Type::Struct(StructType::new(self.file_fields()));
        schema(vec![
            required(0, "status", PrimitiveType::Int),
            optional(1, "snapshot_id", PrimitiveType::Long),
            optional(3, "sequence_number", PrimitiveType::Long),
            optional(4, "file_sequence_number", PrimitiveType::Long),
            NestedField::required(2, "data_file", file).into(),
            self.metrics_field(),
        ])
    }

    fn partitions_schema(&self) -> Result<Schema, KrishivError> {
        use PrimitiveType as P;
        let mut fields = Vec::new();
        if !self.partition.is_empty() {
            fields.push(NestedField::required(1, "partition", self.partition_type()).into());
            fields.push(required(4, "spec_id", P::Int));
        }
        fields.extend([
            required(2, "record_count", P::Long),
            required(3, "file_count", P::Int),
            required(11, "total_data_file_size_in_bytes", P::Long),
            required(5, "position_delete_record_count", P::Long),
            required(6, "position_delete_file_count", P::Int),
            required(7, "equality_delete_record_count", P::Long),
            required(8, "equality_delete_file_count", P::Int),
            optional(9, "last_updated_at", P::Timestamptz),
            optional(10, "last_updated_snapshot_id", P::Long),
        ]);
        schema(fields)
    }

    /// A file's partition tuple in the unified type; a field its spec does not have is null.
    /// The schema of `kind`, a table made from manifest entries.
    pub(super) fn schema_of(
        &self,
        metadata: &TableMetadata,
        kind: MetadataTableKind,
    ) -> Result<Schema, KrishivError> {
        use MetadataTableKind as K;
        match kind {
            K::PositionDeletes => position_deletes_schema(metadata, self),
            K::Partitions => self.partitions_schema(),
            K::Entries | K::AllEntries => self.entries_schema(),
            K::Files
            | K::DataFiles
            | K::DeleteFiles
            | K::AllFiles
            | K::AllDataFiles
            | K::AllDeleteFiles => self.files_schema(),
            other => Err(not_from_entries(other)),
        }
    }

    pub(super) fn partition_values(&self, file: &ContentFile) -> Result<Vec<Value>, KrishivError> {
        let positions = self.positions.get(&file.spec_id).ok_or_else(|| {
            internal(format!(
                "a file has the unknown partition spec {}",
                file.spec_id
            ))
        })?;
        self.partition
            .iter()
            .zip(positions)
            .map(|(column, at)| {
                let value = at.and_then(|at| file.partition.get(at));
                match value {
                    None | Some(PartitionValue::Null) => Some(Value::NULL),
                    Some(PartitionValue::Value(bytes)) => leaf(bytes, &column.r#type),
                    Some(PartitionValue::Unreadable) => None,
                }
                .ok_or_else(|| {
                    internal(format!(
                        "the partition value {} of a file cannot be read",
                        column.name
                    ))
                })
            })
            .collect()
    }

    fn file_values(&self, entry: &Entry) -> Result<Vec<Value>, KrishivError> {
        let file = &entry.file;
        // iceberg-rust reads a missing map as an empty one. Data files have every map, delete files leave out the ones
        // they do not fill.
        let is_data = entry.data.content_type() == DataContentType::Data;
        let map = |pairs: Vec<(Value, Value)>| {
            if pairs.is_empty() && !is_data {
                Value::NULL
            } else {
                Value::Map(pairs)
            }
        };
        let counts = |counts: &BTreeMap<i32, u64>| {
            counts
                .iter()
                .map(|(id, count)| Ok((Value::int(*id), long(*count)?)))
                .collect::<Result<Vec<_>, KrishivError>>()
                .map(map)
        };
        let bounds = |bounds: &BTreeMap<i32, Vec<u8>>| {
            map(bounds
                .iter()
                .map(|(id, bytes)| (Value::int(*id), binary(bytes)))
                .collect())
        };
        let mut row = vec![
            Value::int(content_id(entry.data.content_type())),
            Value::text(file.path.as_str()),
            Value::text(entry.data.file_format().to_string().to_uppercase()),
            Value::int(file.spec_id),
        ];
        if !self.partition.is_empty() {
            row.push(Value::Struct(self.partition_values(file)?));
        }
        row.extend([
            long(file.record_count)?,
            long(file.size)?,
            counts(&file.column_sizes)?,
            counts(&file.value_counts)?,
            counts(&file.null_counts)?,
            counts(&file.nan_counts)?,
            bounds(&file.lower_bounds),
            bounds(&file.upper_bounds),
            Value::opt(entry.data.key_metadata(), binary),
            Value::opt(file.split_offsets.as_ref(), |offsets| {
                Value::List(offsets.iter().copied().map(Value::long).collect())
            }),
            Value::opt(file.equality_ids.as_ref(), |ids| {
                Value::List(ids.iter().copied().map(Value::int).collect())
            }),
            Value::opt(file.sort_order_id, Value::int),
            Value::opt(file.first_row_id, Value::long),
            Value::opt(file.referenced_data_file.as_deref(), Value::text),
            Value::opt(file.content_offset, Value::long),
            Value::opt(file.content_size_in_bytes, Value::long),
        ]);
        Ok(row)
    }

    fn metric_values(&self, file: &ContentFile) -> Result<Value, KrishivError> {
        let count = |counts: &BTreeMap<i32, u64>, id: i32| {
            counts
                .get(&id)
                .map_or(Ok(Value::NULL), |count| long(*count))
        };
        let columns = self
            .metrics
            .iter()
            .map(|column| {
                let bound = |bounds: &BTreeMap<i32, Vec<u8>>| {
                    bounds
                        .get(&column.id)
                        .and_then(|bytes| leaf(bytes, &column.r#type))
                        .unwrap_or(Value::NULL)
                };
                Ok(Value::Struct(vec![
                    count(&file.column_sizes, column.id)?,
                    count(&file.value_counts, column.id)?,
                    count(&file.null_counts, column.id)?,
                    count(&file.nan_counts, column.id)?,
                    bound(&file.lower_bounds),
                    bound(&file.upper_bounds),
                ]))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        Ok(Value::Struct(columns))
    }

    fn file_row(&self, entry: &Entry) -> Result<Vec<Value>, KrishivError> {
        let mut row = self.file_values(entry)?;
        row.push(self.metric_values(&entry.file)?);
        Ok(row)
    }

    fn entry_row(&self, entry: &Entry) -> Result<Vec<Value>, KrishivError> {
        let status = match entry.status {
            ManifestStatus::Existing => 0,
            ManifestStatus::Added => 1,
            ManifestStatus::Deleted => 2,
        };
        Ok(vec![
            Value::int(status),
            Value::opt(entry.snapshot_id, Value::long),
            Value::opt(entry.sequence_number, Value::long),
            Value::opt(entry.file_sequence_number, Value::long),
            Value::Struct(self.file_values(entry)?),
            self.metric_values(&entry.file)?,
        ])
    }

    /// Adds the live files of `entries` to their partitions; the estimated memory of the partitions new in `groups`.
    fn add_to_partitions(
        &self,
        metadata: &TableMetadata,
        entries: &[Entry],
        groups: &mut Partitions,
    ) -> Result<usize, KrishivError> {
        let mut bytes: usize = 0;
        for entry in entries.iter().filter(|entry| entry.is_live()) {
            let tuple = self.partition_values(&entry.file)?;
            let key = format!("{tuple:?}");
            if !groups.contains_key(&key) {
                // The key spells out the tuple's values, so it is also a bound of their text.
                bytes = bytes
                    .saturating_add(size_of::<PartitionTotals>())
                    .saturating_add(tuple.len().saturating_mul(size_of::<Value>()))
                    .saturating_add(key.len().saturating_mul(2));
            }
            groups
                .entry(key)
                .or_insert_with(|| PartitionTotals::new(tuple, entry.file.spec_id))
                .add(metadata, entry)?;
        }
        Ok(bytes)
    }

    fn partition_rows(&self, groups: Partitions) -> Result<Vec<Vec<Value>>, KrishivError> {
        groups
            .into_values()
            .map(|totals| totals.row(!self.partition.is_empty()))
            .collect()
    }
}

/// The partitions of a table by the text of their tuple.
type Partitions = BTreeMap<String, PartitionTotals>;

/// The records and files of one content kind.
#[derive(Debug, Default)]
struct Totals {
    records: u64,
    files: i32,
}

/// One row of `partitions`.
#[derive(Debug)]
struct PartitionTotals {
    tuple: Vec<Value>,
    spec_id: i32,
    data: Totals,
    data_bytes: u64,
    position_deletes: Totals,
    equality_deletes: Totals,
    /// The newest snapshot that added a file: its time in milliseconds and its id.
    updated: Option<(i64, i64)>,
}

impl PartitionTotals {
    fn new(tuple: Vec<Value>, spec_id: i32) -> Self {
        Self {
            tuple,
            spec_id,
            data: Totals::default(),
            data_bytes: 0,
            position_deletes: Totals::default(),
            equality_deletes: Totals::default(),
            updated: None,
        }
    }

    fn add(&mut self, metadata: &TableMetadata, entry: &Entry) -> Result<(), KrishivError> {
        let overflow = || internal("the totals of a partition are out of range".to_owned());
        let file = &entry.file;
        let totals = match entry.data.content_type() {
            DataContentType::Data => {
                self.data_bytes = self
                    .data_bytes
                    .checked_add(file.size)
                    .ok_or_else(overflow)?;
                &mut self.data
            }
            DataContentType::PositionDeletes => &mut self.position_deletes,
            DataContentType::EqualityDeletes => &mut self.equality_deletes,
        };
        totals.records = totals
            .records
            .checked_add(file.record_count)
            .ok_or_else(overflow)?;
        totals.files = totals.files.checked_add(1).ok_or_else(overflow)?;
        // The snapshot is gone once it expired; its files then do not count as an update.
        let snapshot = entry.snapshot_id.and_then(|id| metadata.snapshot_by_id(id));
        if let Some(snapshot) = snapshot {
            let time = snapshot.timestamp_ms();
            if self.updated.is_none_or(|(newest, _)| time > newest) {
                self.updated = Some((time, snapshot.snapshot_id()));
                self.spec_id = file.spec_id;
            }
        }
        Ok(())
    }

    fn row(self, partitioned: bool) -> Result<Vec<Value>, KrishivError> {
        let mut row = Vec::new();
        if partitioned {
            row.push(Value::Struct(self.tuple));
            row.push(Value::int(self.spec_id));
        }
        row.extend([
            long(self.data.records)?,
            Value::int(self.data.files),
            long(self.data_bytes)?,
            long(self.position_deletes.records)?,
            Value::int(self.position_deletes.files),
            long(self.equality_deletes.records)?,
            Value::int(self.equality_deletes.files),
        ]);
        match self.updated {
            Some((time, id)) => row.extend([Value::millis(time)?, Value::long(id)]),
            None => row.extend([Value::NULL, Value::NULL]),
        }
        Ok(row)
    }
}

fn optional_field(id: i32, name: &str, r#type: Type) -> NestedFieldRef {
    NestedField::optional(id, name, r#type).into()
}

fn map(key_id: i32, key: PrimitiveType, value_id: i32, value: PrimitiveType) -> Type {
    Type::Map(MapType::new(
        NestedField::map_key_element(key_id, Type::Primitive(key)).into(),
        NestedField::map_value_element(value_id, Type::Primitive(value), true).into(),
    ))
}

fn list(id: i32, element: PrimitiveType) -> Type {
    Type::List(ListType::new(
        NestedField::list_element(id, Type::Primitive(element), true).into(),
    ))
}

fn long(value: u64) -> Result<Value, KrishivError> {
    i64::try_from(value)
        .map(Value::long)
        .map_err(|_| internal(format!("the count {value} in a manifest is out of range")))
}

fn binary(bytes: impl AsRef<[u8]>) -> Value {
    Value::Leaf(ScalarValue::Binary(bytes.as_ref().to_vec()))
}

/// A serialised value of `type`, `None` when the bytes cannot be one.
fn leaf(bytes: &[u8], r#type: &PrimitiveType) -> Option<Value> {
    let value = decode(bytes, &iceberg_type(r#type))?;
    Some(Value::Leaf(match (value, r#type) {
        (ScalarValue::TimestampMicros(micros), PrimitiveType::Timestamp) => {
            ScalarValue::TimestampNtzMicros(micros)
        }
        (value, _) => value,
    }))
}

fn not_from_entries(kind: MetadataTableKind) -> KrishivError {
    internal(format!(
        "the metadata table {} is not made from manifest entries",
        kind.name()
    ))
}

/// What reading `manifest` is taken to hold: its entries' files by the size of the manifest, and the entries the
/// manifest list counts.
fn manifest_charge(manifest: &ManifestFile) -> usize {
    let entries: u64 = [
        manifest.added_files_count,
        manifest.existing_files_count,
        manifest.deleted_files_count,
    ]
    .into_iter()
    .flatten()
    .map(u64::from)
    .sum();
    let entries = usize::try_from(entries).unwrap_or(usize::MAX);
    usize::try_from(manifest.manifest_length)
        .unwrap_or(0)
        .saturating_mul(ENTRY_EXPANSION)
        .saturating_add(entries.saturating_mul(size_of::<Entry>()))
}

/// The estimated memory of a row of `all_manifests`: its values, its path and key metadata, and per partition field
/// four values and the text of two bounds.
fn manifest_row_bytes(manifest: &ManifestFile) -> usize {
    let fields = manifest.partitions.as_deref().unwrap_or_default();
    // The text of a number or a time is longer than its bytes, and that of a binary is base64.
    let bounds = fields
        .iter()
        .flat_map(|field| [&field.lower_bound, &field.upper_bound])
        .flatten()
        .map(|bound| bound.len().saturating_mul(2).saturating_add(32))
        .fold(0, usize::saturating_add);
    (14 + 5 * fields.len())
        .saturating_mul(size_of::<Value>())
        .saturating_add(manifest.manifest_path.len())
        .saturating_add(manifest.key_metadata.as_ref().map_or(0, Vec::len))
        .saturating_add(bounds)
}

fn content_id(content: DataContentType) -> i32 {
    match content {
        DataContentType::Data => 0,
        DataContentType::PositionDeletes => 1,
        DataContentType::EqualityDeletes => 2,
    }
}

pub(super) fn all_manifests_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType as P;
    let summary = Type::Struct(StructType::new(vec![
        required(10, "contains_null", P::Boolean),
        required(11, "contains_nan", P::Boolean),
        optional(12, "lower_bound", P::String),
        optional(13, "upper_bound", P::String),
    ]));
    let summaries = Type::List(ListType::new(
        NestedField::list_element(9, summary, true).into(),
    ));
    schema(vec![
        required(14, "content", P::Int),
        required(1, "path", P::String),
        required(2, "length", P::Long),
        optional(3, "partition_spec_id", P::Int),
        optional(4, "added_snapshot_id", P::Long),
        optional(5, "added_data_files_count", P::Int),
        optional(6, "existing_data_files_count", P::Int),
        optional(7, "deleted_data_files_count", P::Int),
        required(15, "added_delete_files_count", P::Int),
        required(16, "existing_delete_files_count", P::Int),
        required(17, "deleted_delete_files_count", P::Int),
        optional_field(8, "partition_summaries", summaries),
        required(18, "reference_snapshot_id", P::Long),
        optional(19, "key_metadata", P::Binary),
    ])
}

impl IcebergTable {
    /// The rows of a metadata table that is read from manifests, of `snapshot` (the current one when `None`) or, for the
    /// `all_*` tables, of every snapshot in the metadata.
    pub(super) async fn manifest_table(
        &self,
        kind: MetadataTableKind,
        snapshot: Option<i64>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<RecordBatch, KrishivError> {
        if kind == MetadataTableKind::AllManifests {
            return self.all_manifests(pool).await;
        }
        let manifests = self.manifests_of(kind, snapshot).await?;
        let metadata = self.table.metadata();
        let layout = Layout::new(metadata)?;
        let memory = ConsumerHandle::register(Arc::clone(pool), CONSUMER, None);
        let mut held = memory.reservation();
        if kind == MetadataTableKind::Partitions {
            let mut groups = Partitions::new();
            self.each_manifest(&manifests, &memory, &mut held, |entries, _| {
                layout.add_to_partitions(metadata, &entries, &mut groups)
            })
            .await?;
            // The rows and their batch, next to the groups.
            held.grow(held.size()).await?;
            let schema = layout.schema_of(metadata, kind)?;
            return record_batch(&schema, layout.partition_rows(groups)?);
        }
        let mut all = Vec::new();
        self.each_manifest(&manifests, &memory, &mut held, |entries, charged| {
            all.extend(entries);
            Ok(charged)
        })
        .await?;
        self.entry_rows(kind, &layout, &all, pool).await
    }

    /// Reads `manifests` a few at a time and gives the entries of each, in order, to `take` with what they are charged.
    /// `take` answers how much of the memory it keeps, which `held` then pays for. A manifest is only read ahead when
    /// the pool has room for it now.
    async fn each_manifest(
        &self,
        manifests: &[ManifestFile],
        memory: &Arc<ConsumerHandle>,
        held: &mut Reservation,
        mut take: impl FnMut(Vec<Entry>, usize) -> Result<usize, KrishivError> + Send,
    ) -> Result<(), KrishivError> {
        let mut left = manifests.iter().peekable();
        let mut reads = FuturesOrdered::new();
        loop {
            while reads.len() < MANIFEST_CONCURRENCY
                && let Some(&manifest) = left.peek()
            {
                let bytes = manifest_charge(manifest);
                let mut charge = memory.reservation();
                if reads.is_empty() {
                    charge.grow(bytes).await?;
                } else if charge.try_grow(bytes).is_err() {
                    break;
                }
                left.next();
                reads.push_back(async move {
                    let entries = self.manifest_entries(manifest).await?;
                    Ok::<_, KrishivError>((entries, charge))
                });
            }
            let Some((entries, mut charge)) = reads.try_next().await? else {
                return Ok(());
            };
            // More than the manifest list counts, when it has no counts.
            let bytes = entries.len().saturating_mul(size_of::<Entry>());
            charge.grow(bytes.saturating_sub(charge.size())).await?;
            let kept = take(entries, charge.size())?;
            let paid = kept.min(charge.size());
            charge.shrink(paid);
            held.grow(kept).await?;
        }
    }

    /// The manifests whose entries are the rows of `kind`, in the order Java reads them.
    pub(super) async fn manifests_of(
        &self,
        kind: MetadataTableKind,
        snapshot: Option<i64>,
    ) -> Result<Vec<ManifestFile>, KrishivError> {
        use MetadataTableKind as K;
        let all = matches!(
            kind,
            K::AllFiles | K::AllDataFiles | K::AllDeleteFiles | K::AllEntries
        );
        let mut manifests = if all {
            self.reachable_manifests().await?
        } else {
            match self.metadata_snapshot(snapshot) {
                Some(snapshot) => self.manifest_files(snapshot).await?,
                None => Vec::new(),
            }
        };
        match kind {
            K::DataFiles | K::AllDataFiles => {
                manifests.retain(|m| m.content == ManifestContentType::Data);
            }
            K::DeleteFiles | K::AllDeleteFiles | K::PositionDeletes => {
                manifests.retain(|m| m.content == ManifestContentType::Deletes);
            }
            K::Files | K::AllFiles | K::Entries | K::AllEntries | K::Partitions => {}
            other => return Err(not_from_entries(other)),
        }
        Ok(manifests)
    }

    /// The rows of `kind` over `entries`, any part of its manifests' entries; not for `partitions`, whose rows are made
    /// from all of them.
    pub(super) async fn entry_rows(
        &self,
        kind: MetadataTableKind,
        layout: &Layout,
        entries: &[Entry],
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<RecordBatch, KrishivError> {
        use MetadataTableKind as K;
        let metadata = self.table.metadata();
        let schema = layout.schema_of(metadata, kind)?;
        let rows = match kind {
            K::PositionDeletes => {
                return self.position_deletes(layout, entries, &schema, pool).await;
            }
            K::Partitions => return Err(not_from_entries(kind)),
            K::Entries | K::AllEntries => entries
                .iter()
                .map(|entry| layout.entry_row(entry))
                .collect::<Result<_, _>>()?,
            _ => entries
                .iter()
                .filter(|entry| entry.is_live())
                .map(|entry| layout.file_row(entry))
                .collect::<Result<_, _>>()?,
        };
        record_batch(&schema, rows)
    }

    /// The manifests of every snapshot in the metadata, each once.
    async fn reachable_manifests(&self) -> Result<Vec<ManifestFile>, KrishivError> {
        let mut seen = HashSet::new();
        let mut manifests = Vec::new();
        for snapshot in self.table.metadata().snapshots() {
            for manifest in self.manifest_files(snapshot).await? {
                if seen.insert(manifest.manifest_path.clone()) {
                    manifests.push(manifest);
                }
            }
        }
        Ok(manifests)
    }

    async fn all_manifests(&self, pool: &Arc<dyn MemoryPool>) -> Result<RecordBatch, KrishivError> {
        let metadata = self.table.metadata();
        let memory = ConsumerHandle::register(Arc::clone(pool), CONSUMER, None);
        let mut held = memory.reservation();
        let count = |count: Option<u32>| {
            count.map_or(Ok(Value::NULL), |count| {
                i32::try_from(count)
                    .map(Value::int)
                    .map_err(|_| internal(format!("the file count {count} is out of range")))
            })
        };
        let mut rows = Vec::new();
        for snapshot in metadata.snapshots() {
            let manifests = self.manifest_files(snapshot).await?;
            // Twice: the rows, and the batch made of them.
            let bytes = manifests.iter().map(manifest_row_bytes).sum::<usize>();
            held.grow(bytes.saturating_mul(2)).await?;
            for manifest in manifests {
                let counts = [
                    count(manifest.added_files_count)?,
                    count(manifest.existing_files_count)?,
                    count(manifest.deleted_files_count)?,
                ];
                let none = [Value::int(0), Value::int(0), Value::int(0)];
                let (content, data, deletes) = match manifest.content {
                    ManifestContentType::Data => (0, counts, none),
                    ManifestContentType::Deletes => (1, none, counts),
                };
                let mut row = vec![
                    Value::int(content),
                    Value::text(manifest.manifest_path.as_str()),
                    Value::long(manifest.manifest_length),
                    Value::int(manifest.partition_spec_id),
                    Value::long(manifest.added_snapshot_id),
                ];
                row.extend(data);
                row.extend(deletes);
                row.push(Value::List(partition_summaries(metadata, &manifest)?));
                row.push(Value::long(snapshot.snapshot_id()));
                row.push(Value::opt(manifest.key_metadata.as_ref(), binary));
                rows.push(row);
            }
        }
        record_batch(&all_manifests_schema()?, rows)
    }

    pub(super) async fn manifest_entries(
        &self,
        manifest: &ManifestFile,
    ) -> Result<Vec<Entry>, KrishivError> {
        if manifest.key_metadata.is_some() {
            return Err(unsupported("encrypted Iceberg manifests".to_owned()));
        }
        let declared = u64::try_from(manifest.manifest_length)
            .ok()
            .filter(|length| *length > 0);
        let bytes = read_capped(
            self.table.file_io(),
            "manifest",
            &manifest.manifest_path,
            declared,
            self.max_metadata_bytes(),
        )
        .await?;
        let (parsed, _) = parse_avro(&bytes).map_err(from_iceberg)?.into_parts();
        // Java numbers the rows of a data manifest's live files that carry no first row id of their own.
        let mut next_row = manifest
            .first_row_id
            .map(i64::try_from)
            .transpose()
            .map_err(|_| internal("a manifest's first row id is out of range".to_owned()))?;
        parsed
            .iter()
            .map(|entry| {
                let status = entry.status();
                let inherits = status == ManifestStatus::Added || manifest.sequence_number == 0;
                let inherited = inherits.then_some(manifest.sequence_number);
                let data = entry.data_file().clone();
                let mut file = content_file(&data, manifest.partition_spec_id);
                if manifest.content == ManifestContentType::Data
                    && status != ManifestStatus::Deleted
                    && file.first_row_id.is_none()
                    && let Some(first) = next_row
                {
                    file.first_row_id = Some(first);
                    next_row = i64::try_from(file.record_count)
                        .ok()
                        .and_then(|rows| first.checked_add(rows));
                    if next_row.is_none() {
                        return Err(internal("a file's row ids are out of range".to_owned()));
                    }
                }
                Ok(Entry {
                    status,
                    snapshot_id: entry.snapshot_id().or(Some(manifest.added_snapshot_id)),
                    sequence_number: entry.sequence_number().or(inherited),
                    file_sequence_number: entry.file_sequence_number.or(inherited),
                    data,
                    file,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::FieldSummary;

    use super::super::metadata_tables::manifest_row;
    use super::*;

    fn ids(names: &[(&str, bool)], last_id: i32) -> Vec<(String, i32)> {
        let mut next = last_id + 1;
        let names = names.iter().map(|(n, p)| ((*n).to_owned(), *p)).collect();
        let mut out = Vec::new();
        for (name, primitive) in java_map_order(names) {
            if primitive {
                out.push((name, next));
                next += 7;
            }
        }
        out.push(("readable_metrics".to_owned(), next));
        out
    }

    /// The ids of `types` in the Spark 4.1.0 / Iceberg 1.12.0 golden run.
    #[test]
    fn metric_ids_follow_javas_hash_map() {
        let names = [
            ("id", true),
            ("b", true),
            ("i", true),
            ("f", true),
            ("d", true),
            ("m", true),
            ("dt", true),
            ("ts", true),
            ("tn", true),
            ("s", true),
            ("bin", true),
            ("n.x", true),
            ("n.a.b", true),
            ("n.a", false),
            ("n", false),
            ("arr.element", true),
            ("arr", false),
            ("mp.key", true),
            ("mp.value", true),
            ("mp", false),
        ];
        let expected = [
            ("arr.element", 146),
            ("b", 153),
            ("mp.value", 160),
            ("d", 167),
            ("f", 174),
            ("bin", 181),
            ("i", 188),
            ("m", 195),
            ("dt", 202),
            ("n.a.b", 209),
            ("s", 216),
            ("mp.key", 223),
            ("n.x", 230),
            ("tn", 237),
            ("id", 244),
            ("ts", 251),
            ("readable_metrics", 258),
        ];
        let expected: Vec<_> = expected.map(|(n, i)| (n.to_owned(), i)).to_vec();
        assert_eq!(ids(&names, 145), expected);
    }

    /// The bounds and the key metadata a row keeps are charged with it.
    #[test]
    fn a_manifest_row_is_charged_for_its_long_values() {
        const LONG: usize = 1 << 20;
        let mut manifest = manifest();
        let before = manifest_row_bytes(&manifest);
        let long = vec![b'a'; LONG];
        manifest.key_metadata = Some(long.clone());
        manifest.partitions = Some(vec![FieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: Some(long.clone().into()),
            upper_bound: Some(long.into()),
        }]);
        // A binary bound is kept as base64.
        assert!(manifest_row_bytes(&manifest) - before >= LONG + 2 * LONG.div_ceil(3) * 4);
    }

    /// Errors about a manifest leave out its path: they are raised before the path is checked.
    #[test]
    fn a_manifests_path_is_in_no_error() {
        let oracle = super::super::metadata_tables_tests::open("part");
        let metadata = oracle.table.table.metadata();
        let summary = FieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: None,
            upper_bound: None,
        };
        let no_count = manifest();
        let mut no_spec = manifest();
        no_spec.partition_spec_id = 99;
        no_spec.partitions = Some(vec![summary.clone()]);
        let mut summaries = manifest();
        summaries.partitions = Some(vec![summary; 9]);
        for (e, says) in [
            (manifest_row(metadata, &no_count), "added file count"),
            (partition_summaries(metadata, &no_spec), "partition spec 99"),
            (
                partition_summaries(metadata, &summaries),
                "9 partition summaries",
            ),
        ] {
            let e = e.unwrap_err().to_string();
            assert!(e.contains(says) && !e.contains("secret"), "{e}");
        }
    }

    fn manifest() -> ManifestFile {
        ManifestFile {
            manifest_path: "s3://secret/m.avro".to_owned(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 7,
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    #[test]
    fn metric_ids_of_a_small_table() {
        let names = [("id", true), ("region", true), ("w", true), ("extra", true)];
        let expected = [
            ("w", 1002),
            ("extra", 1009),
            ("id", 1016),
            ("region", 1023),
            ("readable_metrics", 1030),
        ];
        let expected: Vec<_> = expected.map(|(n, i)| (n.to_owned(), i)).to_vec();
        assert_eq!(ids(&names, 1001), expected);
    }
}
