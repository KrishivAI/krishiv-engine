// SPDX-License-Identifier: Apache-2.0
//! Iceberg's metadata tables (`db.t.snapshots`, `db.t.files`, ...) as Java Iceberg 1.12.0 serves them to Spark:
//! names, schemas with Iceberg's field ids, and rows (design `0.4-iceberg-branches-tags.md` §6).
//!
//! A table is its [`MetadataTableKind`], an Iceberg schema and rows of [`Value`] trees; [`record_batch`] is the one
//! place that makes Arrow of them. `snapshots`, `history`, `refs` and `metadata_log_entries` read the table's
//! metadata only; `manifests` reads the manifest list of one snapshot.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::BooleanBuilder;
use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, ListArray, MapArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as ArrowType, Field, TimeUnit};
use iceberg::spec::{
    Datum, ListType, Literal, ManifestContentType, ManifestFile, MapType, NestedField,
    NestedFieldRef, PartitionSpec, PrimitiveType, Schema, Snapshot, SnapshotRetention, StructType,
    TableMetadata, Type,
};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_io::ScalarValue;
use krishiv_memory::MemoryPool;

use super::data_file::java_human_string;
use super::metadata_files::{Layout, all_manifests_schema};
use super::scan::{read_manifest_files, snapshot_refs};
use super::storage::from_iceberg;
use super::table::IcebergTable;
use super::types::arrow_schema;

pub(super) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

pub(super) fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// The metadata tables of an Iceberg table (Java's `MetadataTableType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MetadataTableKind {
    /// Manifest entries of a snapshot, removed files included.
    Entries,
    /// The live data and delete files of a snapshot.
    Files,
    /// The live data files of a snapshot.
    DataFiles,
    /// The live delete files of a snapshot.
    DeleteFiles,
    /// The snapshots `main` has been at.
    History,
    /// The metadata files the table has had.
    MetadataLogEntries,
    /// The snapshots of the table.
    Snapshots,
    /// Branches and tags.
    Refs,
    /// The manifests of a snapshot.
    Manifests,
    /// The partitions of a snapshot with their counts.
    Partitions,
    /// `DataFiles` of every snapshot.
    AllDataFiles,
    /// `DeleteFiles` of every snapshot.
    AllDeleteFiles,
    /// `Files` of every snapshot.
    AllFiles,
    /// `Manifests` of every snapshot.
    AllManifests,
    /// `Entries` of every snapshot.
    AllEntries,
    /// The rows of the position delete files of a snapshot.
    PositionDeletes,
}

impl MetadataTableKind {
    /// Every kind, in Java's order.
    pub const ALL: [Self; 16] = [
        Self::Entries,
        Self::Files,
        Self::DataFiles,
        Self::DeleteFiles,
        Self::History,
        Self::MetadataLogEntries,
        Self::Snapshots,
        Self::Refs,
        Self::Manifests,
        Self::Partitions,
        Self::AllDataFiles,
        Self::AllDeleteFiles,
        Self::AllFiles,
        Self::AllManifests,
        Self::AllEntries,
        Self::PositionDeletes,
    ];

    /// The kind named `name`, whatever its case (Java's `MetadataTableType.from`).
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.name().eq_ignore_ascii_case(name))
    }

    /// The name in SQL, in lower case.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Entries => "entries",
            Self::Files => "files",
            Self::DataFiles => "data_files",
            Self::DeleteFiles => "delete_files",
            Self::History => "history",
            Self::MetadataLogEntries => "metadata_log_entries",
            Self::Snapshots => "snapshots",
            Self::Refs => "refs",
            Self::Manifests => "manifests",
            Self::Partitions => "partitions",
            Self::AllDataFiles => "all_data_files",
            Self::AllDeleteFiles => "all_delete_files",
            Self::AllFiles => "all_files",
            Self::AllManifests => "all_manifests",
            Self::AllEntries => "all_entries",
            Self::PositionDeletes => "position_deletes",
        }
    }

    /// Whether the table is read at one snapshot, so that `VERSION AS OF` and `TIMESTAMP AS OF` apply.
    #[must_use]
    pub const fn time_travels(self) -> bool {
        matches!(
            self,
            Self::Entries
                | Self::Files
                | Self::DataFiles
                | Self::DeleteFiles
                | Self::Manifests
                | Self::Partitions
                | Self::PositionDeletes
        )
    }
}

/// One value of a metadata table's row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    /// A primitive value, or null of any type (nested types too).
    Leaf(ScalarValue),
    /// The fields of a struct, in the schema's order.
    Struct(Vec<Value>),
    /// The elements of a list.
    List(Vec<Value>),
    /// The entries of a map.
    Map(Vec<(Value, Value)>),
}

impl Value {
    pub(crate) const NULL: Self = Self::Leaf(ScalarValue::Null);

    fn is_null(&self) -> bool {
        matches!(self, Self::Leaf(ScalarValue::Null))
    }

    pub(crate) fn text(value: impl Into<String>) -> Self {
        Self::Leaf(ScalarValue::Utf8(value.into()))
    }

    pub(crate) fn int(value: i32) -> Self {
        Self::Leaf(ScalarValue::Int32(value))
    }

    pub(crate) fn long(value: i64) -> Self {
        Self::Leaf(ScalarValue::Int64(value))
    }

    pub(crate) fn bool(value: bool) -> Self {
        Self::Leaf(ScalarValue::Boolean(value))
    }

    pub(crate) fn opt<T>(value: Option<T>, some: impl FnOnce(T) -> Self) -> Self {
        value.map_or(Self::NULL, some)
    }

    /// A timestamp from the milliseconds of Iceberg's metadata.
    pub(super) fn millis(value: i64) -> Result<Self, KrishivError> {
        value
            .checked_mul(1000)
            .map(|micros| Self::Leaf(ScalarValue::TimestampMicros(micros)))
            .ok_or_else(|| internal(format!("timestamp {value} ms is out of range")))
    }
}

/// The rows of one metadata table as a batch of `schema`'s Arrow form.
///
/// # Errors
/// An internal error when a row does not fit the schema.
pub(crate) fn record_batch(
    schema: &Schema,
    rows: Vec<Vec<Value>>,
) -> Result<RecordBatch, KrishivError> {
    let arrow = arrow_schema(schema)?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let columns = transpose(arrow.fields().len(), rows)?
        .into_iter()
        .zip(arrow.fields())
        .map(|(values, field)| column(field, values))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(arrow, columns, &options)
        .map_err(|e| internal(format!("metadata table rows: {e}")))
}

fn transpose(width: usize, rows: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>, KrishivError> {
    let mut columns: Vec<Vec<Value>> = (0..width).map(|_| Vec::with_capacity(rows.len())).collect();
    for row in rows {
        if row.len() != width {
            return Err(internal(format!(
                "a metadata table row has {} values for {width} columns",
                row.len()
            )));
        }
        for (column, value) in columns.iter_mut().zip(row) {
            column.push(value);
        }
    }
    Ok(columns)
}

fn mismatch(field: &Field) -> KrishivError {
    internal(format!(
        "metadata table column {}: a value is not of type {}",
        field.name(),
        field.data_type()
    ))
}

/// The leaves of a column as `T`, null for null.
fn leaves<T>(
    field: &Field,
    values: Vec<Value>,
    pick: impl Fn(ScalarValue) -> Option<T>,
) -> Result<Vec<Option<T>>, KrishivError> {
    values
        .into_iter()
        .map(|value| match value {
            Value::Leaf(ScalarValue::Null) => Ok(None),
            Value::Leaf(leaf) => pick(leaf).map(Some).ok_or_else(|| mismatch(field)),
            _ => Err(mismatch(field)),
        })
        .collect()
}

/// The offsets of lists of `lengths`; an error past `i32::MAX` elements.
fn offsets(field: &Field, lengths: &[usize]) -> Result<OffsetBuffer<i32>, KrishivError> {
    let total: usize = lengths.iter().sum();
    i32::try_from(total).map_err(|_| {
        internal(format!(
            "metadata table column {} is too large",
            field.name()
        ))
    })?;
    Ok(OffsetBuffer::from_lengths(lengths.iter().copied()))
}

fn column(field: &Field, values: Vec<Value>) -> Result<ArrayRef, KrishivError> {
    use ScalarValue as S;
    let arrow = |e: arrow_schema::ArrowError| {
        internal(format!("metadata table column {}: {e}", field.name()))
    };
    let target = field.data_type();
    Ok(match target {
        ArrowType::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(values.len());
            for value in leaves(field, values, |v| match v {
                S::Boolean(b) => Some(b),
                _ => None,
            })? {
                builder.append_option(value);
            }
            Arc::new(builder.finish())
        }
        ArrowType::Int32 => Arc::new(Int32Array::from(leaves(field, values, |v| match v {
            S::Int32(i) => Some(i),
            _ => None,
        })?)),
        ArrowType::Int64 => Arc::new(Int64Array::from(leaves(field, values, |v| match v {
            S::Int64(i) => Some(i),
            S::Int32(i) => Some(i64::from(i)),
            _ => None,
        })?)),
        ArrowType::Float32 => Arc::new(Float32Array::from(leaves(field, values, |v| match v {
            S::Float32(f) => Some(f),
            _ => None,
        })?)),
        ArrowType::Float64 => Arc::new(Float64Array::from(leaves(field, values, |v| match v {
            S::Float64(f) => Some(f),
            S::Float32(f) => Some(f64::from(f)),
            _ => None,
        })?)),
        ArrowType::Date32 => Arc::new(Date32Array::from(leaves(field, values, |v| match v {
            S::Date32(d) => Some(d),
            _ => None,
        })?)),
        ArrowType::Timestamp(TimeUnit::Microsecond, zone) => {
            let micros = leaves(field, values, |v| match v {
                S::TimestampMicros(t) | S::TimestampNtzMicros(t) => Some(t),
                _ => None,
            })?;
            Arc::new(TimestampMicrosecondArray::from(micros).with_timezone_opt(zone.clone()))
        }
        ArrowType::Decimal32(precision, scale)
        | ArrowType::Decimal64(precision, scale)
        | ArrowType::Decimal128(precision, scale) => {
            let unscaled = leaves(field, values, |v| match v {
                S::Decimal128 {
                    unscaled, scale: s, ..
                } if s == *scale => Some(unscaled),
                _ => None,
            })?;
            let wide = Decimal128Array::from(unscaled)
                .with_precision_and_scale(*precision, *scale)
                .map_err(arrow)?;
            arrow_cast::cast(&wide, target).map_err(arrow)?
        }
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => {
            let texts = StringArray::from(leaves(field, values, |v| match v {
                S::Utf8(s) => Some(s),
                _ => None,
            })?);
            arrow_cast::cast(&texts, target).map_err(arrow)?
        }
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => {
            let bytes = leaves(field, values, |v| match v {
                S::Binary(b) => Some(b),
                _ => None,
            })?;
            let array: BinaryArray = bytes.iter().map(Option::as_deref).collect();
            arrow_cast::cast(&array, target).map_err(arrow)?
        }
        ArrowType::Struct(fields) => {
            let nulls: NullBuffer = values.iter().map(|v| !v.is_null()).collect();
            let rows = values
                .into_iter()
                .map(|value| match value {
                    Value::Struct(parts) => Ok(parts),
                    value if value.is_null() => Ok(vec![Value::NULL; fields.len()]),
                    _ => Err(mismatch(field)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let length = rows.len();
            // A required field under a null struct holds nulls: Arrow checks children against the parent's nulls.
            let children = transpose(fields.len(), rows)?
                .into_iter()
                .zip(fields)
                .map(|(values, field)| column(field, values))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                StructArray::try_new_with_length(fields.clone(), children, Some(nulls), length)
                    .map_err(arrow)?,
            )
        }
        ArrowType::List(element) => {
            let nulls: NullBuffer = values.iter().map(|v| !v.is_null()).collect();
            let mut lengths = Vec::with_capacity(values.len());
            let mut elements = Vec::new();
            for value in values {
                match value {
                    Value::List(items) => {
                        lengths.push(items.len());
                        elements.extend(items);
                    }
                    value if value.is_null() => lengths.push(0),
                    _ => return Err(mismatch(field)),
                }
            }
            let offsets = offsets(field, &lengths)?;
            let child = column(element, elements)?;
            Arc::new(
                ListArray::try_new(Arc::clone(element), offsets, child, Some(nulls))
                    .map_err(arrow)?,
            )
        }
        ArrowType::Map(entries, sorted) => {
            let ArrowType::Struct(pair) = entries.data_type() else {
                return Err(mismatch(field));
            };
            let nulls: NullBuffer = values.iter().map(|v| !v.is_null()).collect();
            let mut lengths = Vec::with_capacity(values.len());
            let mut rows = Vec::new();
            for value in values {
                match value {
                    Value::Map(items) => {
                        lengths.push(items.len());
                        rows.extend(items.into_iter().map(|(key, value)| vec![key, value]));
                    }
                    value if value.is_null() => lengths.push(0),
                    _ => return Err(mismatch(field)),
                }
            }
            let offsets = offsets(field, &lengths)?;
            let length = rows.len();
            let children = transpose(pair.len(), rows)?
                .into_iter()
                .zip(pair)
                .map(|(values, field)| column(field, values))
                .collect::<Result<Vec<_>, _>>()?;
            let child = StructArray::try_new_with_length(pair.clone(), children, None, length)
                .map_err(arrow)?;
            Arc::new(
                MapArray::try_new(Arc::clone(entries), offsets, child, Some(nulls), *sorted)
                    .map_err(arrow)?,
            )
        }
        // A partition or metric of an `unknown` column: null in every file.
        ArrowType::Null if values.iter().all(Value::is_null) => {
            arrow_array::new_null_array(&ArrowType::Null, values.len())
        }
        other => {
            return Err(unsupported(format!(
                "Iceberg metadata table column {} of type {other}",
                field.name()
            )));
        }
    })
}

pub(super) fn required(id: i32, name: &str, r#type: PrimitiveType) -> NestedFieldRef {
    NestedField::required(id, name, Type::Primitive(r#type)).into()
}

pub(super) fn optional(id: i32, name: &str, r#type: PrimitiveType) -> NestedFieldRef {
    NestedField::optional(id, name, Type::Primitive(r#type)).into()
}

pub(super) fn schema(fields: Vec<NestedFieldRef>) -> Result<Schema, KrishivError> {
    Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(from_iceberg)
}

fn snapshots_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType::{Long, String, Timestamptz};
    let summary = MapType::required(7, Type::Primitive(String), 8, Type::Primitive(String));
    schema(vec![
        required(1, "committed_at", Timestamptz),
        required(2, "snapshot_id", Long),
        optional(3, "parent_id", Long),
        optional(4, "operation", String),
        optional(5, "manifest_list", String),
        NestedField::optional(6, "summary", Type::Map(summary)).into(),
    ])
}

fn history_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType::{Boolean, Long, Timestamptz};
    schema(vec![
        required(1, "made_current_at", Timestamptz),
        required(2, "snapshot_id", Long),
        optional(3, "parent_id", Long),
        required(4, "is_current_ancestor", Boolean),
    ])
}

fn refs_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType::{Int, Long, String};
    schema(vec![
        required(1, "name", String),
        required(2, "type", String),
        required(3, "snapshot_id", Long),
        optional(4, "max_reference_age_in_ms", Long),
        optional(5, "min_snapshots_to_keep", Int),
        optional(6, "max_snapshot_age_in_ms", Long),
    ])
}

fn metadata_log_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType::{Int, Long, String, Timestamptz};
    schema(vec![
        required(1, "timestamp", Timestamptz),
        required(2, "file", String),
        optional(3, "latest_snapshot_id", Long),
        optional(4, "latest_schema_id", Int),
        optional(5, "latest_sequence_number", Long),
    ])
}

fn manifests_schema() -> Result<Schema, KrishivError> {
    use PrimitiveType::{Boolean, Int, Long, String};
    let summary = StructType::new(vec![
        required(10, "contains_null", Boolean),
        optional(11, "contains_nan", Boolean),
        optional(12, "lower_bound", String),
        optional(13, "upper_bound", String),
    ]);
    let summaries = ListType::new(NestedField::list_element(9, Type::Struct(summary), true).into());
    schema(vec![
        required(14, "content", Int),
        required(1, "path", String),
        required(2, "length", Long),
        required(3, "partition_spec_id", Int),
        required(4, "added_snapshot_id", Long),
        required(5, "added_data_files_count", Int),
        required(6, "existing_data_files_count", Int),
        required(7, "deleted_data_files_count", Int),
        required(15, "added_delete_files_count", Int),
        required(16, "existing_delete_files_count", Int),
        required(17, "deleted_delete_files_count", Int),
        NestedField::required(8, "partition_summaries", Type::List(summaries)).into(),
    ])
}

/// `snapshots`, oldest first. iceberg-rust keeps the snapshots in a hash map: the order is by sequence number and
/// commit time, which is the order Java's list of a table without cherry-picks has.
fn snapshot_rows(metadata: &TableMetadata) -> Result<Vec<Vec<Value>>, KrishivError> {
    let mut snapshots: Vec<_> = metadata.snapshots().collect();
    snapshots.sort_by_key(|s| (s.sequence_number(), s.timestamp_ms(), s.snapshot_id()));
    snapshots
        .into_iter()
        .map(|snapshot| {
            let summary = snapshot.summary();
            let mut properties: Vec<_> = summary.additional_properties.iter().collect();
            properties.sort();
            Ok(vec![
                Value::millis(snapshot.timestamp_ms())?,
                Value::long(snapshot.snapshot_id()),
                Value::opt(snapshot.parent_snapshot_id(), Value::long),
                Value::text(summary.operation.as_str()),
                Value::text(snapshot.manifest_list()),
                Value::Map(
                    properties
                        .into_iter()
                        .map(|(key, value)| (Value::text(key), Value::text(value)))
                        .collect(),
                ),
            ])
        })
        .collect()
}

/// The current snapshot and its ancestors that the metadata still has.
fn current_ancestors(metadata: &TableMetadata) -> HashSet<i64> {
    let mut ancestors = HashSet::new();
    let mut next = metadata.current_snapshot();
    while let Some(snapshot) = next {
        // A parent cycle in a damaged file ends the walk.
        if !ancestors.insert(snapshot.snapshot_id()) {
            break;
        }
        next = snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id));
    }
    ancestors
}

fn history_rows(metadata: &TableMetadata) -> Result<Vec<Vec<Value>>, KrishivError> {
    let ancestors = current_ancestors(metadata);
    metadata
        .history()
        .iter()
        .map(|entry| {
            let parent = metadata
                .snapshot_by_id(entry.snapshot_id)
                .and_then(|snapshot| snapshot.parent_snapshot_id());
            Ok(vec![
                Value::millis(entry.timestamp_ms)?,
                Value::long(entry.snapshot_id),
                Value::opt(parent, Value::long),
                Value::bool(ancestors.contains(&entry.snapshot_id)),
            ])
        })
        .collect()
}

/// `refs` by name. A v1 table has no `refs` in its file: `main` is its current snapshot.
fn ref_rows(metadata: &TableMetadata) -> Result<Vec<Vec<Value>>, KrishivError> {
    let mut refs: Vec<_> = snapshot_refs(metadata)?.into_iter().collect();
    refs.sort_by(|a, b| a.0.cmp(&b.0));
    let mut rows: Vec<(String, Vec<Value>)> = refs
        .into_iter()
        .map(|(name, reference)| {
            let (kind, max_ref_age, min_snapshots, max_snapshot_age) = match reference.retention {
                SnapshotRetention::Branch {
                    min_snapshots_to_keep,
                    max_snapshot_age_ms,
                    max_ref_age_ms,
                } => (
                    "BRANCH",
                    max_ref_age_ms,
                    min_snapshots_to_keep,
                    max_snapshot_age_ms,
                ),
                SnapshotRetention::Tag { max_ref_age_ms } => ("TAG", max_ref_age_ms, None, None),
            };
            let row = vec![
                Value::text(name.as_str()),
                Value::text(kind),
                Value::long(reference.snapshot_id),
                Value::opt(max_ref_age, Value::long),
                Value::opt(min_snapshots, Value::int),
                Value::opt(max_snapshot_age, Value::long),
            ];
            (name, row)
        })
        .collect();
    if let Some(current) = metadata.current_snapshot_id()
        && let Err(at) = rows.binary_search_by(|(name, _)| name.as_str().cmp("main"))
    {
        let row = vec![
            Value::text("main"),
            Value::text("BRANCH"),
            Value::long(current),
            Value::NULL,
            Value::NULL,
            Value::NULL,
        ];
        rows.insert(at, ("main".to_owned(), row));
    }
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

/// `metadata_log_entries`: the earlier metadata files and the current one, each with the snapshot that was current
/// at its time (Java's `SnapshotUtil.nullableSnapshotIdAsOfTime`).
fn metadata_log_rows(
    metadata: &TableMetadata,
    location: &str,
) -> Result<Vec<Vec<Value>>, KrishivError> {
    metadata
        .metadata_log()
        .iter()
        .map(|entry| (entry.timestamp_ms, entry.metadata_file.as_str()))
        .chain(std::iter::once((metadata.last_updated_ms(), location)))
        .map(|(timestamp, file)| {
            let latest = metadata
                .history()
                .iter()
                .rfind(|entry| entry.timestamp_ms <= timestamp)
                .map(|entry| entry.snapshot_id);
            let snapshot = latest.and_then(|id| metadata.snapshot_by_id(id));
            Ok(vec![
                Value::millis(timestamp)?,
                Value::text(file),
                Value::opt(latest, Value::long),
                Value::opt(snapshot.and_then(|s| s.schema_id()), Value::int),
                Value::opt(snapshot.map(|s| s.sequence_number()), Value::long),
            ])
        })
        .collect()
}

/// The primitive result types of a spec's fields, `None` for a source column that is gone from every schema.
pub(super) fn partition_types(metadata: &TableMetadata, spec: &PartitionSpec) -> Vec<Option<Type>> {
    spec.fields()
        .iter()
        .map(|field| {
            let source = metadata
                .current_schema()
                .field_by_id(field.source_id)
                .or_else(|| {
                    metadata
                        .schemas_iter()
                        .find_map(|schema| schema.field_by_id(field.source_id))
                })?;
            field
                .transform
                .result_type(&source.field_type)
                .ok()
                .filter(Type::is_primitive)
        })
        .collect()
}

/// A manifest in an error. Its path is not in it: a reader confined to other locations may not learn it.
fn named(manifest: &ManifestFile) -> String {
    format!("a manifest of snapshot {}", manifest.added_snapshot_id)
}

pub(super) fn manifest_row(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
) -> Result<Vec<Value>, KrishivError> {
    let count = |count: Option<u32>, what: &str| {
        let count = count.ok_or_else(|| {
            unsupported(format!(
                "the manifests table over {}, whose list does not give the {what} file count",
                named(manifest)
            ))
        })?;
        i32::try_from(count)
            .map(Value::int)
            .map_err(|_| internal(format!("{what} file count {count} is out of range")))
    };
    let counts = [
        count(manifest.added_files_count, "added")?,
        count(manifest.existing_files_count, "existing")?,
        count(manifest.deleted_files_count, "deleted")?,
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
    row.push(Value::List(partition_summaries(metadata, manifest)?));
    Ok(row)
}

pub(super) fn partition_summaries(
    metadata: &TableMetadata,
    manifest: &ManifestFile,
) -> Result<Vec<Value>, KrishivError> {
    let summaries = manifest.partitions.as_deref().unwrap_or_default();
    if summaries.is_empty() {
        return Ok(Vec::new());
    }
    let spec = metadata
        .partition_spec_by_id(manifest.partition_spec_id)
        .ok_or_else(|| {
            internal(format!(
                "{} names partition spec {}, which the table does not have",
                named(manifest),
                manifest.partition_spec_id
            ))
        })?;
    if spec.fields().len() != summaries.len() {
        return Err(internal(format!(
            "{} has {} partition summaries for {} partition fields",
            named(manifest),
            summaries.len(),
            spec.fields().len()
        )));
    }
    let types = partition_types(metadata, spec);
    summaries
        .iter()
        .zip(spec.fields())
        .zip(types)
        .map(|((summary, field), result)| {
            let bound = |bytes: Option<&[u8]>| -> Result<Value, KrishivError> {
                let Some(bytes) = bytes else {
                    return Ok(Value::NULL);
                };
                let Some(Type::Primitive(primitive)) = &result else {
                    return Err(unsupported(format!(
                        "the manifests table over partition field {}, whose source column was dropped",
                        field.name
                    )));
                };
                let datum = Datum::try_from_bytes(bytes, primitive.clone()).map_err(from_iceberg)?;
                let literal = Literal::Primitive(datum.literal().clone());
                Ok(Value::text(java_human_string(
                    field.transform,
                    &Type::Primitive(primitive.clone()),
                    &literal,
                )))
            };
            Ok(Value::Struct(vec![
                Value::bool(summary.contains_null),
                Value::opt(summary.contains_nan, Value::bool),
                bound(summary.lower_bound.as_ref().map(AsRef::as_ref))?,
                bound(summary.upper_bound.as_ref().map(AsRef::as_ref))?,
            ]))
        })
        .collect()
}

/// The Iceberg schema of the metadata table `kind`.
pub(super) fn metadata_schema(
    metadata: &TableMetadata,
    kind: MetadataTableKind,
) -> Result<Schema, KrishivError> {
    match kind {
        MetadataTableKind::Snapshots => snapshots_schema(),
        MetadataTableKind::History => history_schema(),
        MetadataTableKind::Refs => refs_schema(),
        MetadataTableKind::MetadataLogEntries => metadata_log_schema(),
        MetadataTableKind::Manifests => manifests_schema(),
        MetadataTableKind::AllManifests => all_manifests_schema(),
        other => Layout::new(metadata)?.schema_of(metadata, other),
    }
}

impl IcebergTable {
    /// The rows of the metadata table `kind`: at `snapshot`, or the current snapshot, for a kind that
    /// [time travels](MetadataTableKind::time_travels). A `snapshot` the metadata does not have gives no rows,
    /// as Spark 4.1 answers; 4.0 and 3.5 fail, which is the caller's to raise. The other kinds ignore
    /// `snapshot` and give every row, as Spark does for `history`, `metadata_log_entries`, `snapshots` and
    /// `refs`; Spark refuses it for the `all_*` kinds, which is the caller's to raise too.
    ///
    /// # Errors
    /// The errors of reading the metadata and the manifests.
    pub async fn metadata_table(
        &self,
        kind: MetadataTableKind,
        snapshot: Option<i64>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<RecordBatch, KrishivError> {
        let metadata = self.table.metadata();
        match kind {
            MetadataTableKind::Snapshots => {
                record_batch(&snapshots_schema()?, snapshot_rows(metadata)?)
            }
            MetadataTableKind::History => record_batch(&history_schema()?, history_rows(metadata)?),
            MetadataTableKind::Refs => record_batch(&refs_schema()?, ref_rows(metadata)?),
            MetadataTableKind::MetadataLogEntries => {
                let location = self.table.metadata_location().ok_or_else(|| {
                    internal("the table was loaded without its metadata location".to_owned())
                })?;
                record_batch(
                    &metadata_log_schema()?,
                    metadata_log_rows(metadata, location)?,
                )
            }
            MetadataTableKind::Manifests => {
                let manifests = match self.metadata_snapshot(snapshot) {
                    Some(snapshot) => self.manifest_files(snapshot).await?,
                    None => Vec::new(),
                };
                let rows = manifests
                    .iter()
                    .map(|manifest| manifest_row(metadata, manifest))
                    .collect::<Result<Vec<_>, _>>()?;
                record_batch(&manifests_schema()?, rows)
            }
            other => self.manifest_table(other, snapshot, pool).await,
        }
    }

    /// The snapshot `id` of the metadata, the current one when `None`; `None` when the metadata has no such
    /// snapshot or the table is empty.
    pub(super) fn metadata_snapshot(&self, id: Option<i64>) -> Option<&Snapshot> {
        let metadata = self.table.metadata();
        match id {
            Some(id) => metadata.snapshot_by_id(id),
            None => metadata.current_snapshot(),
        }
        .map(AsRef::as_ref)
    }

    pub(super) async fn manifest_files(
        &self,
        snapshot: &Snapshot,
    ) -> Result<Vec<ManifestFile>, KrishivError> {
        // A list without its version in the header: only a v1 snapshot has sequence number 0.
        let version = if snapshot.sequence_number() == 0 {
            1
        } else {
            2
        };
        read_manifest_files(
            self.table.file_io(),
            snapshot.manifest_list(),
            version,
            self.max_metadata_bytes(),
        )
        .await
    }
}

#[cfg(test)]
mod column_tests {
    use super::*;

    #[test]
    fn a_narrow_decimal_column_keeps_its_width() {
        for target in [
            ArrowType::Decimal32(7, 2),
            ArrowType::Decimal64(12, 2),
            ArrowType::Decimal128(20, 2),
        ] {
            let values = vec![
                Value::Leaf(ScalarValue::Decimal128 {
                    unscaled: 125,
                    precision: 7,
                    scale: 2,
                }),
                Value::Leaf(ScalarValue::Null),
            ];
            let out = column(&Field::new("d", target.clone(), true), values).unwrap();
            assert_eq!(out.data_type(), &target);
            assert_eq!(out.null_count(), 1);
        }
    }
}
