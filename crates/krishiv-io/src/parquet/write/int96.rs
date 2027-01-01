// SPDX-License-Identifier: Apache-2.0
//! `INT96` timestamps as Spark writes them (`outputTimestampType=INT96`).
//!
//! A value is 12 bytes: the nanoseconds of the day (little-endian `i64`),
//! then the Julian day (little-endian `i32`). arrow-rs writes no Arrow type
//! as `INT96`, but a `FIXED_LEN_BYTE_ARRAY(12)` column has the same pages
//! (plain values and dictionaries alike hold the 12 bytes as they are). So
//! the encoder hands arrow-rs `FixedSizeBinary(12)` columns, marked in their
//! fields' metadata ([`MARK`]), and [`finish`] rewrites the footer: marked
//! leaves become `INT96` without an annotation, as in Spark's files.
//!
//! `INT96` has no defined order, so a marked chunk states its null count
//! only, and has no column index.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, PrimitiveArray};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, TimeUnit};
use parquet::arrow::add_encoded_arrow_schema_to_metadata;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, ParquetMetaDataWriter, RowGroupMetaData,
};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::statistics::Statistics;
use parquet::schema::types::{ColumnDescPtr, SchemaDescriptor, Type, TypePtr};

use crate::error::{FormatError, FormatResult};

/// The metadata key of a field whose `FixedSizeBinary(12)` values are
/// `INT96` timestamps; its value is the time zone of the Arrow type.
const MARK: &str = "krishiv.int96";

/// The Julian day of 1970-01-01.
const EPOCH_JULIAN_DAY: i64 = 2_440_588;

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The bytes of one value.
const WIDTH: i32 = 12;

/// The bytes after a footer: its length and `PAR1`.
const FOOTER_TAIL: usize = 8;

fn failed(e: &impl ToString) -> FormatError {
    FormatError::WriteFailed(e.to_string())
}

/// One timestamp in microseconds as Spark's `INT96`.
fn encode(micros: i64) -> FormatResult<[u8; 12]> {
    let nanos = micros.rem_euclid(MICROS_PER_DAY) * 1_000;
    // At most 106,751,991 days from the epoch, so the day always fits.
    let day = i32::try_from(micros.div_euclid(MICROS_PER_DAY) + EPOCH_JULIAN_DAY)
        .map_err(|e| failed(&e))?;
    let mut out = [0; 12];
    out[..8].copy_from_slice(&nanos.to_le_bytes());
    out[8..].copy_from_slice(&day.to_le_bytes());
    Ok(out)
}

/// Timestamps in microseconds as `INT96` values, nulls kept.
pub(super) fn to_int96(a: &PrimitiveArray<TimestampMicrosecondType>) -> FormatResult<ArrayRef> {
    let mut bytes = Vec::with_capacity(a.len() * 12);
    for v in a.values() {
        bytes.extend_from_slice(&encode(*v)?);
    }
    FixedSizeBinaryArray::try_new(WIDTH, bytes.into(), a.nulls().cloned())
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| failed(&e))
}

/// `f` with the stored type `t`, marked when that made it an `INT96`. A mark
/// `f` came with is dropped: only this writer's own marks count.
pub(super) fn stored_field(f: &Field, t: &DataType) -> Field {
    let stored = f.clone().with_data_type(t.clone());
    let mut metadata = f.metadata().clone();
    metadata.remove(MARK);
    if let (
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)),
        DataType::FixedSizeBinary(WIDTH),
    ) = (f.data_type(), t)
    {
        metadata.insert(MARK.to_owned(), tz.to_string());
    }
    stored.with_metadata(metadata)
}

/// Whether `f` holds `INT96` values. Not asked of what is inside a fixed-size
/// list, which keeps its fields as they came: a mark there is not ours.
fn is_marked(f: &Field) -> bool {
    f.data_type() == &DataType::FixedSizeBinary(WIDTH) && f.metadata().contains_key(MARK)
}

/// The Parquet leaves of `fields`, depth first: adds the marked ones to
/// `marked` and returns the number after the last.
fn leaves<'a>(
    fields: impl IntoIterator<Item = &'a FieldRef>,
    first: usize,
    marked: &mut BTreeSet<usize>,
) -> usize {
    fields.into_iter().fold(first, |n, f| match f.data_type() {
        DataType::Struct(children) => leaves(children, n, marked),
        DataType::List(c) | DataType::LargeList(c) | DataType::Map(c, _) => leaves([c], n, marked),
        // Counted only: `to_stored` converts nothing in here.
        DataType::FixedSizeList(c, _) => leaves([c], n, &mut BTreeSet::new()),
        _ => {
            if is_marked(f) {
                marked.insert(n);
            }
            n + 1
        }
    })
}

/// The leaves of `descr` that hold `INT96` values. `schema` is the schema
/// written, `logical` the same before its variants were shredded.
pub(super) fn marked_leaves(
    schema: &Schema,
    logical: &Schema,
    descr: &SchemaDescriptor,
) -> FormatResult<BTreeSet<usize>> {
    let (mut marked, mut expected) = (BTreeSet::new(), BTreeSet::new());
    let count = leaves(schema.fields(), 0, &mut marked);
    leaves(logical.fields(), 0, &mut expected);
    // A leaf missed here would be written as plain bytes.
    if count != descr.num_columns() || marked.len() != expected.len() {
        return Err(failed(&format!(
            "INT96 columns do not match the file schema: {count} leaves of {}, {} timestamps of {}",
            descr.num_columns(),
            marked.len(),
            expected.len(),
        )));
    }
    Ok(marked)
}

/// `t` with its marked fields as the timestamps they are.
fn restored(f: &FieldRef) -> FieldRef {
    let t = match f.data_type() {
        DataType::Struct(c) => DataType::Struct(restored_fields(c)),
        DataType::List(c) => DataType::List(restored(c)),
        DataType::LargeList(c) => DataType::LargeList(restored(c)),
        DataType::Map(c, sorted) => DataType::Map(restored(c), *sorted),
        t => t.clone(),
    };
    let mut metadata = f.metadata().clone();
    let zone = metadata.remove(MARK).filter(|_| is_marked(f));
    let t = match zone {
        Some(tz) => DataType::Timestamp(TimeUnit::Microsecond, Some(tz.into())),
        None => t,
    };
    Arc::new(f.as_ref().clone().with_data_type(t).with_metadata(metadata))
}

fn restored_fields(fields: &Fields) -> Fields {
    fields.iter().map(restored).collect()
}

/// The properties of a file of `schema` whose `marked` leaves are `INT96`:
/// their encoding and statistics, and the footer's Arrow schema with the
/// timestamps' own type (the writer must then not add its own).
pub(super) fn properties(
    properties: &WriterProperties,
    schema: &Schema,
    descr: &SchemaDescriptor,
    marked: &BTreeSet<usize>,
) -> WriterProperties {
    let mut b = properties.clone().into_builder();
    for &i in marked {
        let path = descr.column(i).path().clone();
        // Writer version 2 would otherwise use DELTA_BYTE_ARRAY, which
        // INT96 does not have. Chunk statistics keep the null count; page
        // statistics would give a column index in byte order.
        b = b
            .set_column_encoding(path.clone(), Encoding::PLAIN)
            .set_column_statistics_enabled(path, EnabledStatistics::Chunk);
    }
    let mut out = b.build();
    // No view types, as in every other file's footer ([`super::plain_field`]).
    let fields: Vec<FieldRef> = restored_fields(schema.fields())
        .iter()
        .map(super::plain_field)
        .collect();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    add_encoded_arrow_schema_to_metadata(&schema, &mut out);
    out
}

/// `t` with its marked leaves as `INT96`; `next` counts the leaves.
fn int96_type(t: &TypePtr, next: &mut usize, marked: &BTreeSet<usize>) -> FormatResult<TypePtr> {
    if t.is_group() {
        let fields = int96_types(t.get_fields(), next, marked)?;
        return crate::parquet::variant::rebuild_group(t, fields, None);
    }
    let leaf = *next;
    *next += 1;
    if !marked.contains(&leaf) {
        return Ok(Arc::clone(t));
    }
    let info = t.get_basic_info();
    Type::primitive_type_builder(t.name(), PhysicalType::INT96)
        .with_repetition(info.repetition())
        .with_id(info.has_id().then(|| info.id()))
        .build()
        .map(Arc::new)
        .map_err(|e| failed(&e))
}

fn int96_types(
    fields: &[TypePtr],
    next: &mut usize,
    marked: &BTreeSet<usize>,
) -> FormatResult<Vec<TypePtr>> {
    fields.iter().map(|f| int96_type(f, next, marked)).collect()
}

/// The metadata of the chunk `c`, retyped as the `INT96` column `descr`.
fn int96_chunk(c: &ColumnChunkMetaData, descr: ColumnDescPtr) -> FormatResult<ColumnChunkMetaData> {
    let mut b = ColumnChunkMetaData::builder(descr)
        .set_encodings_mask(*c.encodings_mask())
        .set_num_values(c.num_values())
        .set_compression_codec(c.compression_codec())
        .set_total_compressed_size(c.compressed_size())
        .set_total_uncompressed_size(c.uncompressed_size())
        .set_data_page_offset(c.data_page_offset())
        .set_dictionary_page_offset(c.dictionary_page_offset())
        .set_index_page_offset(c.index_page_offset())
        .set_bloom_filter_offset(c.bloom_filter_offset())
        .set_bloom_filter_length(c.bloom_filter_length())
        .set_offset_index_offset(c.offset_index_offset())
        .set_offset_index_length(c.offset_index_length())
        .set_repetition_level_histogram(c.repetition_level_histogram().cloned())
        .set_definition_level_histogram(c.definition_level_histogram().cloned());
    if let Some(stats) = c.page_encoding_stats() {
        b = b.set_page_encoding_stats(stats.clone());
    } else if let Some(mask) = c.page_encoding_stats_mask() {
        b = b.set_page_encoding_stats_mask(*mask);
    }
    if let Some(nulls) = c.statistics().and_then(Statistics::null_count_opt) {
        b = b.set_statistics(Statistics::int96(None, None, None, Some(nulls), false));
    }
    b.build().map_err(|e| failed(&e))
}

/// `meta` with its `marked` leaves as `INT96`.
fn int96_metadata(
    meta: &ParquetMetaData,
    marked: &BTreeSet<usize>,
) -> FormatResult<ParquetMetaData> {
    let file = meta.file_metadata();
    let root = file.schema();
    let fields = int96_types(root.get_fields(), &mut 0, marked)?;
    let root = Type::group_type_builder(root.name())
        .with_fields(fields)
        .build()
        .map_err(|e| failed(&e))?;
    let descr = Arc::new(SchemaDescriptor::new(Arc::new(root)));
    let groups = meta
        .row_groups()
        .iter()
        .map(|g| {
            let columns = g
                .columns()
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if marked.contains(&i) {
                        int96_chunk(c, descr.column(i))
                    } else {
                        Ok(c.clone())
                    }
                })
                .collect::<FormatResult<Vec<_>>>()?;
            let mut b = RowGroupMetaData::builder(Arc::clone(&descr))
                .set_num_rows(g.num_rows())
                .set_total_byte_size(g.total_byte_size())
                .set_sorting_columns(g.sorting_columns().cloned())
                .set_column_metadata(columns);
            if let Some(n) = g.ordinal() {
                b = b.set_ordinal(n);
            }
            if let Some(n) = g.file_offset() {
                b = b.set_file_offset(n);
            }
            b.build().map_err(|e| failed(&e))
        })
        .collect::<FormatResult<Vec<_>>>()?;
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_owned),
        file.key_value_metadata().cloned(),
        descr,
        file.column_orders().cloned(),
    );
    Ok(ParquetMetaData::new(file, groups))
}

/// Replaces the footer at the end of `tail` (the last bytes of a finished
/// file) by one whose `marked` leaves are `INT96`, and returns its metadata.
pub(super) fn finish(
    tail: &mut Vec<u8>,
    meta: &ParquetMetaData,
    marked: &BTreeSet<usize>,
) -> FormatResult<ParquetMetaData> {
    let body = tail
        .len()
        .checked_sub(FOOTER_TAIL)
        .and_then(|end| {
            let length = tail.get(end..end + 4)?.try_into().ok()?;
            end.checked_sub(usize::try_from(u32::from_le_bytes(length)).ok()?)
        })
        .ok_or_else(|| failed(&"the written Parquet footer is incomplete"))?;
    let meta = int96_metadata(meta, marked)?;
    tail.truncate(body);
    ParquetMetaDataWriter::new(&mut *tail, &meta)
        .finish()
        .map_err(|e| failed(&e))?;
    Ok(meta)
}
