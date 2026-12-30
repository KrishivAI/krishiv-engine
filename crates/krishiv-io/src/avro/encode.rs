// SPDX-License-Identifier: Apache-2.0
//! The Avro writer: Arrow batches into one container file, framed
//! incrementally (see the module docs).
//!
//! The header (magic, the `avro.schema` and `avro.codec` metadata, a sync
//! marker derived from the write job's seed and the schema JSON) is queued
//! first, then records are encoded straight into the open block's bytes: a
//! block is framed once it holds [`BLOCK_TARGET_BYTES`] of encoded records
//! (or [`BLOCK_ROWS`] rows, or a [`Encoder::flush`]) and drained through
//! [`Encoder::take_bytes`], so the framework uploads while the next block
//! builds. The sync marker is fixed per write job and file (never random):
//! two writes of the same rows, options and job agree byte for byte, while
//! the marker cannot be computed from the schema alone, so row data cannot
//! forge a block boundary for readers that split by scanning for it. Files
//! stay readable because readers use the marker stored in each file's
//! header.

use std::io::Write as _;
use std::sync::Arc;

use apache_avro::Schema as AvroSchema;
use apache_avro::schema::InnerDecimalSchema;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, RecordBatch};
use arrow_schema::{DataType, IntervalUnit, SchemaRef, TimeUnit};
use bytes::Bytes;

use super::block_codec;
use super::options::AvroOptions;
use super::schema::{schema_json_of_arrow, schema_kind};
use crate::error::{FormatError, FormatResult};
use crate::format::{Encoder, WrittenFile};
use crate::options::FormatOptions;
use crate::stats::{FileStatistics, Precision};

/// Encoded records per block before framing, bounding one block's memory.
const BLOCK_ROWS: usize = 4096;

/// Encoded bytes per block before framing.
const BLOCK_TARGET_BYTES: usize = 256 << 10;

/// The magic of an Avro container file.
const MAGIC: &[u8; 4] = b"Obj\x01";

/// A write error: the batch cannot be encoded as the writer schema.
fn write_failed(reason: impl Into<String>) -> FormatError {
    FormatError::WriteFailed(reason.into())
}

/// The zigzag varint of `v` appended to `out`.
fn put_long(out: &mut Vec<u8>, v: i64) {
    let mut raw = v
        .unsigned_abs()
        .wrapping_mul(2)
        .wrapping_sub(u64::from(v.is_negative()));
    loop {
        let b = (raw & 0x7F) as u8;
        raw >>= 7;
        if raw == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

/// The length-delimited `bytes` appended to `out`.
fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_long(out, i64::try_from(bytes.len()).unwrap_or(i64::MAX));
    out.extend_from_slice(bytes);
}

/// The minimal big-endian two's complement bytes of `v` (at least one).
fn minimal_bytes(v: i128) -> Vec<u8> {
    let full = v.to_be_bytes();
    let mut start = 0;
    while start < 15 {
        let (a, b) = (full[start], full[start + 1]);
        if (a == 0x00 && b & 0x80 == 0) || (a == 0xFF && b & 0x80 != 0) {
            start += 1;
        } else {
            break;
        }
    }
    full[start..].to_vec()
}

/// The row window of list offsets (validated: offsets come from validated
/// batches, so this is a broken invariant, never untrusted input).
///
/// # Errors
/// [`FormatError::WriteFailed`] for a window outside the values.
fn window<O>(offsets: &[O], row: usize, len: usize) -> FormatResult<(usize, usize)>
where
    O: TryInto<usize> + Copy,
{
    let bad = || write_failed("a list value outside its offsets");
    let (Some(&a), Some(&b)) = (offsets.get(row), offsets.get(row + 1)) else {
        return Err(bad());
    };
    let (a, b) = (
        a.try_into().map_err(|_| bad())?,
        b.try_into().map_err(|_| bad())?,
    );
    if a > b || b > len {
        return Err(bad());
    }
    Ok((a, b))
}

/// The `row`th string of a UTF-8 array of any of its three layouts.
fn str_at(array: &ArrayRef, row: usize) -> Option<&str> {
    match array.data_type() {
        DataType::Utf8View => Some(array.as_string_view().value(row)),
        DataType::Utf8 => Some(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(row)),
        _ => None,
    }
}

/// The `row`th value of a primitive array of type `T`.
fn prim<T: ArrowPrimitiveType>(array: &ArrayRef, row: usize) -> T::Native {
    array.as_primitive::<T>().value(row)
}

/// The count-prefixed block of the elements `start..end` of `values`
/// (nothing but the closing zero block when empty), as an array's items.
///
/// # Errors
/// [`FormatError::WriteFailed`] for an element the schema cannot hold.
fn put_items(
    out: &mut Vec<u8>,
    items: &AvroSchema,
    values: &ArrayRef,
    start: usize,
    end: usize,
) -> FormatResult<()> {
    if end > start {
        put_long(out, i64::try_from(end - start).unwrap_or(i64::MAX));
        for i in start..end {
            put_cell(out, items, values, i)?;
        }
    }
    put_long(out, 0);
    Ok(())
}

/// `v`, the unscaled value of an Arrow decimal of scale `from`, as the
/// unscaled value of an Avro decimal of `precision` digits and scale `to`.
/// Spark's `AvroSerializer` needs the precision and scale to be equal; this rescales when no digit is lost (the Avro file
/// writer relies on it), so `to_avro` writes a decimal where Spark raises.
///
/// # Errors
/// [`FormatError::WriteFailed`] when the rescale overflows, drops non-zero
/// digits or leaves more than `precision` digits.
fn rescale(v: i128, from: i8, to: usize, precision: usize) -> FormatResult<i128> {
    let fail = || write_failed("a decimal value the Avro schema cannot hold");
    if v == 0 {
        return Ok(0);
    }
    let diff = i64::try_from(to)
        .map_err(|_| fail())?
        .checked_sub(i64::from(from))
        .ok_or_else(fail)?;
    let factor = 10_i128
        .checked_pow(u32::try_from(diff.unsigned_abs()).map_err(|_| fail())?)
        .ok_or_else(fail)?;
    let v = if diff >= 0 {
        v.checked_mul(factor).ok_or_else(fail)?
    } else if v % factor == 0 {
        v / factor
    } else {
        return Err(fail());
    };
    let limit = u32::try_from(precision)
        .ok()
        .and_then(|p| 10_u128.checked_pow(p));
    if limit.is_some_and(|limit| v.unsigned_abs() >= limit) {
        return Err(fail());
    }
    Ok(v)
}

/// The bytes of cell `row` of `array` in `schema` (writer) terms, appended
/// to `out`.
///
/// # Errors
/// [`FormatError::WriteFailed`] for a null in a non-nullable schema or a
/// value the schema cannot hold.
pub(super) fn put_cell(
    out: &mut Vec<u8>,
    schema: &AvroSchema,
    array: &ArrayRef,
    row: usize,
) -> FormatResult<()> {
    // Nullable unions wrap every value; the null branch holds nulls.
    if let AvroSchema::Union(u) = schema {
        let too_many = || write_failed("a union with too many branches");
        if array.is_null(row) {
            let Some(null) = u
                .variants()
                .iter()
                .position(|s| matches!(s, AvroSchema::Null))
            else {
                return Err(write_failed("a null value for a non-nullable field"));
            };
            put_long(out, i64::try_from(null).map_err(|_| too_many())?);
            return Ok(());
        }
        let mut branches = u
            .variants()
            .iter()
            .enumerate()
            .filter(|(_, s)| !matches!(s, AvroSchema::Null));
        let (Some((index, branch)), None) = (branches.next(), branches.next()) else {
            return Err(write_failed(
                "a value for a union without exactly one non-null branch",
            ));
        };
        put_long(out, i64::try_from(index).map_err(|_| too_many())?);
        return put_cell(out, branch, array, row);
    }
    if array.is_null(row) {
        return Err(write_failed("a null value for a non-nullable field"));
    }
    put_scalar(out, schema, array, row)
}

/// The bytes of the non-null cell `row` of `array` in `schema` terms,
/// appended to `out` in Avro's binary encoding.
///
/// # Errors
/// [`FormatError::WriteFailed`] for a value the schema cannot hold.
#[expect(
    clippy::too_many_lines,
    reason = "one arm per Arrow type; each validates its range"
)]
fn put_scalar(
    out: &mut Vec<u8>,
    schema: &AvroSchema,
    array: &ArrayRef,
    row: usize,
) -> FormatResult<()> {
    use arrow_array::types as t;
    let fail = |what: &str| write_failed(format!("a {what} value the Avro schema cannot hold"));
    match (schema, array.data_type()) {
        (AvroSchema::Boolean, DataType::Boolean) => {
            out.push(u8::from(array.as_boolean().value(row)));
        }
        (AvroSchema::Int, DataType::Int8) => {
            put_long(out, i64::from(prim::<t::Int8Type>(array, row)));
        }
        (AvroSchema::Int, DataType::Int16) => {
            put_long(out, i64::from(prim::<t::Int16Type>(array, row)));
        }
        (AvroSchema::Int, DataType::Int32) => {
            put_long(out, i64::from(prim::<t::Int32Type>(array, row)));
        }
        (AvroSchema::Long, DataType::Int64) => put_long(out, prim::<t::Int64Type>(array, row)),
        (AvroSchema::Int, DataType::Interval(IntervalUnit::YearMonth)) => {
            put_long(out, i64::from(prim::<t::IntervalYearMonthType>(array, row)));
        }
        (AvroSchema::Long, DataType::Duration(TimeUnit::Microsecond)) => {
            put_long(out, prim::<t::DurationMicrosecondType>(array, row));
        }
        (AvroSchema::Float, DataType::Float32) => {
            out.extend_from_slice(&prim::<t::Float32Type>(array, row).to_le_bytes());
        }
        (AvroSchema::Double, DataType::Float64) => {
            out.extend_from_slice(&prim::<t::Float64Type>(array, row).to_le_bytes());
        }
        (AvroSchema::Bytes, DataType::BinaryView) => {
            put_bytes(out, array.as_binary_view().value(row));
        }
        (AvroSchema::Bytes, DataType::Binary) => {
            put_bytes(out, array.as_binary::<i32>().value(row));
        }
        (AvroSchema::Bytes, DataType::LargeBinary) => {
            put_bytes(out, array.as_binary::<i64>().value(row));
        }
        (AvroSchema::String, DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) => {
            let s = str_at(array, row).ok_or_else(|| fail("string"))?;
            put_bytes(out, s.as_bytes());
        }
        (AvroSchema::Fixed(f), DataType::BinaryView | DataType::Binary) => {
            let v = match array.data_type() {
                DataType::Binary => array.as_binary::<i32>().value(row),
                _ => array.as_binary_view().value(row),
            };
            if v.len() != f.size {
                return Err(fail("fixed"));
            }
            out.extend_from_slice(v);
        }
        (
            AvroSchema::Decimal(d),
            DataType::Decimal64(_, scale) | DataType::Decimal128(_, scale),
        ) => {
            let v = rescale(
                crate::csv::convert::decimal_at(array, row),
                *scale,
                d.scale,
                d.precision,
            )?;
            let minimal = minimal_bytes(v);
            match &d.inner {
                InnerDecimalSchema::Bytes => put_bytes(out, &minimal),
                InnerDecimalSchema::Fixed(f) => {
                    let pad = f
                        .size
                        .checked_sub(minimal.len())
                        .ok_or_else(|| fail("decimal"))?;
                    out.resize(out.len() + pad, if v < 0 { 0xFF } else { 0x00 });
                    out.extend_from_slice(&minimal);
                }
            }
        }
        (AvroSchema::Date, DataType::Date32) => {
            put_long(out, i64::from(prim::<t::Date32Type>(array, row)));
        }
        (AvroSchema::TimeMillis, DataType::Time32(TimeUnit::Millisecond)) => {
            put_long(out, i64::from(prim::<t::Time32MillisecondType>(array, row)));
        }
        (AvroSchema::TimeMicros, DataType::Time64(TimeUnit::Microsecond)) => {
            put_long(out, prim::<t::Time64MicrosecondType>(array, row));
        }
        // TIMESTAMP maps to `timestamp-*` and TIMESTAMP_NTZ to `local-timestamp-*`, never across.
        (AvroSchema::TimestampMillis, DataType::Timestamp(TimeUnit::Millisecond, Some(_)))
        | (AvroSchema::LocalTimestampMillis, DataType::Timestamp(TimeUnit::Millisecond, None)) => {
            put_long(out, prim::<t::TimestampMillisecondType>(array, row));
        }
        (AvroSchema::TimestampMicros, DataType::Timestamp(TimeUnit::Microsecond, Some(_)))
        | (AvroSchema::LocalTimestampMicros, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            put_long(out, prim::<t::TimestampMicrosecondType>(array, row));
        }
        (AvroSchema::Record(r), DataType::Struct(_)) => {
            let s = array.as_struct();
            // Stricter than Spark 4.2, which refuses extra SQL fields but allows extra nullable Avro fields and matches names
            // case-insensitively by default: here a different number of fields is refused (loudly, never a wrong result).
            if s.num_columns() != r.fields.len() {
                return Err(fail("struct with a different number of fields"));
            }
            for f in &r.fields {
                let Some(child) = s.column_by_name(&f.name) else {
                    return Err(write_failed(format!(
                        "a batch without the field {}",
                        f.name
                    )));
                };
                put_cell(out, &f.schema, child, row)?;
            }
        }
        (
            AvroSchema::Uuid(apache_avro::schema::UuidSchema::Fixed(f)) | AvroSchema::Fixed(f),
            DataType::FixedSizeBinary(_),
        ) => {
            let v = array.as_fixed_size_binary().value(row);
            if v.len() != f.size {
                return Err(fail("fixed"));
            }
            out.extend_from_slice(v);
        }
        // Iceberg's map with a key that is not a string.
        (AvroSchema::Array(a), DataType::Map(_, _))
            if a.attributes.get("logicalType").and_then(|l| l.as_str()) == Some("map") =>
        {
            let map = array.as_map();
            let (start, end) = window(map.value_offsets(), row, map.entries().len())?;
            let entries: ArrayRef = Arc::new(map.entries().clone());
            put_items(out, &a.items, &entries, start, end)?;
        }
        // Iceberg's map with a string key, its entries as they are stored.
        (AvroSchema::Map(m), DataType::Map(_, _)) if m.attributes.contains_key("key-id") => {
            let map = array.as_map();
            let (start, end) = window(map.value_offsets(), row, map.entries().len())?;
            let (keys, values) = (map.keys(), map.values());
            if end > start {
                put_long(out, i64::try_from(end - start).unwrap_or(i64::MAX));
            }
            for i in start..end {
                let key = str_at(keys, i)
                    .ok_or_else(|| write_failed("a map key that is not a UTF-8 string"))?;
                put_bytes(out, key.as_bytes());
                put_cell(out, &m.types, values, i)?;
            }
            put_long(out, 0);
        }
        (AvroSchema::Array(a), DataType::List(_)) => {
            let l = array.as_list::<i32>();
            let (start, end) = window(l.value_offsets(), row, l.values().len())?;
            put_items(out, &a.items, l.values(), start, end)?;
        }
        (AvroSchema::Array(a), DataType::LargeList(_)) => {
            let l = array.as_list::<i64>();
            let (start, end) = window(l.value_offsets(), row, l.values().len())?;
            put_items(out, &a.items, l.values(), start, end)?;
        }
        (AvroSchema::Array(a), DataType::FixedSizeList(_, _)) => {
            let l = array.as_fixed_size_list();
            let bad = || write_failed("a list value outside its offsets");
            let len = usize::try_from(l.value_length()).map_err(|_| bad())?;
            let start = row.checked_mul(len).ok_or_else(bad)?;
            let end = start
                .checked_add(len)
                .filter(|end| *end <= l.values().len())
                .ok_or_else(bad)?;
            put_items(out, &a.items, l.values(), start, end)?;
        }
        (AvroSchema::Map(m), DataType::Map(_, _)) => {
            let map = array.as_map();
            let (start, end) = window(map.value_offsets(), row, map.entries().len())?;
            let entries = map.entries();
            let keys = entries.column(0);
            // Sorted by key, so the output does not depend on storage order;
            // of equal keys the last one wins.
            let mut order = (start..end)
                .map(|i| {
                    str_at(keys, i)
                        .map(|k| (k, i))
                        .ok_or_else(|| write_failed("a map key that is not a UTF-8 string"))
                })
                .collect::<FormatResult<Vec<_>>>()?;
            order.sort_by(|a, b| a.0.cmp(b.0));
            let mut kept = Vec::with_capacity(order.len());
            for (n, &(key, i)) in order.iter().enumerate() {
                if order.get(n + 1).is_none_or(|next| next.0 != key) {
                    kept.push((key, i));
                }
            }
            if !kept.is_empty() {
                put_long(out, i64::try_from(kept.len()).unwrap_or(i64::MAX));
                for (key, i) in kept {
                    put_bytes(out, key.as_bytes());
                    put_cell(out, &m.types, entries.column(1), i)?;
                }
            }
            put_long(out, 0);
        }
        (AvroSchema::Enum(e), DataType::Utf8View) => {
            let symbol = array.as_string_view().value(row);
            let index = e
                .symbols
                .iter()
                .position(|s| s == symbol)
                .ok_or_else(|| fail("enum"))?;
            put_long(out, i64::try_from(index).map_err(|_| fail("enum"))?);
        }
        _ => {
            return Err(write_failed(format!(
                "a {} value for an Avro {} column",
                array.data_type(),
                schema_kind(schema)
            )));
        }
    }
    Ok(())
}

/// What compresses a file's blocks.
#[derive(Debug, Clone, Copy)]
pub(super) enum BlockCodec {
    /// A codec of `apache_avro`.
    Avro(apache_avro::Codec),
    /// Deflate at a level from 0 to 9.
    Deflate(u8),
    /// Zstandard at a level. `apache_avro` has it behind a feature; only Iceberg files are written
    /// with it.
    Zstandard(i32),
}

impl BlockCodec {
    /// The name in the file's header.
    fn header_name(self) -> &'static str {
        match self {
            Self::Avro(codec) => codec.into(),
            Self::Deflate(_) => super::Codec::Deflate.header_name(),
            Self::Zstandard(_) => super::Codec::Zstandard.header_name(),
        }
    }

    fn compress(self, data: &mut Vec<u8>) -> FormatResult<()> {
        let fail =
            |e: &dyn std::fmt::Display| write_failed(format!("an incompressible block: {e}"));
        match self {
            Self::Avro(codec) => codec.compress(data).map_err(|e| fail(&e)),
            Self::Deflate(level) => {
                let level = flate2::Compression::new(u32::from(level.min(9)));
                let mut out = flate2::write::DeflateEncoder::new(Vec::new(), level);
                *data = out
                    .write_all(data)
                    .and_then(|()| out.finish())
                    .map_err(|e| fail(&e))?;
                Ok(())
            }
            Self::Zstandard(level) => {
                *data = zstd::bulk::compress(data, level).map_err(|e| fail(&e))?;
                Ok(())
            }
        }
    }
}

/// The sans-IO Avro encoder: batches into framed, compressed blocks.
#[derive(Debug)]
pub(crate) struct AvroEncoder {
    schema: Arc<AvroSchema>,
    codec: BlockCodec,
    sync: [u8; 16],
    block_rows: usize,
    /// Framed bytes ready to upload.
    out: Vec<u8>,
    /// The open block's encoded records.
    pending: Vec<u8>,
    pending_rows: usize,
    rows: u64,
    taken: u64,
}

impl AvroEncoder {
    /// An encoder of `schema` rows with `o`.
    ///
    /// # Errors
    /// `CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION` for the
    /// zstandard codec and `KRISHIV_UNSUPPORTED_FEATURE` for the other
    /// codecs this build cannot write;
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a bad `avroSchema`;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a schema with no Avro type.
    pub(crate) fn new(schema: &SchemaRef, o: &FormatOptions) -> FormatResult<Self> {
        crate::error::refuse_calendar_intervals("Avro", schema)?;
        let opts = AvroOptions::new(o)?;
        let codec = block_codec(opts.codec)?;
        let json = match &opts.avro_schema {
            Some(s) => s.clone(),
            None => schema_json_of_arrow(schema, &opts.record_name, &opts.record_namespace)?,
        };
        let parsed = apache_avro::Schema::parse_str(&json).map_err(|e| {
            FormatError::Other(crate::text::invalid_option(
                "avro",
                "avroSchema",
                &json,
                &format!("the schema does not parse: {e}"),
            ))
        })?;
        let AvroSchema::Record(_) = parsed else {
            return Err(FormatError::Other(crate::text::invalid_option(
                "avro",
                "avroSchema",
                &json,
                "the schema is not a record",
            )));
        };
        let mut encoder = Self::with_schema(
            parsed,
            &json,
            BlockCodec::Avro(codec),
            &[],
            opts.sync_seed.as_deref(),
        );
        encoder.block_rows = opts.block_rows.map_or(BLOCK_ROWS, |n| n.min(BLOCK_ROWS));
        Ok(encoder)
    }

    /// An encoder of rows of `schema`, a record, whose header spells it `json`
    /// and holds `properties` after the codec. `seed` is the write job's.
    pub(super) fn with_schema(
        schema: AvroSchema,
        json: &str,
        codec: BlockCodec,
        properties: &[(&str, &str)],
        seed: Option<&str>,
    ) -> Self {
        let sync = sync_of(seed, json);
        let mut out = Vec::with_capacity(1024);
        out.extend_from_slice(MAGIC);
        // The metadata map; Spark writes exactly the schema and the codec.
        put_long(
            &mut out,
            i64::try_from(properties.len()).map_or(i64::MAX, |n| n.saturating_add(2)),
        );
        let head = [("avro.schema", json), ("avro.codec", codec.header_name())];
        for (key, value) in head.iter().chain(properties) {
            put_bytes(&mut out, key.as_bytes());
            put_bytes(&mut out, value.as_bytes());
        }
        put_long(&mut out, 0);
        out.extend_from_slice(&sync);
        Self {
            schema: Arc::new(schema),
            codec,
            sync,
            block_rows: BLOCK_ROWS,
            out,
            pending: Vec::new(),
            pending_rows: 0,
            rows: 0,
            taken: 0,
        }
    }

    /// Frames the open block, if it holds rows.
    fn flush_block(&mut self) -> FormatResult<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let mut data = std::mem::take(&mut self.pending);
        self.codec.compress(&mut data)?;
        put_long(
            &mut self.out,
            i64::try_from(self.pending_rows).unwrap_or(i64::MAX),
        );
        put_bytes(&mut self.out, &data);
        self.out.extend_from_slice(&self.sync);
        self.pending_rows = 0;
        Ok(())
    }
}

/// The sync marker of a file: XXH64 (two seeds) of the write job's `seed`
/// and the schema JSON, so a job's file is reproducible while the marker
/// cannot be computed from the schema alone. Without a seed (a write outside
/// a write job) the marker is a function of the schema only.
fn sync_of(seed: Option<&str>, json: &str) -> [u8; 16] {
    let mut material = Vec::with_capacity(json.len() + seed.map_or(0, str::len) + 1);
    material.extend_from_slice(seed.unwrap_or_default().as_bytes());
    material.push(0);
    material.extend_from_slice(json.as_bytes());
    let (a, b) = (
        twox_hash::XxHash64::oneshot(0xcbf2_9ce4_8422_2325, &material),
        twox_hash::XxHash64::oneshot(0x8422_2325_cbf2_9ce4, &material),
    );
    let mut sync = [0_u8; 16];
    sync[..8].copy_from_slice(&a.to_le_bytes());
    sync[8..].copy_from_slice(&b.to_le_bytes());
    sync
}

impl Encoder for AvroEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let schema = Arc::clone(&self.schema);
        let AvroSchema::Record(record) = &*schema else {
            return Err(write_failed("a writer schema that is not a record"));
        };
        // Each field's column, resolved once for the batch.
        let batch_schema = batch.schema();
        let columns = record
            .fields
            .iter()
            .map(|f| {
                let index = batch_schema
                    .index_of(&f.name)
                    .map_err(|_| write_failed(format!("a batch without the field {}", f.name)))?;
                Ok((&f.schema, batch.column(index)))
            })
            .collect::<FormatResult<Vec<_>>>()?;
        for row in 0..batch.num_rows() {
            let mark = self.pending.len();
            for (field, column) in &columns {
                if let Err(e) = put_cell(&mut self.pending, field, column, row) {
                    self.pending.truncate(mark);
                    return Err(e);
                }
            }
            self.pending_rows += 1;
            self.rows += 1;
            if self.pending_rows >= self.block_rows || self.pending.len() >= BLOCK_TARGET_BYTES {
                self.flush_block()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> FormatResult<()> {
        self.flush_block()
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        if self.out.is_empty() {
            return None;
        }
        let out = std::mem::take(&mut self.out);
        self.taken += out.len() as u64;
        Some(Bytes::from(out))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.flush_block()?;
        let size = self.taken + self.out.len() as u64;
        let tail = Bytes::from(std::mem::take(&mut self.out));
        Ok(WrittenFile::new(
            tail,
            FileStatistics {
                rows: Precision::Exact(self.rows),
                bytes: Precision::Exact(size),
                ..FileStatistics::default()
            },
        ))
    }

    fn buffered_bytes(&self) -> usize {
        self.out.capacity() + self.pending.capacity()
    }

    fn written_bytes(&self) -> u64 {
        self.taken + self.out.len() as u64 + self.pending.len() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, BinaryViewArray, BooleanArray, Int8Array, Int16Array, Int32Array,
        LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, Time32MillisecondArray,
        Time64MicrosecondArray,
    };

    fn parse(schema: &str) -> AvroSchema {
        AvroSchema::parse_str(schema).unwrap()
    }

    fn cell_bytes(schema: &AvroSchema, array: &ArrayRef) -> Result<Vec<u8>, FormatError> {
        let mut out = Vec::new();
        put_cell(&mut out, schema, array, 0).map(|()| out)
    }

    #[test]
    fn window_rejects_offsets_outside_the_values() {
        assert_eq!(window(&[0_i32, 2], 0, 2).unwrap(), (0, 2));
        // No window starts at `row`.
        assert!(window(&[0_i32], 0, 0).is_err());
        // A negative offset never converts.
        assert!(window(&[-1_i32, 1], 0, 1).is_err());
        // An inverted or over-long window is not a window.
        assert!(window(&[2_i32, 1], 0, 2).is_err());
        assert!(window(&[0_i32, 9], 0, 2).is_err());
    }

    #[test]
    fn str_at_reads_the_utf8_layouts_only() {
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a")]));
        let plain: ArrayRef = Arc::new(StringArray::from(vec![Some("b")]));
        let large: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("c")]));
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        assert_eq!(str_at(&view, 0), Some("a"));
        assert_eq!(str_at(&plain, 0), Some("b"));
        assert_eq!(str_at(&large, 0), Some("c"));
        assert_eq!(str_at(&ints, 0), None);
    }

    #[test]
    fn put_cell_checks_union_branches_and_nullability() {
        let nullable = parse(r#"["null","int"]"#);
        // A null takes the null branch (`NullArray` reports no nulls, so a
        // nullable array carries it).
        let nulls: ArrayRef = Arc::new(Int32Array::from(vec![None]));
        assert!(cell_bytes(&nullable, &nulls).is_ok());
        // Without a null branch a null has nowhere to go.
        assert!(cell_bytes(&parse(r#""int""#), &nulls).is_err());
        // A union without a null branch still holds its one branch's values.
        let one: ArrayRef = Arc::new(Int32Array::from(vec![7]));
        assert!(cell_bytes(&nullable, &one).is_ok());
        // Two non-null branches are not one column.
        assert!(cell_bytes(&parse(r#"["int","string"]"#), &one).is_err());
        // A null branch that is not null-indexed is still an error.
        assert!(cell_bytes(&parse(r#"["int"]"#), &nulls).is_err());
    }

    #[test]
    fn put_scalar_widens_narrow_ints_and_floats() {
        let one_i8: ArrayRef = Arc::new(Int8Array::from(vec![-3]));
        let one_i16: ArrayRef = Arc::new(Int16Array::from(vec![300]));
        let one_f32: ArrayRef = Arc::new(arrow_array::Float32Array::from(vec![1.5]));
        assert!(cell_bytes(&parse(r#""int""#), &one_i8).is_ok());
        assert!(cell_bytes(&parse(r#""int""#), &one_i16).is_ok());
        assert!(cell_bytes(&parse(r#""float""#), &one_f32).is_ok());
        // Spark's `AvroSerializer` never widens a SQL float to a double, or an int to a long (`IncompatibleSchemaException`).
        assert!(cell_bytes(&parse(r#""double""#), &one_f32).is_err());
        let one_i32: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1]));
        assert!(cell_bytes(&parse(r#""int""#), &one_i32).is_ok());
        assert!(cell_bytes(&parse(r#""long""#), &one_i32).is_err());
    }

    #[test]
    fn put_scalar_moves_bytes_and_strings_across_layouts() {
        let binary: ArrayRef = Arc::new(BinaryArray::from(vec![b"xy".as_slice()]));
        let large: ArrayRef = Arc::new(LargeBinaryArray::from(vec![b"z".as_slice()]));
        let view: ArrayRef = Arc::new(BinaryViewArray::from(vec![b"v".as_slice()]));
        let bytes_schema = parse(r#""bytes""#);
        assert!(cell_bytes(&bytes_schema, &binary).is_ok());
        assert!(cell_bytes(&bytes_schema, &large).is_ok());
        assert!(cell_bytes(&bytes_schema, &view).is_ok());
        // A SQL string is not Avro bytes (`IncompatibleSchemaException` in Spark).
        let text: ArrayRef = Arc::new(StringViewArray::from(vec!["hi"]));
        assert!(cell_bytes(&parse(r#""bytes""#), &text).is_err());
        // A `string` column holds binary bytes that are UTF-8, nothing else.
        assert!(cell_bytes(&parse(r#""string""#), &text).is_ok());
        // Binary is not a string (`IncompatibleSchemaException` in Spark).
        assert!(cell_bytes(&parse(r#""string""#), &view).is_err());
    }

    #[test]
    fn put_scalar_checks_fixed_sizes() {
        let ok: ArrayRef = Arc::new(BinaryViewArray::from(vec![b"ab".as_slice()]));
        let plain: ArrayRef = Arc::new(BinaryArray::from(vec![b"ab".as_slice()]));
        let short: ArrayRef = Arc::new(BinaryViewArray::from(vec![b"a".as_slice()]));
        let fixed = parse(r#"{"type":"fixed","name":"f","size":2}"#);
        assert!(cell_bytes(&fixed, &ok).is_ok());
        assert!(cell_bytes(&fixed, &plain).is_ok());
        assert!(cell_bytes(&fixed, &short).is_err());
    }

    #[test]
    fn put_scalar_writes_times_and_millis_timestamps() {
        let t32: ArrayRef = Arc::new(Time32MillisecondArray::from(vec![1]));
        let t64: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![2]));
        assert!(
            cell_bytes(
                &parse(r#"{"type":"int","logicalType":"time-millis"}"#),
                &t32
            )
            .is_ok()
        );
        assert!(
            cell_bytes(
                &parse(r#"{"type":"long","logicalType":"time-micros"}"#),
                &t64
            )
            .is_ok()
        );
        let ms: ArrayRef =
            Arc::new(arrow_array::TimestampMillisecondArray::from(vec![3]).with_timezone("UTC"));
        let ntz: ArrayRef = Arc::new(arrow_array::TimestampMillisecondArray::from(vec![3]));
        let ts = parse(r#"{"type":"long","logicalType":"timestamp-millis"}"#);
        let local = parse(r#"{"type":"long","logicalType":"local-timestamp-millis"}"#);
        assert!(cell_bytes(&ts, &ms).is_ok());
        assert!(cell_bytes(&local, &ntz).is_ok());
        // TIMESTAMP and TIMESTAMP_NTZ never cross (`IncompatibleSchemaException` in Spark).
        assert!(cell_bytes(&ts, &ntz).is_err());
        assert!(cell_bytes(&local, &ms).is_err());
    }

    #[test]
    fn put_scalar_needs_the_records_fields_and_list_shapes() {
        // A batch without the record's field fails, naming it.
        let record = parse(
            r#"{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"int"}]}"#,
        );
        let half = arrow_array::StructArray::new(
            arrow_schema::Fields::from(vec![arrow_schema::Field::new("a", DataType::Int32, true)]),
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
            None,
        );
        let half: ArrayRef = Arc::new(half);
        let e = cell_bytes(&record, &half).unwrap_err();
        assert!(e.to_string().contains('b'), "{e}");
        // A `large` list and a fixed-size list hold the items like a list.
        let items: ArrayRef = Arc::new(arrow_array::LargeListArray::new(
            Arc::new(arrow_schema::Field::new("element", DataType::Int32, false)),
            arrow_buffer::OffsetBuffer::new(vec![0_i64, 2].into()),
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            None,
        ));
        assert!(cell_bytes(&parse(r#"{"type":"array","items":"int"}"#), &items).is_ok());
        let fixed_items: ArrayRef = Arc::new(arrow_array::FixedSizeListArray::new(
            Arc::new(arrow_schema::Field::new("element", DataType::Int32, false)),
            2,
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            None,
        ));
        assert!(cell_bytes(&parse(r#"{"type":"array","items":"int"}"#), &fixed_items).is_ok());
    }

    #[test]
    fn put_scalar_resolves_enums_by_symbol() {
        let schema = parse(r#"{"type":"enum","name":"e","symbols":["A","B"]}"#);
        let ok: ArrayRef = Arc::new(StringViewArray::from(vec!["B"]));
        let mut out = Vec::new();
        put_cell(&mut out, &schema, &ok, 0).unwrap();
        // One is the index of `B`.
        assert_eq!(out, vec![2]);
        let bad: ArrayRef = Arc::new(StringViewArray::from(vec!["Z"]));
        assert!(cell_bytes(&schema, &bad).is_err());
    }

    #[test]
    fn put_scalar_refuses_a_value_of_another_type() {
        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        let e = cell_bytes(&parse(r#""int""#), &bools).unwrap_err();
        let message = e.to_string();
        assert!(message.contains("Boolean"), "{message}");
        assert!(message.contains("int"), "{message}");
    }

    #[test]
    fn rescale_keeps_zero_and_rejects_unrepresentable_decimals() {
        assert_eq!(rescale(0, 9, 2, 4).unwrap(), 0);
        // Non-zero dropped digits fail, as does a value past the precision.
        assert!(rescale(15, 1, 0, 4).is_err());
        assert!(rescale(10_000, 0, 0, 4).is_err());
        // Down-scaling exact tens passes.
        assert_eq!(rescale(1_500, 2, 0, 4).unwrap(), 15);
    }
}
