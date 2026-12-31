// SPDX-License-Identifier: Apache-2.0
//! ORC as a [`FileFormat`]: the ported reader driven sans-IO. Every byte comes through the
//! [`IoContext`]: one tail read (two when the footer is larger) feeds the reader's own
//! `read_metadata` through a [`Window`] of the file, and each stripe is one [`ScanUnit`] whose
//! bytes the decoder asks for with [`Step::NeedData`]. A stripe belongs to the split holding its
//! byte midpoint. Selections and `_metadata.row_index` are honoured from the file row positions
//! each stripe emits; no statistics pruning yet.
//!
//! Types: Spark's `OrcUtils` names. TIMESTAMP and TIMESTAMP WITH LOCAL TIME ZONE are read as
//! Spark's `timestamp` (microseconds, UTC instants); TIMESTAMP's writer wall time is taken in
//! the stripe's writer time zone, as orc-rust does (the Spark golden decides; see the F7
//! handoff).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow_array::types::{
    Decimal64Type, DurationMicrosecondType, IntervalYearMonthType, Time64NanosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Decimal128Array, FixedSizeBinaryArray,
    Int32Array, Int64Array, LargeListArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StringArray, StringViewArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{
    DataType as ArrowType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use bytes::{Buf, Bytes};
use futures::future::BoxFuture;

use super::array_decoder::NaiveStripeDecoder;
use super::footer_columns;
use super::projection::ProjectionMask;
use super::proto::PostScript;
use super::proto::wire::Decode;
use super::reader::ChunkReader;
use super::reader::metadata::{FileMetadata as OrcFileMetadata, read_metadata};
use super::row_selection::RowSelection as OrcSelection;
use super::schema::{
    ArrowSchemaOptions, CATALYST_TYPE, ICEBERG_BINARY_TYPE, RootDataType, TimestampPrecision,
};
use super::stripe::Stripe;
use crate::error::{FormatError, FormatResult, unsupported};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, ScanUnit,
    ScanUnitMetrics, Splittable, Step, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionSchema, OptionSpec};
use crate::request::{ColumnPath, Projector, ROW_INDEX_COLUMN, ScanRequest};
use crate::schema_map::BY_POSITION_KEY;
use crate::stats::{ColumnStatistics, FileStatistics, Precision};

/// Rows per emitted batch.
const BATCH_ROWS: usize = 4096;

/// The first tail read: what the reader's `read_metadata` reads first.
const FIRST_TAIL: u64 = 16 << 10;

/// The largest file tail (postscript, footer and metadata) read.
const MAX_TAIL: u64 = 256 << 20;

/// The zone Spark's `timestamp` values are labelled with.
const UTC: &str = "UTC";

/// ORC's read options: none of its own yet (`mergeSchema` is the framework's).
static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "orc",
    options: &[] as &[OptionSpec],
});

fn corrupt_footer(reason: impl Into<String>) -> FormatError {
    FormatError::CorruptFooter(reason.into())
}

fn corrupt(reason: impl Into<String>) -> FormatError {
    FormatError::Corrupt(reason.into())
}

/// A failure decoding a stripe's values: Spark's class where Spark fails the same read with one
/// of its own (a decimal wider than its column), otherwise a corrupt file.
fn decode_error(e: super::error::OrcError) -> FormatError {
    match e {
        super::error::OrcError::DecimalOutOfRange {
            rounded,
            original,
            precision,
            scale,
        } => FormatError::Other(
            krishiv_common::error::NumericValueOutOfRangeWithoutSuggestion {
                rounded_value: rounded,
                original_value: original,
                precision: precision.to_string(),
                scale: scale.to_string(),
            }
            .into(),
        ),
        // Krishiv: a stripe's dictionaries or a footer past their limit are resource limits
        // too, not a corrupt file (reviews of d53ccab35 and c9dac0d71).
        super::error::OrcError::RowTooLarge { limit, .. }
        | super::error::OrcError::DictionaryTooLarge { limit, .. }
        | super::error::OrcError::FooterTooLarge { limit, .. } => FormatError::RowTooLarge {
            format: "ORC",
            limit,
        },
        e => corrupt(e.to_string()),
    }
}

/// A footer past a limit is a resource limit (`ignoreCorruptFiles` does not skip the
/// file); any other failure to read it is a corrupt footer.
fn footer_error(e: super::error::OrcError) -> FormatError {
    match e {
        super::error::OrcError::FooterTooLarge { .. } => decode_error(e),
        e => corrupt_footer(e.to_string()),
    }
}

/// Bytes of the file from `start`, read by the ported reader as the whole file (`len` bytes).
/// A read outside the window is an `UnexpectedEof`.
struct Window {
    start: u64,
    bytes: Bytes,
    len: u64,
}

impl ChunkReader for Window {
    type T = bytes::buf::Reader<Bytes>;

    fn len(&self) -> u64 {
        self.len
    }

    fn get_read(&self, offset_from_start: u64) -> std::io::Result<Self::T> {
        let at = offset_from_start
            .checked_sub(self.start)
            .and_then(|at| usize::try_from(at).ok())
            .filter(|&at| at <= self.bytes.len())
            .ok_or(std::io::ErrorKind::UnexpectedEof)?;
        Ok(self.bytes.slice(at..).reader())
    }

    /// A slice of the stripe bytes, not a copy: the stripe is the only buffer the scan
    /// reserved while it decodes.
    fn get_bytes(&self, offset_from_start: u64, length: u64) -> std::io::Result<Bytes> {
        let at = offset_from_start
            .checked_sub(self.start)
            .and_then(|at| usize::try_from(at).ok());
        let end = at
            .zip(usize::try_from(length).ok())
            .and_then(|(at, n)| at.checked_add(n));
        match (at, end) {
            (Some(at), Some(end)) if end <= self.bytes.len() => Ok(self.bytes.slice(at..end)),
            _ => Err(std::io::ErrorKind::UnexpectedEof.into()),
        }
    }
}

/// One stripe: its bytes and rows.
#[derive(Debug, Clone)]
struct StripeUnit {
    bytes: Range<u64>,
    first_row: u64,
    rows: u64,
}

/// A file's metadata: the reader's, the Spark schema and the stripes.
#[derive(Debug)]
pub(crate) struct OrcMetadata {
    file: OrcFileMetadata,
    size: u64,
    arrow: SchemaRef,
    stripes: Vec<StripeUnit>,
    /// Whether the file belongs to an Iceberg table (its fields carry their ids).
    iceberg: bool,
}

impl FileMetadata for OrcMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow)
    }

    fn statistics(&self) -> FileStatistics {
        FileStatistics {
            rows: Precision::Exact(self.file.number_of_rows()),
            bytes: Precision::Exact(self.size),
            ..FileStatistics::default()
        }
    }

    fn heap_size(&self) -> usize {
        let columns = self.file.column_file_statistics().len();
        let fields = self
            .arrow
            .fields()
            .iter()
            .map(|f| f.name().len() + 64)
            .sum::<usize>();
        size_of::<Self>()
            + self.stripes.len() * (size_of::<StripeUnit>() + 128 + columns * 64)
            + columns * 128
            + fields
    }

    fn unit_count(&self) -> Option<u64> {
        u64::try_from(self.stripes.len()).ok()
    }

    fn column_sizes(&self) -> Vec<(ColumnPath, u64)> {
        footer_columns::column_sizes(
            self.file.root_data_type(),
            self.file.column_file_statistics(),
        )
    }

    fn footer_columns(&self) -> Vec<ColumnStatistics> {
        footer_columns::footer_columns(
            self.file.root_data_type(),
            self.file.column_file_statistics(),
            self.file.number_of_rows(),
        )
    }
}

/// The Arrow schema the reader decodes `root` into (microsecond timestamps), with the field ids
/// of an Iceberg table's file when `iceberg` is set.
fn native_schema(root: &RootDataType, iceberg: bool) -> Schema {
    let options = ArrowSchemaOptions::new()
        .with_timestamp_precision(TimestampPrecision::Microsecond)
        .with_iceberg(iceberg);
    root.create_arrow_schema_with_options(&HashMap::new(), &options)
}

/// The engine type of a decoded type: strings and binary as views, decimals on their carrier,
/// every ORC timestamp an instant labelled UTC, and the type Spark recorded in a column's
/// `spark.sql.catalyst.type` attribute (`OrcUtils.toCatalystType`): TIMESTAMP_NTZ on a LONG of
/// microseconds, ANSI intervals on an INT of months or a LONG of microseconds, TIME on a LONG
/// of nanoseconds since midnight.
fn spark_type(dt: &ArrowType) -> FormatResult<ArrowType> {
    Ok(match dt {
        ArrowType::Utf8 => ArrowType::Utf8View,
        ArrowType::Binary => ArrowType::BinaryView,
        ArrowType::Decimal128(p, s) if *p <= krishiv_types::arrow::DECIMAL64_MAX_PRECISION => {
            ArrowType::Decimal64(*p, *s)
        }
        ArrowType::Timestamp(unit, _) => ArrowType::Timestamp(*unit, Some(UTC.into())),
        ArrowType::Struct(fields) => ArrowType::Struct(spark_fields(fields)?),
        ArrowType::List(f) => ArrowType::List(spark_field(f)?),
        ArrowType::LargeList(f) => ArrowType::LargeList(spark_field(f)?),
        ArrowType::Map(f, sorted) => ArrowType::Map(spark_field(f)?, *sorted),
        other => other.clone(),
    })
}

/// The bytes of a uuid, which Iceberg stores as an ORC BINARY.
const UUID_WIDTH: i32 = 16;

fn spark_field(f: &FieldRef) -> FormatResult<FieldRef> {
    let mut ty = spark_type(f.data_type())?;
    let mut metadata = f.metadata().clone();
    if metadata.remove(ICEBERG_BINARY_TYPE).is_some() {
        ty = ArrowType::FixedSizeBinary(UUID_WIDTH);
    }
    let Some(attr) = metadata.remove(CATALYST_TYPE) else {
        return Ok(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(ty)
                .with_metadata(metadata),
        ));
    };
    let spark = krishiv_types::parse_data_type(&attr)
        .map_err(|e| corrupt(format!("an unreadable {CATALYST_TYPE} attribute: {e}")))?;
    let tagged = spark.to_arrow_field(f.name(), f.is_nullable());
    let fits = tagged.data_type() == &ty
        || matches!(
            (&ty, tagged.data_type()),
            (
                ArrowType::Int64,
                ArrowType::Timestamp(TimeUnit::Microsecond, None)
                    | ArrowType::Duration(TimeUnit::Microsecond)
                    | ArrowType::Time64(TimeUnit::Nanosecond)
            ) | (
                ArrowType::Int32,
                ArrowType::Interval(IntervalUnit::YearMonth)
            )
        );
    if !fits {
        return Err(FormatError::Other(unsupported(format!(
            "the ORC column {} of type {ty} that Spark typed {attr}",
            f.name()
        ))));
    }
    metadata.extend(tagged.metadata().clone());
    Ok(Arc::new(
        f.as_ref()
            .clone()
            .with_data_type(tagged.data_type().clone())
            .with_metadata(metadata),
    ))
}

fn spark_fields(fields: &Fields) -> FormatResult<Fields> {
    fields.iter().map(spark_field).collect()
}

/// `array` labelled with `to`, a type [`spark_type`] made from its own (same layout).
fn retype(array: ArrayRef, to: &ArrowType) -> FormatResult<ArrayRef> {
    if array.data_type() == to {
        return Ok(array);
    }
    let mismatch = || corrupt(format!("an ORC {} column read as {to}", array.data_type()));
    let built: Result<ArrayRef, arrow_schema::ArrowError> = match to {
        ArrowType::Utf8View => {
            let a = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(mismatch)?;
            Ok(Arc::new(StringViewArray::from(a)))
        }
        ArrowType::BinaryView => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(mismatch)?;
            Ok(Arc::new(BinaryViewArray::from(a)))
        }
        ArrowType::FixedSizeBinary(width) => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(mismatch)?;
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(a.iter(), *width)
                .map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::Decimal64(p, s) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(mismatch)?;
            // ORC does not bound a value by the column's precision: one past 18 digits does not
            // fit the carrier.
            a.try_unary::<_, Decimal64Type, _>(|v| {
                i64::try_from(v).map_err(|_| {
                    arrow_schema::ArrowError::ComputeError(format!(
                        "the decimal {v} does not fit decimal({p},{s})"
                    ))
                })
            })
            .and_then(|a| a.with_precision_and_scale(*p, *s))
            .map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::Timestamp(TimeUnit::Microsecond, None)
        | ArrowType::Duration(TimeUnit::Microsecond)
        | ArrowType::Time64(TimeUnit::Nanosecond)
            if array.data_type() == &ArrowType::Int64 =>
        {
            let a = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(mismatch)?;
            Ok(match to {
                ArrowType::Duration(_) => {
                    Arc::new(a.reinterpret_cast::<DurationMicrosecondType>()) as ArrayRef
                }
                // Spark 4.2 writes TIME(p) as nanoseconds since midnight in a LONG.
                ArrowType::Time64(_) => {
                    Arc::new(a.reinterpret_cast::<Time64NanosecondType>()) as ArrayRef
                }
                _ => Arc::new(a.reinterpret_cast::<TimestampMicrosecondType>()),
            })
        }
        ArrowType::Interval(IntervalUnit::YearMonth) => {
            let a = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(mismatch)?;
            Ok(Arc::new(a.reinterpret_cast::<IntervalYearMonthType>()))
        }
        ArrowType::Timestamp(TimeUnit::Microsecond, tz) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(mismatch)?;
            Ok(Arc::new(a.clone().with_timezone_opt(tz.clone())))
        }
        ArrowType::Struct(fields) => {
            let s = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(mismatch)?;
            let columns = s
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(c, f)| retype(Arc::clone(c), f.data_type()))
                .collect::<FormatResult<Vec<_>>>()?;
            StructArray::try_new(fields.clone(), columns, s.nulls().cloned())
                .map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::List(f) => {
            let l = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(mismatch)?;
            let values = retype(Arc::clone(l.values()), f.data_type())?;
            ListArray::try_new(
                Arc::clone(f),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            )
            .map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::LargeList(f) => {
            let l = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(mismatch)?;
            let values = retype(Arc::clone(l.values()), f.data_type())?;
            LargeListArray::try_new(
                Arc::clone(f),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            )
            .map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::Map(f, sorted) => {
            let m = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(mismatch)?;
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = retype(entries, f.data_type())?;
            let entries = entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(mismatch)?
                .clone();
            MapArray::try_new(
                Arc::clone(f),
                m.offsets().clone(),
                entries,
                m.nulls().cloned(),
                *sorted,
            )
            .map(|a| Arc::new(a) as ArrayRef)
        }
        _ => return Err(mismatch()),
    };
    built.map_err(|e| corrupt(format!("an invalid ORC column: {e}")))
}

/// Reads the file's tail and metadata; `iceberg` says whether the file belongs to an Iceberg
/// table, whose field ids its schema then carries.
pub(crate) async fn read_meta(
    io: &IoContext,
    file: &FileRef,
    iceberg: bool,
) -> FormatResult<OrcMetadata> {
    if file.size == 0 {
        return Err(corrupt_footer("an empty file is not an ORC file"));
    }
    let tail = io.get_tail(file, FIRST_TAIL).await?;
    let n = tail.bytes.len();
    let ps_len = usize::from(
        *tail
            .bytes
            .last()
            .ok_or_else(|| corrupt_footer("no postscript length"))?,
    );
    let ps = n
        .checked_sub(1 + ps_len)
        .and_then(|at| tail.bytes.get(at..n - 1))
        .ok_or_else(|| corrupt_footer("the postscript does not fit the file"))?;
    let ps = PostScript::decode(ps).map_err(|e| corrupt_footer(format!("the postscript: {e}")))?;
    if ps.magic.as_deref() != Some("ORC") {
        return Err(corrupt_footer("no ORC magic in the postscript"));
    }
    let sections = ps
        .footer_length
        .unwrap_or(0)
        .checked_add(ps.metadata_length.unwrap_or(0))
        .and_then(|s| s.checked_add(1 + ps_len as u64))
        .filter(|&s| s <= file.size)
        .ok_or_else(|| corrupt_footer("the footer and metadata do not fit the file"))?;
    let want = sections.max(FIRST_TAIL).min(file.size);
    if want > MAX_TAIL {
        return Err(corrupt_footer(format!(
            "a {want}-byte file tail is larger than {MAX_TAIL} bytes"
        )));
    }
    let mut window = if want > n as u64 {
        let missing = file.size - want..tail.start;
        let held = io
            .get_ranges_held(file, std::slice::from_ref(&missing))
            .await?;
        let head = held
            .first()
            .filter(|b| b.len() as u64 == missing.end - missing.start)
            .ok_or_else(|| corrupt_footer("the footer read came back short"))?;
        let mut whole = Vec::with_capacity(head.len() + n);
        whole.extend_from_slice(head);
        whole.extend_from_slice(&tail.bytes);
        Window {
            start: missing.start,
            bytes: whole.into(),
            len: file.size,
        }
    } else {
        Window {
            start: tail.start,
            bytes: tail.bytes.clone(),
            len: file.size,
        }
    };
    let meta = read_metadata(&mut window).map_err(footer_error)?;
    let mut stripes = Vec::with_capacity(meta.stripe_metadatas().len());
    let mut first_row = 0_u64;
    // Krishiv: stripes hold bytes and follow each other, so there are at most as many as the
    // file has bytes (review of b59ea8cc3, P1).
    let mut previous_end = 0_u64;
    for s in meta.stripe_metadatas() {
        if s.offset() < previous_end {
            return Err(corrupt_footer("stripes overlap or go backwards"));
        }
        let end = s
            .offset()
            .checked_add(s.index_length())
            .and_then(|e| e.checked_add(s.data_length()))
            .and_then(|e| e.checked_add(s.footer_length()))
            .filter(|&e| e <= file.size)
            .ok_or_else(|| corrupt_footer("a stripe lies outside the file"))?;
        if end == s.offset() {
            return Err(corrupt_footer("a stripe holds no bytes"));
        }
        previous_end = end;
        stripes.push(StripeUnit {
            bytes: s.offset()..end,
            first_row,
            rows: s.number_of_rows(),
        });
        first_row = first_row
            .checked_add(s.number_of_rows())
            .ok_or_else(|| corrupt_footer("the stripes' row counts overflow"))?;
    }
    let native = native_schema(meta.root_data_type(), iceberg);
    let mut arrow = Schema::new(spark_fields(native.fields())?);
    // Hive before 2.0 wrote no column names: Spark reads such a file by position.
    if !arrow.fields().is_empty()
        && arrow.fields().iter().all(|f| {
            f.name()
                .strip_prefix("_col")
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        })
    {
        arrow
            .metadata
            .insert(BY_POSITION_KEY.to_owned(), "true".to_owned());
    }
    let arrow = Arc::new(arrow);
    Ok(OrcMetadata {
        file: meta,
        size: file.size,
        arrow,
        stripes,
        iceberg,
    })
}

/// Apache ORC files (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct OrcFormat;

impl FileFormat for OrcFormat {
    fn name(&self) -> &'static str {
        "orc"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::Yes);
        c.self_describing = true;
        c.row_index = true;
        c.selection = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        ".orc".to_owned()
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(async move {
            let m = read_meta(io, file, false).await?;
            Ok(Arc::new(m) as Arc<dyn FileMetadata>)
        })
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let any: &dyn std::any::Any = m;
        let meta = any
            .downcast_ref::<OrcMetadata>()
            .ok_or_else(|| corrupt("not ORC metadata"))?;
        let mut plan = UnitPlan::default();
        for (index, s) in meta.stripes.iter().enumerate() {
            if !split.owns(&s.bytes) {
                continue;
            }
            plan.owned += 1;
            plan.units.push(ScanUnit {
                index,
                first_row: s.first_row,
                rows: s.rows,
                bytes: s.bytes.clone(),
            });
        }
        Ok(plan)
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(async move {
            let any: Arc<dyn std::any::Any + Send + Sync> = m;
            let meta = any
                .downcast::<OrcMetadata>()
                .map_err(|_| corrupt("not ORC metadata"))?;
            let d = OrcDecoder::new(meta, units, req)?;
            Ok(Box::new(d) as Box<dyn Decoder>)
        })
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Err(FormatError::Other(unsupported(
            "writing the orc format",
        )))))
    }

    fn check_write(&self, _schema: &SchemaRef, _o: &FormatOptions) -> FormatResult<()> {
        Err(FormatError::Other(unsupported("writing the orc format")))
    }
}

/// The stripe being read.
struct Open {
    /// `None` when no column is read (row counts only).
    decoder: Option<NaiveStripeDecoder>,
    /// File rows still to emit, in order.
    rows: VecDeque<Range<u64>>,
    /// The stripe's bytes, held until it is read.
    bytes: usize,
    /// The stripe's decoding estimate ([`OrcDecoder::decode_bytes`]).
    decode: usize,
}

/// The streams of one column that each hold a decompressed block while it is decoded: PRESENT,
/// DATA and LENGTH or SECONDARY (a dictionary's streams are read whole when the stripe opens and
/// sit in the stripe's bytes, so they are not counted again).
const STREAMS_PER_COLUMN: usize = 3;

/// The widest fixed Arrow slot a column's value takes in a batch: a string view or a decimal.
const ARROW_SLOT_BYTES: usize = 16;

/// How many times its stored bytes a row is guessed to take decoded, for a stripe's first batch:
/// a compressed row inflates, and an Arrow value is wider than its encoding.
const FIRST_BATCH_INFLATION: u64 = 8;

/// The rows of a stripe's first batch: as many as fit the decoder's target at the stripe's
/// stored bytes per row times [`FIRST_BATCH_INFLATION`] plus a slot per column, so a stripe of
/// large rows starts with a small batch; later batches follow what they measure.
fn first_rows(unit: &ScanUnit, leaves: usize) -> usize {
    let stored = (unit.bytes.end - unit.bytes.start).div_ceil(unit.rows.max(1));
    let per_row = stored
        .saturating_mul(FIRST_BATCH_INFLATION)
        .saturating_add((ARROW_SLOT_BYTES as u64).saturating_mul(leaves as u64));
    crate::orc::array_decoder::next_rows(usize::try_from(per_row).unwrap_or(usize::MAX), BATCH_ROWS)
}

/// The decoder of one split's stripes.
struct OrcDecoder {
    meta: Arc<OrcMetadata>,
    units: Vec<ScanUnit>,
    next: usize,
    pending: BTreeMap<u64, Bytes>,
    pending_bytes: usize,
    open: Option<Open>,
    /// The projected root columns, in file order.
    projected: RootDataType,
    /// Whether any column is read.
    columns: bool,
    /// The ORC columns read (every projected column and its children).
    leaves: usize,
    /// The schema the reader decodes into and the Spark schema of the same columns.
    native: SchemaRef,
    spark: SchemaRef,
    selection: Option<crate::RowSelection>,
    row_index: bool,
    projector: Projector,
    metrics: ScanUnitMetrics,
    done: bool,
}

impl OrcDecoder {
    fn new(meta: Arc<OrcMetadata>, units: UnitPlan, req: &ScanRequest) -> FormatResult<Self> {
        let roots: Vec<&str> = req
            .projection
            .iter()
            .map(crate::request::ColumnPath::root)
            .collect();
        let root = meta.file.root_data_type();
        let projected = root.project(&ProjectionMask::named_roots(root, &roots));
        let native = Arc::new(native_schema(&projected, meta.iceberg));
        let spark = Arc::new(Schema::new(spark_fields(native.fields())?));
        let metrics = ScanUnitMetrics {
            units: units.units.len() as u64,
            ..ScanUnitMetrics::default()
        };
        let leaves = projected
            .children()
            .iter()
            .map(|c| c.data_type().all_indices().len())
            .sum();
        Ok(Self {
            columns: !projected.children().is_empty(),
            leaves,
            meta,
            units: units.units,
            next: 0,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            open: None,
            projected,
            native,
            spark,
            selection: req.selection.clone(),
            row_index: req.metadata_cols.row_index,
            projector: Projector::new(&req.projection),
            metrics,
            done: false,
        })
    }

    /// What decoding `unit` holds beyond its bytes: one decompressed block per stream of each
    /// column read, and one output batch: per row the stripe's average stored width plus an
    /// Arrow slot per column ([`ARROW_SLOT_BYTES`]). ORC records
    /// no uncompressed sizes, so for a compressed file the batch is a lower bound; the block size
    /// comes from the postscript and is clamped to the 23-bit chunk length. An estimate to
    /// reserve, saturating.
    fn decode_bytes(&self, unit: &ScanUnit) -> usize {
        if !self.columns {
            return 0;
        }
        let blocks = self
            .meta
            .file
            .compression()
            .map_or(0, |c| c.max_block_size())
            .saturating_mul(STREAMS_PER_COLUMN)
            .saturating_mul(self.leaves);
        let rows = unit.rows.max(1);
        let stored = (unit.bytes.end - unit.bytes.start).div_ceil(rows);
        let slots = (ARROW_SLOT_BYTES as u64).saturating_mul(self.leaves as u64);
        let batch = stored
            .saturating_add(slots)
            .saturating_mul((BATCH_ROWS as u64).min(rows));
        blocks.saturating_add(usize::try_from(batch).unwrap_or(usize::MAX))
    }

    /// The file rows of `unit` to read, in order.
    fn rows_of(&self, unit: &ScanUnit) -> VecDeque<Range<u64>> {
        let all = unit.first_row..unit.first_row.saturating_add(unit.rows);
        match &self.selection {
            None => VecDeque::from([all]),
            Some(s) => s
                .ranges()
                .iter()
                .filter_map(|r| {
                    let start = r.start.max(all.start);
                    let end = r.end.min(all.end);
                    (start < end).then_some(start..end)
                })
                .collect(),
        }
    }

    fn has(&self, range: &Range<u64>) -> bool {
        self.pending
            .get(&range.start)
            .is_some_and(|b| b.len() as u64 == range.end - range.start)
    }

    /// Opens `unit` from its pushed bytes.
    fn open_unit(&mut self, unit: &ScanUnit, rows: VecDeque<Range<u64>>) -> FormatResult<()> {
        let bytes = self
            .pending
            .remove(&unit.bytes.start)
            .ok_or_else(|| corrupt("a stripe's bytes were not pushed"))?;
        self.pending_bytes = self.pending_bytes.saturating_sub(bytes.len());
        let info = self
            .meta
            .file
            .stripe_metadatas()
            .get(unit.index)
            .ok_or_else(|| corrupt("a stripe index outside the file"))?;
        let held = bytes.len();
        let mut window = Window {
            start: unit.bytes.start,
            bytes,
            len: self.meta.size,
        };
        let stripe = Stripe::new(&mut window, &self.meta.file, &self.projected, info)
            .map_err(|e| corrupt(e.to_string()))?;
        let selection = self.selection.as_ref().map(|_| {
            let base = unit.first_row;
            let total = usize::try_from(unit.rows).unwrap_or(usize::MAX);
            OrcSelection::from_consecutive_ranges(
                rows.iter().map(|r| {
                    let at = |x: u64| usize::try_from(x - base).unwrap_or(usize::MAX);
                    at(r.start)..at(r.end)
                }),
                total,
            )
        });
        let decoder = NaiveStripeDecoder::new_with_selection(
            stripe,
            Arc::clone(&self.native),
            BATCH_ROWS,
            selection,
        )
        .map_err(decode_error)?
        .with_first_rows(first_rows(unit, self.leaves));
        let decode = self.decode_bytes(unit);
        self.open = Some(Open {
            decoder: Some(decoder),
            rows,
            bytes: held,
            decode,
        });
        Ok(())
    }

    /// The next `n` file rows of the open stripe.
    fn take_rows(rows: &mut VecDeque<Range<u64>>, n: usize) -> FormatResult<Vec<i64>> {
        let mut out = Vec::with_capacity(n);
        while out.len() < n {
            let Some(r) = rows.front_mut() else {
                return Err(corrupt("a stripe decoded more rows than it holds"));
            };
            let take = (r.end - r.start).min((n - out.len()) as u64);
            out.extend((r.start..r.start + take).map(|x| i64::try_from(x).unwrap_or(i64::MAX)));
            r.start += take;
            if r.start == r.end {
                rows.pop_front();
            }
        }
        Ok(out)
    }

    /// `batch` (decoded columns, `n` rows) in the file-level output schema.
    fn emit(&mut self, batch: Option<RecordBatch>, positions: Vec<i64>) -> FormatResult<Step> {
        let n = positions.len();
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        let full = match batch {
            Some(b) => {
                let columns = b
                    .columns()
                    .iter()
                    .zip(self.spark.fields().iter())
                    .map(|(c, f)| retype(Arc::clone(c), f.data_type()))
                    .collect::<FormatResult<Vec<_>>>()?;
                RecordBatch::try_new_with_options(Arc::clone(&self.spark), columns, &options)
            }
            None => RecordBatch::try_new_with_options(Arc::clone(&self.spark), vec![], &options),
        }
        .map_err(|e| corrupt(format!("an invalid batch: {e}")))?;
        let mut out = self.projector.project(&full).map_err(FormatError::Other)?;
        if self.row_index {
            let mut fields: Vec<FieldRef> = out.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new(
                ROW_INDEX_COLUMN,
                ArrowType::Int64,
                false,
            )));
            let mut columns = out.columns().to_vec();
            columns.push(Arc::new(Int64Array::from(positions)));
            out = RecordBatch::try_new_with_options(
                Arc::new(Schema::new_with_metadata(
                    fields,
                    out.schema().metadata().clone(),
                )),
                columns,
                &options,
            )
            .map_err(|e| corrupt(format!("an invalid batch: {e}")))?;
        }
        self.metrics.rows += n as u64;
        Ok(Step::Batch(out))
    }
}

impl Decoder for OrcDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        loop {
            if self.done {
                return Ok(Step::Done);
            }
            if let Some(open) = &mut self.open {
                match &mut open.decoder {
                    Some(decoder) => match decoder.next() {
                        Some(batch) => {
                            let batch = batch.map_err(decode_error)?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let positions = Self::take_rows(&mut open.rows, batch.num_rows())?;
                            return self.emit(Some(batch), positions);
                        }
                        None => {
                            self.open = None;
                        }
                    },
                    None => {
                        let left: u64 = open.rows.iter().map(|r| r.end - r.start).sum();
                        if left == 0 {
                            self.open = None;
                            continue;
                        }
                        let n = usize::try_from(left).unwrap_or(BATCH_ROWS).min(BATCH_ROWS);
                        let positions = Self::take_rows(&mut open.rows, n)?;
                        return self.emit(None, positions);
                    }
                }
                continue;
            }
            let Some(unit) = self.units.get(self.next).cloned() else {
                self.done = true;
                return Ok(Step::Done);
            };
            let rows = self.rows_of(&unit);
            if rows.is_empty() {
                self.next += 1;
                continue;
            }
            if !self.columns {
                self.next += 1;
                self.open = Some(Open {
                    decoder: None,
                    rows,
                    bytes: 0,
                    decode: 0,
                });
                continue;
            }
            if !self.has(&unit.bytes) {
                return Ok(Step::NeedData(vec![unit.bytes.clone()]));
            }
            self.next += 1;
            self.open_unit(&unit, rows)?;
        }
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (r, b) in data {
            if r.start > r.end || b.len() as u64 != r.end - r.start {
                return Err(FormatError::Other(crate::error::internal(format!(
                    "pushed {} bytes for the range {r:?}",
                    b.len()
                ))));
            }
            self.pending_bytes += b.len();
            self.metrics.bytes_pushed += b.len() as u64;
            self.pending.insert(r.start, b);
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        if !self.columns {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut bytes = 0_u64;
        for unit in self.units.get(self.next..).unwrap_or_default() {
            bytes += unit.bytes.end - unit.bytes.start;
            if bytes > max_bytes {
                break;
            }
            if !self.has(&unit.bytes) && !self.rows_of(unit).is_empty() {
                out.push(unit.bytes.clone());
            }
        }
        out
    }

    fn buffered_bytes(&self) -> usize {
        self.pending_bytes + self.open.as_ref().map_or(0, |o| o.bytes)
    }

    fn working_bytes(&self) -> usize {
        // Krishiv: what the last batch and the stripe's dictionaries took, when more than the
        // estimate, so the share follows a stripe of large rows (review of b59ea8cc3, finding 2).
        self.open.as_ref().map_or(0, |o| {
            o.decoder
                .as_ref()
                .map_or(o.decode, |d| o.decode.max(d.decoded_bytes()))
        })
    }

    fn next_decode_bytes(&self) -> usize {
        self.units
            .get(self.next)
            .map_or(0, |u| self.decode_bytes(u))
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
