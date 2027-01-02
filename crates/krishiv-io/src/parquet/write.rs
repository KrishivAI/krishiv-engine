// SPDX-License-Identifier: Apache-2.0
//! The Parquet writer (P2-T082a): arrow-rs's `ArrowWriter` over an
//! in-memory buffer that the framework drains and uploads (the sans-IO
//! [`Encoder`], ADR 0014). No custom encoders.
//!
//! - **Spark's settings and file names.** The codec comes from the
//!   `compression` option, then `parquet.compression`, then
//!   `spark.sql.parquet.compression.codec` (default `snappy`), and names the
//!   file as parquet-mr does (`.snappy.parquet`, `.zstd.parquet`, ...).
//!   `parquet.block.size` (128 MiB) bounds a row group by its encoded size,
//!   `parquet.page.size` a page, as in parquet-mr.
//! - **Page indexes are always written** (column and offset indexes, E08).
//!   Column-index bounds are truncated at 64 bytes, as parquet-mr; footer
//!   bounds at 4 KiB (parquet-mr drops longer ones; arrow-rs truncates them
//!   and marks them inexact, which readers treat as such), so huge values
//!   cannot bloat the footer.
//! - **Footer metadata:** `org.apache.spark.version` (below), Spark's own
//!   schema JSON (`org.apache.spark.sql.parquet.row.metadata`, the only place
//!   an ANSI interval's type survives) and arrow-rs's `ARROW:schema`.
//! - **Intervals** as Spark stores them: year-month in a plain `INT32`,
//!   day-time in a plain `INT64`. A calendar interval is refused, at any depth.
//! - **Strings are UTF-8.** A `string` column stored as binary (non-UTF-8
//!   bytes, tagged `krishiv.spark_type`) is refused: it can be written
//!   neither as a valid `STRING` nor as `binary` without changing its type.
//! - **Timestamps** are `INT64` microseconds by default. Spark's
//!   default is `INT96`, which has no statistics to skip data by; it is
//!   written when `outputTimestampType=INT96` asks for it ([`int96`]).
//!   `TIMESTAMP_MILLIS` rounds down as Spark does. `timestamp_ntz` is always
//!   microseconds.
//! - **Calendars.** Values are proleptic Gregorian, and the footer says so
//!   the way Spark's readers understand (`org.apache.spark.version`), so
//!   any Spark 3.x/4.x reader takes them as stored.
//!   `datetimeRebaseModeInWrite=EXCEPTION` fails on a date before
//!   1582-10-15 or a timestamp before 1900 (Spark wraps the same error in
//!   `TASK_WRITE_FAILED`; there is no cause chain yet); timestamps
//!   stored as `INT96` follow `int96RebaseModeInWrite` instead. `LEGACY` marks
//!   the file as Spark does and refuses such values (the rebase itself is
//!   not implemented), so no value is ever shifted silently.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, IntervalYearMonthType, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, LargeListArray, ListArray, MapArray, RecordBatch, StructArray,
    TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use krishiv_common::error::{
    CodecNotAvailableWithAvailableCodecsSuggestion,
    InconsistentBehaviorCrossVersionWriteAncientDatetime, KrishivUnsupportedFeature,
};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ArrowWriter, add_encoded_arrow_schema_to_metadata};
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{
    DEFAULT_CREATED_BY, EnabledStatistics, WriterProperties, WriterPropertiesBuilder, WriterVersion,
};

use super::ParquetFormat;
use super::{calendar, intervals};

mod int96;
pub(crate) mod shred;
use crate::error::{FormatError, FormatResult};
use crate::format::FileMetadata;
use crate::format::{Encoder, SPARK_FILE_VERSION, WrittenFile};
use crate::options::FormatOptions;

/// Most rows handed to arrow-rs at a time (see [`ParquetEncoder`]'s
/// `write`).
const SLICE_ROWS: usize = 4096;

/// Longest footer statistics bound, as parquet-mr's `MAX_STATS_SIZE`.
const FOOTER_BOUND_BYTES: usize = 4096;

/// Bounds of a column index entry, as parquet-mr truncates them.
const COLUMN_INDEX_TRUNCATE_LENGTH: usize = 64;

/// Spark's codec names (`ParquetOptions`) with the file name part
/// parquet-mr gives each (checked in the Spark 4.2 container).
const CODECS: &[(&str, &str)] = &[
    ("brotli", ".br"),
    ("gzip", ".gz"),
    ("lz4", ".lz4hadoop"),
    ("lz4_raw", ".lz4raw"),
    ("lzo", ".lzo"),
    ("none", ""),
    ("snappy", ".snappy"),
    ("uncompressed", ""),
    ("zstd", ".zstd"),
];

/// arrow-rs's codec for a name of [`CODECS`] (`None`: not available).
fn compression(name: &str) -> Option<Compression> {
    Some(match name {
        "none" | "uncompressed" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "gzip" => Compression::GZIP(GzipLevel::default()),
        "brotli" => Compression::BROTLI(BrotliLevel::default()),
        "lz4" => Compression::LZ4,
        "lz4_raw" => Compression::LZ4_RAW,
        // parquet-mr's default level (`parquet.compression.codec.zstd.level`).
        "zstd" => Compression::ZSTD(ZstdLevel::try_new(3).ok()?),
        _ => return None,
    })
}

/// How a write treats dates and timestamps before the calendar switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rebase {
    /// Written as they are (the default).
    Corrected,
    /// Such a value fails the write.
    Exception,
    /// The file is marked as legacy-calendar; such a value is refused.
    Legacy,
}

impl Rebase {
    fn of(o: &FormatOptions, name: &str) -> Self {
        match o.str(name).unwrap_or("CORRECTED") {
            "EXCEPTION" => Self::Exception,
            "LEGACY" => Self::Legacy,
            _ => Self::Corrected,
        }
    }

    /// Checks the values of `batch` that `which` names, written to `format`
    /// under this mode, set by `conf`.
    fn check(
        self,
        batch: &RecordBatch,
        which: calendar::Checked,
        format: &str,
        conf: &str,
    ) -> FormatResult<()> {
        if self == Self::Corrected || !batch.columns().iter().any(|c| calendar::ancient(c, which)) {
            return Ok(());
        }
        if self == Self::Legacy {
            return Err(unsupported(&format!(
                "rebasing {format} dates before 1582-10-15 or timestamps before 1900-01-01 to \
                 the legacy hybrid calendar ({conf}=LEGACY)"
            )));
        }
        Err(FormatError::Other(
            InconsistentBehaviorCrossVersionWriteAncientDatetime {
                format: format.to_owned(),
                config: format!("\"{conf}\""),
            }
            .into(),
        ))
    }
}

/// How timestamps with a time zone are stored (`outputTimestampType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredTimestamp {
    Micros,
    Millis,
    Int96,
}

/// The settings of a write, from its options.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    extension: &'static str,
    compression: Compression,
    /// `Micros` when the data has no timestamps.
    timestamps: StoredTimestamp,
    /// Whether the data has year-month intervals ([`to_stored`]).
    year_month: bool,
    /// The footer's Spark schema.
    row_metadata: Option<String>,
    /// `datetimeRebaseModeInWrite`.
    rebase: Rebase,
    /// `int96RebaseModeInWrite`.
    int96_rebase: Rebase,
    /// The session's time zone, for the footer of a legacy file.
    time_zone: String,
    /// Whether the data has dates or timestamps (values to check).
    datetimes: bool,
    block_size: usize,
    page_size: usize,
    dictionary: bool,
    version: WriterVersion,
    /// Whether variant groups get the `VARIANT(1)` annotation
    /// ([`ANNOTATE_VARIANT`]).
    annotate_variant: bool,
}

/// The write option (and, through its fallback, the session conf) that
/// says whether variant groups are annotated `VARIANT(1)`: Spark 4.1 and
/// later annotate them, Spark 4.0 does not (and its readers fail on a file
/// that does). Spark takes it as a write option too.
pub(crate) const ANNOTATE_VARIANT: &str = "spark.sql.parquet.variant.annotateLogicalType.enabled";

/// The write option, named by its session conf, of the time zone in a
/// `LEGACY` file's footer (Spark has no option for it).
pub(crate) const SESSION_TIME_ZONE: &str = "spark.sql.session.timeZone";

fn int(o: &FormatOptions, name: &str, default: usize) -> usize {
    o.int(name)
        .and_then(|v| usize::try_from(v).ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

impl Settings {
    /// The settings of a write of `schema` with `o`.
    ///
    /// # Errors
    /// `CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION` for an unknown
    /// codec; `KRISHIV_UNSUPPORTED_FEATURE` for `lzo`, and for a type
    /// that has no Parquet form.
    pub(crate) fn new(schema: &Schema, o: &FormatOptions) -> FormatResult<Self> {
        let name = o
            .str("compression")
            .or_else(|| o.str("parquet.compression"))
            .unwrap_or("snappy")
            .to_ascii_lowercase();
        let &(codec, extension) = CODECS.iter().find(|c| c.0 == name).ok_or_else(|| {
            let names: Vec<&str> = CODECS.iter().map(|c| c.0).collect();
            FormatError::Other(
                CodecNotAvailableWithAvailableCodecsSuggestion {
                    codec_name: name.clone(),
                    available_codecs: names.join(", "),
                }
                .into(),
            )
        })?;
        let compression =
            compression(codec).ok_or_else(|| unsupported(&format!("the {codec} Parquet codec")))?;
        let has =
            |f: fn(&DataType) -> bool| schema.fields().iter().any(|x| any_type(x.data_type(), f));
        let timestamps = match o.str("outputTimestampType").unwrap_or("TIMESTAMP_MICROS") {
            _ if !has(is_timestamp) => StoredTimestamp::Micros,
            "INT96" => StoredTimestamp::Int96,
            "TIMESTAMP_MILLIS" => StoredTimestamp::Millis,
            _ => StoredTimestamp::Micros,
        };
        let version = match o.str("parquet.writer.version").unwrap_or("v1") {
            "v2" | "PARQUET_2_0" => WriterVersion::PARQUET_2_0,
            _ => WriterVersion::PARQUET_1_0,
        };
        crate::error::refuse_calendar_intervals("Parquet", schema)?;
        if schema.fields().iter().any(|f| binary_string(f)) {
            return Err(unsupported(
                "writing a string column holding invalid UTF-8 to Parquet",
            ));
        }
        Ok(Self {
            extension,
            compression,
            timestamps,
            year_month: has(is_year_month),
            row_metadata: intervals::row_metadata(schema),
            rebase: Rebase::of(o, "datetimeRebaseModeInWrite"),
            int96_rebase: Rebase::of(o, "int96RebaseModeInWrite"),
            time_zone: o.str(SESSION_TIME_ZONE).unwrap_or("UTC").to_owned(),
            datetimes: has(is_datetime),
            block_size: int(o, "parquet.block.size", 128 << 20),
            page_size: int(o, "parquet.page.size", 1 << 20),
            dictionary: o.bool("parquet.enable.dictionary").unwrap_or(true),
            version,
            annotate_variant: o.bool(ANNOTATE_VARIANT).unwrap_or(true),
        })
    }

    /// The file name part of the codec (`.snappy`, `.zstd`, or nothing).
    pub(crate) fn extension(&self) -> &'static str {
        self.extension
    }

    /// Whether batches go through [`to_stored`].
    fn converts(&self) -> bool {
        self.timestamps != StoredTimestamp::Micros || self.year_month
    }

    /// Checks `batch` for values of another calendar than the file's.
    fn check_calendar(&self, batch: &RecordBatch) -> FormatResult<()> {
        const CONF: &str = "spark.sql.parquet.datetimeRebaseModeInWrite";
        const INT96_CONF: &str = "spark.sql.parquet.int96RebaseModeInWrite";
        if !self.datetimes {
            return Ok(());
        }
        if self.timestamps != StoredTimestamp::Int96 {
            return self
                .rebase
                .check(batch, calendar::Checked::All, "Parquet", CONF);
        }
        self.int96_rebase
            .check(batch, calendar::Checked::Int96, "Parquet INT96", INT96_CONF)?;
        self.rebase
            .check(batch, calendar::Checked::NotInt96, "Parquet", CONF)
    }

    /// arrow-rs's properties for these settings.
    fn properties(&self) -> WriterPropertiesBuilder {
        let mut kv = vec![KeyValue::new(
            "org.apache.spark.version".to_owned(),
            SPARK_FILE_VERSION.to_owned(),
        )];
        // As Spark marks its files, whether or not they have such values.
        let mut mark = |key: &str, value: &str| {
            kv.push(KeyValue::new(key.to_owned(), value.to_owned()));
        };
        if self.rebase == Rebase::Legacy {
            mark("org.apache.spark.legacyDateTime", "");
        }
        if self.int96_rebase == Rebase::Legacy {
            mark("org.apache.spark.legacyINT96", "");
        }
        if [self.rebase, self.int96_rebase].contains(&Rebase::Legacy) {
            mark("org.apache.spark.timeZone", &self.time_zone);
        }
        if let Some(json) = &self.row_metadata {
            kv.push(KeyValue::new(
                intervals::ROW_METADATA_KEY.to_owned(),
                json.clone(),
            ));
        }
        WriterProperties::builder()
            .set_compression(self.compression)
            .set_writer_version(self.version)
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(Some(self.block_size))
            .set_data_page_size_limit(self.page_size)
            .set_dictionary_enabled(self.dictionary)
            // Page statistics give the column index; the offset index is on.
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_offset_index_disabled(false)
            .set_statistics_truncate_length(Some(FOOTER_BOUND_BYTES))
            .set_column_index_truncate_length(Some(COLUMN_INDEX_TRUNCATE_LENGTH))
            .set_created_by(format!(
                "krishiv version {} (build {DEFAULT_CREATED_BY})",
                env!("CARGO_PKG_VERSION")
            ))
            .set_key_value_metadata(Some(kv))
    }
}

fn unsupported(feature: &str) -> FormatError {
    FormatError::Other(
        KrishivUnsupportedFeature {
            feature: feature.to_owned(),
        }
        .into(),
    )
}

/// Whether `f`, or a field nested in it, is a `string` stored as binary.
fn binary_string(f: &Field) -> bool {
    let tagged = f
        .metadata()
        .get(krishiv_types::arrow::SPARK_TYPE_METADATA_KEY)
        .is_some_and(|t| t == "string");
    let binary = matches!(
        f.data_type(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    );
    (tagged && binary)
        || match f.data_type() {
            DataType::Struct(fields) => fields.iter().any(|c| binary_string(c)),
            DataType::List(c) | DataType::LargeList(c) | DataType::Map(c, _) => binary_string(c),
            _ => false,
        }
}

fn is_timestamp(t: &DataType) -> bool {
    matches!(t, DataType::Timestamp(TimeUnit::Microsecond, Some(_)))
}

fn is_year_month(t: &DataType) -> bool {
    matches!(t, DataType::Interval(IntervalUnit::YearMonth))
}

fn is_datetime(t: &DataType) -> bool {
    matches!(t, DataType::Date32 | DataType::Timestamp(_, Some(_)))
}

/// Whether `t` or a type nested in it satisfies `f`.
fn any_type(t: &DataType, f: fn(&DataType) -> bool) -> bool {
    f(t) || match t {
        DataType::Struct(fields) => fields.iter().any(|x| any_type(x.data_type(), f)),
        DataType::List(x) | DataType::LargeList(x) | DataType::Map(x, _) => {
            any_type(x.data_type(), f)
        }
        _ => false,
    }
}

/// `a` as it is stored, at any depth: year-month intervals as their `int`s
/// and timestamps (with a time zone) as `timestamps` says: in milliseconds,
/// rounded down as Spark does (`floorDiv`), or as `INT96` values.
fn to_stored(a: &ArrayRef, timestamps: StoredTimestamp) -> FormatResult<ArrayRef> {
    let bad = |e: arrow_schema::ArrowError| FormatError::WriteFailed(e.to_string());
    let retyped = |f: &Field, t: &DataType| Arc::new(int96::stored_field(f, t));
    Ok(match a.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => Arc::new(
            a.as_primitive::<IntervalYearMonthType>()
                .reinterpret_cast::<Int32Type>(),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => {
            let micros = a.as_primitive::<TimestampMicrosecondType>();
            match timestamps {
                StoredTimestamp::Micros => Arc::clone(a),
                StoredTimestamp::Millis => {
                    let millis: TimestampMillisecondArray = micros.unary(|v| v.div_euclid(1000));
                    Arc::new(millis.with_timezone(Arc::clone(tz)))
                }
                StoredTimestamp::Int96 => int96::to_int96(micros)?,
            }
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let columns = s
                .columns()
                .iter()
                .map(|c| to_stored(c, timestamps))
                .collect::<FormatResult<Vec<_>>>()?;
            let fields: Fields = fields
                .iter()
                .zip(&columns)
                .map(|(f, c)| retyped(f, c.data_type()))
                .collect();
            Arc::new(StructArray::try_new(fields, columns, s.nulls().cloned()).map_err(bad)?)
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            let values = to_stored(l.values(), timestamps)?;
            let f = retyped(f, values.data_type());
            Arc::new(
                ListArray::try_new(f, l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(bad)?,
            )
        }
        DataType::LargeList(f) => {
            let l = a.as_list::<i64>();
            let values = to_stored(l.values(), timestamps)?;
            let f = retyped(f, values.data_type());
            Arc::new(
                LargeListArray::try_new(f, l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(bad)?,
            )
        }
        DataType::Map(f, sorted) => {
            let m = a.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = to_stored(&entries, timestamps)?;
            let f = retyped(f, entries.data_type());
            Arc::new(
                MapArray::try_new(
                    f,
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(bad)?,
            )
        }
        _ => Arc::clone(a),
    })
}

/// The Parquet encoder of one file (see the module docs).
pub(crate) struct ParquetEncoder {
    writer: ArrowWriter<Vec<u8>>,
    /// The schema of the batches the writer takes ([`to_stored`] applied).
    schema: SchemaRef,
    /// The schema given, when it has spatial values: they are written as plain WKB (see [`super::geo`]).
    spatial: Option<SchemaRef>,
    settings: Settings,
    options: FormatOptions,
    properties: WriterProperties,
    /// The Parquet leaves the footer turns into `INT96` ([`int96`]).
    int96: BTreeSet<usize>,
    /// The shredding of the file's VARIANT columns, if it has any. Until
    /// its sample is complete, `writer` is a placeholder with no rows.
    shredding: Option<shred::Shredding>,
}

impl ParquetEncoder {
    /// An encoder of `schema` with `o`, its arrow-rs properties adjusted by
    /// `tweak`.
    pub(crate) fn new(
        schema: &SchemaRef,
        o: &FormatOptions,
        tweak: impl FnOnce(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
    ) -> FormatResult<Self> {
        let settings = Settings::new(schema, o)?;
        // As each batch is converted: the spatial values first.
        let spatial = super::geo::spatial_schema(schema)?;
        let schema = &spatial
            .as_ref()
            .map_or_else(|| Arc::clone(schema), |s| super::geo::stored_schema(s));
        let schema = if settings.converts() {
            let empty = RecordBatch::new_empty(Arc::clone(schema));
            let fields: Vec<Field> = schema
                .fields()
                .iter()
                .zip(empty.columns())
                .map(|(f, c)| {
                    let stored = to_stored(c, settings.timestamps)?;
                    Ok(int96::stored_field(f, stored.data_type()))
                })
                .collect::<FormatResult<_>>()?;
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
        } else {
            Arc::clone(schema)
        };
        let properties = tweak(settings.properties()).build();
        let (writer, int96) = writer(&schema, &schema, &settings, spatial.as_ref(), &properties)?;
        Ok(Self {
            writer,
            shredding: shred::Shredding::new(&schema, o)?,
            schema,
            spatial,
            settings,
            options: o.clone(),
            properties,
            int96,
        })
    }

    /// Starts the file with `schema`, its variants shredded, and writes the
    /// rows held back for the inference.
    fn start(&mut self, schema: &SchemaRef, held: &[RecordBatch]) -> FormatResult<()> {
        (self.writer, self.int96) = writer(
            schema,
            &self.schema,
            &self.settings,
            self.spatial.as_ref(),
            &self.properties,
        )?;
        held.iter().try_for_each(|b| self.write_stored(b))
    }

    /// Ends the sample of a shredded file early (the file closes, or its
    /// memory is wanted).
    fn end_sample(&mut self) -> FormatResult<()> {
        let Some(shredding) = &mut self.shredding else {
            return Ok(());
        };
        if let Some(shred::Step::Start(schema, held)) = shredding.start(&self.schema)? {
            self.start(&schema, &held)?;
        }
        Ok(())
    }

    /// Writes a batch of the file's stored schema.
    fn write_stored(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        // arrow-rs sizes a row group from the rows it already holds and
        // takes the first write of each one whole, so batches go in slices
        // of at most a sixteenth of `parquet.block.size` (by the batch's
        // in-memory row size) and at most `SLICE_ROWS` rows: a large batch
        // then cannot overshoot the block size by much, even with wide rows.
        let row_bytes = batch.get_array_memory_size() / batch.num_rows().max(1);
        let slice = (self.settings.block_size / 16 / row_bytes.max(1)).clamp(1, SLICE_ROWS);
        let mut offset = 0;
        while offset < batch.num_rows() {
            let n = slice.min(batch.num_rows() - offset);
            self.writer
                .write(&batch.slice(offset, n))
                .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
            offset += n;
        }
        Ok(())
    }
}

/// `field` with `Utf8View` as `Utf8` and `BinaryView` as `Binary`, at any
/// depth. A variant keeps its own type, which says that it is one.
pub(super) fn plain_field(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        t if krishiv_types::arrow::is_variant_struct(t) => t.clone(),
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::Struct(c) => DataType::Struct(c.iter().map(plain_field).collect()),
        DataType::List(e) => DataType::List(plain_field(e)),
        DataType::LargeList(e) => DataType::LargeList(plain_field(e)),
        DataType::FixedSizeList(e, n) => DataType::FixedSizeList(plain_field(e), *n),
        DataType::Map(e, sorted) => DataType::Map(plain_field(e), *sorted),
        t => t.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// The arrow-rs writer of a file whose batches have `schema`; `logical` is
/// the same schema with its variants unshredded, which says what to
/// annotate. Also returns the leaves that hold `INT96` values.
fn writer(
    schema: &SchemaRef,
    logical: &SchemaRef,
    settings: &Settings,
    spatial: Option<&SchemaRef>,
    properties: &WriterProperties,
) -> FormatResult<(ArrowWriter<Vec<u8>>, BTreeSet<usize>)> {
    // The footer keeps an Arrow schema next to the Parquet types: other
    // engines read the Parquet types, Krishiv's reader also gets back
    // what Parquet cannot say (extension tags). It names no view types
    // ([`plain_field`]): a reader that trusts it (PyIceberg) cannot merge
    // `string_view` with the `string` of the table's other files.
    let mut options = ArrowWriterOptions::new().with_skip_arrow_metadata(true);
    // A variant group (at any depth) gets its `VARIANT(1)` annotation,
    // which arrow-rs does not write on its own, unless the write is for
    // Spark 4.0 readers ([`ANNOTATE_VARIANT`]); the footer's Spark schema
    // types it `variant` either way.
    let has_variant = logical
        .fields()
        .iter()
        .any(|f| super::variant::holds_variant(f.data_type()));
    let annotate_variant = settings.annotate_variant && has_variant;
    let int96 = settings.timestamps == StoredTimestamp::Int96;
    let mut marked = BTreeSet::new();
    let mut properties = properties.clone();
    // A struct that is no variant but carries the extension name (from a
    // source file) needs the descriptor too, to stay unannotated.
    let tagged = schema.fields().iter().any(super::variant::tagged);
    // So is a UUID's 16 bytes' `UUID` annotation.
    let annotate_uuid = schema.fields().iter().any(|f| super::uuid::holds_uuid(f));
    if spatial.is_some() || has_variant || tagged || int96 || annotate_uuid {
        let descr = parquet::arrow::ArrowSchemaConverter::new()
            .with_coerce_types(properties.coerce_types())
            .convert(&super::variant::unmarked(schema))
            .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
        let descr = if annotate_variant {
            super::variant::annotate(descr, logical.fields())?
        } else {
            descr
        };
        let descr = super::uuid::annotate(descr, schema.fields())?;
        if int96 {
            marked = int96::marked_leaves(schema, logical, &descr)?;
            properties = int96::properties(&properties, schema, &descr, &marked);
        }
        options = options.with_parquet_schema(match spatial {
            Some(spatial) => super::geo::annotate(&descr, spatial)?,
            None => descr,
        });
    }
    // An `INT96` file has no Arrow schema in its footer.
    if !int96 {
        let fields: Vec<FieldRef> = schema.fields().iter().map(plain_field).collect();
        add_encoded_arrow_schema_to_metadata(
            &Schema::new_with_metadata(fields, schema.metadata().clone()),
            &mut properties,
        );
    }
    let options = options.with_properties(properties);
    ArrowWriter::try_new_with_options(Vec::new(), Arc::clone(schema), options)
        .map(|w| (w, marked))
        .map_err(|e| FormatError::WriteFailed(e.to_string()))
}

impl Encoder for ParquetEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        self.settings.check_calendar(batch)?;
        let stored;
        let batch = match &self.spatial {
            Some(spatial) => {
                stored = super::geo::to_stored(batch, spatial)?;
                &stored
            }
            None => batch,
        };
        let converted;
        let batch = if self.settings.converts() {
            let columns = batch
                .columns()
                .iter()
                .map(|c| to_stored(c, self.settings.timestamps))
                .collect::<FormatResult<_>>()?;
            converted = RecordBatch::try_new(Arc::clone(&self.schema), columns)
                .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
            &converted
        } else {
            batch
        };
        let Some(shredding) = &mut self.shredding else {
            return self.write_stored(batch);
        };
        match shredding.push(batch)? {
            shred::Step::Held => Ok(()),
            shred::Step::Start(schema, held) => self.start(&schema, &held),
            shred::Step::Write(batch) => self.write_stored(&batch),
        }
    }

    fn sampling(&self) -> bool {
        self.shredding
            .as_ref()
            .is_some_and(shred::Shredding::sampling)
    }

    fn flush(&mut self) -> FormatResult<()> {
        self.end_sample()?;
        self.writer
            .flush()
            .map_err(|e| FormatError::WriteFailed(e.to_string()))
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        if self.shredding.as_ref().is_some_and(|s| s.held_bytes() > 0) {
            return None;
        }
        let buf = std::mem::take(self.writer.inner_mut());
        (!buf.is_empty()).then(|| Bytes::from(buf))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.end_sample()?;
        let mut meta = self
            .writer
            .finish()
            .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
        let mut size = self.writer.bytes_written();
        let mut tail = std::mem::take(self.writer.inner_mut());
        if !self.int96.is_empty() {
            let drained = size.saturating_sub(tail.len());
            meta = int96::finish(&mut tail, &meta, &self.int96)?;
            size = drained + tail.len();
        }
        // Our own footer: a failure to describe it is a write failure.
        let described = ParquetFormat::describe(&Arc::new(meta), size as u64, &self.options)
            .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
        Ok(WrittenFile::new(Bytes::from(tail), described.statistics()))
    }

    fn buffered_bytes(&self) -> usize {
        self.writer
            .memory_size()
            .saturating_add(self.writer.inner().len())
            .saturating_add(
                self.shredding
                    .as_ref()
                    .map_or(0, shred::Shredding::held_bytes),
            )
    }

    fn written_bytes(&self) -> u64 {
        // The open row group counts at arrow-rs's estimate of its encoded
        // size (before compression), so a target file size smaller than a
        // row group still rolls over; with compressible data a file can end
        // up below the target.
        (self.writer.bytes_written() as u64).saturating_add(self.writer.in_progress_size() as u64)
    }
}

#[cfg(test)]
mod tests;
