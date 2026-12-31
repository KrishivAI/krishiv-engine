// SPDX-License-Identifier: Apache-2.0
//! The Parquet reader (P2-T080a): [`ParquetFormat`] over arrow-rs's
//! sans-IO `ParquetPushDecoder` (ADR 0014, E08). No custom decoders.
//!
//! - **Footer** (`meta.rs`): one speculative tail read through the
//!   scheduler, decoded by arrow-rs's metadata push decoder, checked against
//!   the file size, cached by the framework.
//! - **Pruning, stage 1** ([`FileFormat::plan_units`]): a split owns the
//!   row groups whose byte midpoint it holds; their min/max/null-count
//!   statistics prune with the (re-typed, file-level) predicate and the
//!   current runtime filters, which the decoder re-reads at each row-group
//!   boundary and prunes the row groups left with when a filter changed
//!   (a filter published while the scan runs). Only exact bounds prune
//!   (see `meta.rs`).
//! - **Decoding** (`decode.rs`): arrow-rs decodes the projected leaves of the
//!   surviving row groups, with the row selection mapped into each row
//!   group, strings as `Utf8View`; fetches are the framework's.
//! - **Corrupt data is an error.** The footer is checked before arrow-rs
//!   uses it, and the few arrow-rs assertions corrupt pages can still hit
//!   are contained at the decoder boundary (`contain`): a typed error,
//!   never a crashed task.
//! - **Strings are valid UTF-8.** A `STRING` value with invalid UTF-8 fails
//!   the scan with `INVALID_UTF8_STRING` (Spark 4.2 passes such bytes
//!   through as a string; Krishiv's strings are always valid UTF-8). It is
//!   a data error, not a corrupt file: `ignoreCorruptFiles` does not skip it.
//! - **Calendars** (`calendar.rs`): Spark's rebase rules, with the writer's
//!   Spark version deciding before the read mode. Values a rebase would
//!   change fail the scan (`KRISHIV_UNSUPPORTED_FEATURE`; the rebase is not
//!   implemented) and ambiguous ones fail as Spark's `EXCEPTION` mode does;
//!   every other value is read as stored.
//! - **Writing** (`write.rs`, P2-T082a): arrow-rs's `ArrowWriter` as a
//!   sans-IO encoder, with Spark's codecs, file names and calendar markers,
//!   page indexes always written.
//! - Page indexes, bloom filters and dictionary pruning on read are
//!   P2-T080b; runtime filters reach those stages through
//!   [`ScanFilter::predicate`](crate::ScanFilter::predicate) (statistics
//!   comparisons for page indexes, `Membership` for dictionary values and
//!   stored Bloom filters) once the reader exposes them.

mod bloom_probe;
mod calendar;
mod carrier;
mod code_stage;
mod collation;
mod decode;
mod dict_probe;
pub mod encryption;
mod geo;
mod index_guard;
mod intervals;
mod meta;
mod page_stage;
mod row_filter;
mod thrift_guard;
mod uuid;
mod variant;
mod variant_check;
mod variant_prune;
pub(crate) mod variant_read;
#[cfg(test)]
mod variant_shred_tests;
mod write;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use parquet::file::properties::WriterPropertiesBuilder;

pub use self::meta::ParquetMetadata;
use self::meta::SchemaOptions;
pub use self::write::SPARK_FILE_VERSION;
use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, Granularity, MetadataNeeds, ScanUnit,
    Splittable, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::request::{FieldMapping, ScanRequest};
use crate::stats::{TriState, prune};

/// The session conf that lets a read take a group annotated `VARIANT` as the
/// struct its schema asks for ([`variant_check`]); Spark reads it from the
/// session only.
const IGNORE_VARIANT_ANNOTATION: &str = "spark.sql.parquet.ignoreVariantAnnotation";

static OPTIONS: OptionSchema = OptionSchema {
    format: "parquet",
    options: &[
        OptionSpec {
            // Spark reads the session conf only and ignores a read option
            // `binaryAsString` (Spark 4.2.1 and 4.3.0 runs, `file-bool-options.json`).
            name: "spark.sql.parquet.binaryAsString",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("spark.sql.parquet.binaryAsString"),
            metadata_key: true,
            doc: "Read BINARY columns without a STRING annotation as strings.",
        },
        OptionSpec {
            // Spark reads the session conf only and ignores a read option
            // `int96AsTimestamp` (Spark 4.2.1 and 4.3.0 runs, `file-bool-options.json`).
            name: "spark.sql.parquet.int96AsTimestamp",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("spark.sql.parquet.int96AsTimestamp"),
            metadata_key: true,
            doc: "Read INT96 columns as timestamps.",
        },
        OptionSpec {
            // Spark reads the session conf only and ignores a read option
            // `nanosAsLong` (Spark 4.2.1 and 4.3.0 runs, `file-bool-options.json`).
            name: "spark.sql.legacy.parquet.nanosAsLong",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("spark.sql.legacy.parquet.nanosAsLong"),
            metadata_key: true,
            doc: "Read: INT64 TIMESTAMP(NANOS) columns as bigints of their nanoseconds, unless \
                  the file's Spark schema gives them a nanosecond timestamp type.",
        },
        OptionSpec {
            name: "nanosTypesKnown",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: None,
            metadata_key: true,
            doc: "Read: whether the session's Spark release has the nanosecond timestamp types (4.3 \
                  on). Off (set by the engine for an earlier profile): the types are never inferred \
                  and a footer Spark schema naming one is not used, as that release reads such a file.",
        },
        OptionSpec {
            name: "timestampNanosTypes",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("spark.sql.timestampNanosTypes.enabled"),
            metadata_key: false,
            doc: "Read: infer INT64 TIMESTAMP(NANOS) columns as Spark 4.3's nanosecond timestamp \
                  types (off: such a file's schema is refused, as Spark refuses it).",
        },
        OptionSpec {
            name: "datetimeRebaseMode",
            kind: OptionKind::Enum(REBASE_MODES),
            default: OptionDefault::Str("CORRECTED"),
            conf_fallback: Some("spark.sql.parquet.datetimeRebaseModeInRead"),
            // Statistics pruning, which sees only the metadata, needs it.
            metadata_key: true,
            doc: "Calendar of DATE and TIMESTAMP values (only CORRECTED rebases nothing).",
        },
        OptionSpec {
            name: "int96RebaseMode",
            kind: OptionKind::Enum(REBASE_MODES),
            default: OptionDefault::Str("CORRECTED"),
            conf_fallback: Some("spark.sql.parquet.int96RebaseModeInRead"),
            metadata_key: false,
            doc: "Calendar of INT96 timestamps (only CORRECTED rebases nothing).",
        },
        OptionSpec {
            name: "lateMaterialization",
            kind: OptionKind::Enum(&["auto", "on", "off"]),
            default: OptionDefault::Str("auto"),
            conf_fallback: Some("krishiv.io.lateMaterialization"),
            metadata_key: false,
            doc: "Read: evaluate the pushed filter before decoding the other columns \
                  (`auto` decides per row group).",
        },
        OptionSpec {
            name: "pageIndex",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.pageIndex.enabled"),
            metadata_key: false,
            doc: "Read: skip the pages of a column chunk that the pushed filter and the file's \
                  page index rule out.",
        },
        OptionSpec {
            name: "bloomFilter",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.bloomFilter.enabled"),
            metadata_key: false,
            doc: "Read: skip the row groups whose stored Bloom filter shows that a pushed \
                  equality or IN literal is absent.",
        },
        OptionSpec {
            name: "dictionaryFilter",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.dictionaryFilter.enabled"),
            metadata_key: false,
            doc: "Read: skip the row groups whose column chunk is all dictionary encoded and whose \
                  dictionary holds no literal of a pushed equality or IN.",
        },
        OptionSpec {
            name: "dictionaryCodeFilter",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("krishiv.io.parquet.dictionaryCodeFilter.enabled"),
            metadata_key: false,
            doc: "Read: run a join's runtime filter once per dictionary entry of a column chunk \
                  that is all dictionary encoded, and decode the other columns only for the rows \
                  whose code passes.",
        },
        OptionSpec {
            name: "compression",
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Write codec: none, uncompressed, snappy, gzip, lz4, lz4_raw, zstd, brotli \
                  (before parquet.compression).",
        },
        OptionSpec {
            name: "parquet.compression",
            kind: OptionKind::String,
            default: OptionDefault::Str("snappy"),
            conf_fallback: Some("spark.sql.parquet.compression.codec"),
            metadata_key: false,
            doc: "Write codec when `compression` is not set.",
        },
        OptionSpec {
            name: "parquet.block.size",
            kind: OptionKind::Int {
                min: 1,
                max: i64::MAX,
            },
            default: OptionDefault::Int(128 << 20),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: encoded bytes of a row group.",
        },
        OptionSpec {
            name: "parquet.page.size",
            kind: OptionKind::Int {
                min: 1,
                max: i64::MAX,
            },
            default: OptionDefault::Int(1 << 20),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: encoded bytes of a data page.",
        },
        OptionSpec {
            name: "parquet.enable.dictionary",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: dictionary-encode columns.",
        },
        OptionSpec {
            name: "parquet.writer.version",
            kind: OptionKind::Enum(&["v1", "v2", "PARQUET_1_0", "PARQUET_2_0"]),
            default: OptionDefault::Str("v1"),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: data page version (v1 or v2).",
        },
        OptionSpec {
            name: "outputTimestampType",
            kind: OptionKind::Enum(&["INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS"]),
            default: OptionDefault::Str("TIMESTAMP_MICROS"),
            conf_fallback: Some("spark.sql.parquet.outputTimestampType"),
            metadata_key: false,
            doc: "Write: physical type of timestamps (INT96 cannot be written).",
        },
        OptionSpec {
            name: IGNORE_VARIANT_ANNOTATION,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            // Its own conf: Spark reads it from the session only, so a read
            // option of this name is dropped (`without_session_confs`).
            conf_fallback: Some(IGNORE_VARIANT_ANNOTATION),
            metadata_key: false,
            doc: "Read (session only): read a group annotated `VARIANT` as the struct the read \
                  schema asks for there (off: such a read fails, as in Spark 4.1 and later).",
        },
        OptionSpec {
            name: write::ANNOTATE_VARIANT,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.variant.annotateLogicalType"),
            metadata_key: false,
            doc: "Write: annotate VARIANT groups with the Parquet `VARIANT(1)` logical type. \
                  The default follows the Spark profile, not the reader: off under the 4.0 \
                  profile, on from 4.1. Spark 4.0 fails on an annotated file, so turn it off \
                  when a later profile writes for Spark 4.0 readers.",
        },
        OptionSpec {
            name: write::shred::ENABLED,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.variant.writeShredding.enabled"),
            metadata_key: false,
            doc: "Write: shred VARIANT columns into typed Parquet columns. The default follows the Spark profile: off under the 4.0 profile, on from 4.1.",
        },
        OptionSpec {
            name: write::shred::INFER,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: Some("krishiv.io.parquet.variant.inferShreddingSchema"),
            metadata_key: false,
            doc: "Write: infer each file's VARIANT shredding schema from its first 4,096 rows. Off: VARIANT columns are written unshredded.",
        },
        OptionSpec {
            name: write::shred::FORCED,
            kind: OptionKind::String,
            default: OptionDefault::Str(""),
            conf_fallback: Some("krishiv.io.parquet.variant.forceShreddingSchemaForTest"),
            metadata_key: false,
            doc: "Write: for tests. A DDL type or field list every VARIANT column is shredded as, instead of an inferred schema.",
        },
        OptionSpec {
            name: write::shred::MAX_WIDTH,
            kind: OptionKind::Int {
                min: i32::MIN as i64,
                max: i32::MAX as i64,
            },
            default: OptionDefault::Int(300),
            conf_fallback: Some("krishiv.io.parquet.variant.shredding.maxSchemaWidth"),
            metadata_key: false,
            doc: "Write: the most columns shredding adds to one file.",
        },
        OptionSpec {
            name: write::shred::MAX_DEPTH,
            kind: OptionKind::Int {
                min: i32::MIN as i64,
                max: i32::MAX as i64,
            },
            default: OptionDefault::Int(50),
            conf_fallback: Some("krishiv.io.parquet.variant.shredding.maxSchemaDepth"),
            metadata_key: false,
            doc: "Write: how many levels of a VARIANT value are shredded.",
        },
        OptionSpec {
            name: write::shred::FIELD_STATISTICS,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("krishiv.io.parquet.variant.shredding.fieldStatistics"),
            metadata_key: false,
            doc: "Write: infer VARIANT shredding schemas as Spark 4.3 does (off: as Spark 4.1 and 4.2). The default follows the Spark profile.",
        },
        OptionSpec {
            name: write::shred::ICEBERG_ROWS,
            kind: OptionKind::Int {
                min: 0,
                max: i32::MAX as i64,
            },
            default: OptionDefault::Int(0),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: set by the Iceberg writer. Above 0, VARIANT columns are shredded as Iceberg infers from this many first rows (top-level columns only).",
        },
        OptionSpec {
            name: "datetimeRebaseModeInWrite",
            kind: OptionKind::Enum(REBASE_MODES),
            default: OptionDefault::Str("CORRECTED"),
            conf_fallback: Some("spark.sql.parquet.datetimeRebaseModeInWrite"),
            metadata_key: false,
            doc: "Write: calendar of DATE and TIMESTAMP values (only CORRECTED writes ancient values).",
        },
        OptionSpec {
            name: encryption::options::FOOTER_KEY,
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: id of the master key of the encrypted footer.",
        },
        OptionSpec {
            name: encryption::options::COLUMN_KEYS,
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: master keys of columns, `key:column,column;key:column`. Other columns stay plain unless `parquet.encryption.complete.columns` is on.",
        },
        OptionSpec {
            name: encryption::options::UNIFORM_KEY,
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: id of one master key for the footer and every column.",
        },
        OptionSpec {
            name: encryption::options::COMPLETE_COLUMNS,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: encrypt the columns that `parquet.encryption.column.keys` does not name, with the footer's master key.",
        },
        OptionSpec {
            name: encryption::options::PLAINTEXT_FOOTER,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: leave the footer readable, signed with the footer key.",
        },
        OptionSpec {
            name: encryption::options::ALGORITHM,
            kind: OptionKind::String,
            default: OptionDefault::Str("AES_GCM_V1"),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: the encryption algorithm, only `AES_GCM_V1`.",
        },
        OptionSpec {
            name: encryption::options::DOUBLE_WRAPPING,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: wrap data keys with a key that the master key wraps.",
        },
        OptionSpec {
            name: encryption::options::DATA_KEY_BITS,
            kind: OptionKind::Int { min: 1, max: 1024 },
            default: OptionDefault::Int(128),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: length of data keys, 128 or 256.",
        },
        OptionSpec {
            name: encryption::options::KEK_BITS,
            kind: OptionKind::Int { min: 1, max: 1024 },
            default: OptionDefault::Int(128),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: length of the keys that wrap data keys, 128 or 256.",
        },
        OptionSpec {
            name: encryption::options::CACHE_LIFETIME,
            kind: OptionKind::Int {
                min: 0,
                max: 31_536_000,
            },
            default: OptionDefault::Int(600),
            conf_fallback: None,
            metadata_key: false,
            doc: "Seconds an unwrapped key may be reused; the server can set a lower limit.",
        },
        OptionSpec {
            name: encryption::options::ACCESS_TOKEN,
            kind: OptionKind::Secret,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Token the key service checks.",
        },
        OptionSpec {
            name: encryption::options::MATERIAL_INTERNAL,
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(true),
            conf_fallback: None,
            metadata_key: false,
            doc: "Write: keep the wrapped keys in the file (only `true`).",
        },
        OptionSpec {
            name: encryption::options::KMS_CLIENT,
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Accepted for Spark jobs. The key service is always the one the server is configured with.",
        },
    ],
};

const REBASE_MODES: &[&str] = &["EXCEPTION", "CORRECTED", "LEGACY"];

/// The Parquet format (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetFormat;

impl ParquetFormat {
    fn schema_options(o: &FormatOptions) -> SchemaOptions {
        SchemaOptions {
            binary_as_string: o.bool("spark.sql.parquet.binaryAsString").unwrap_or(false),
            int96_as_timestamp: o.bool("spark.sql.parquet.int96AsTimestamp").unwrap_or(true),
            legacy_rebase: o
                .str("datetimeRebaseMode")
                .is_some_and(|m| m.eq_ignore_ascii_case("LEGACY")),
            nanos_as_long: o
                .bool("spark.sql.legacy.parquet.nanosAsLong")
                .unwrap_or(false),
            nanos_types_known: o.bool("nanosTypesKnown").unwrap_or(true),
        }
    }

    /// Spark 4.3's refusal of a nanosecond timestamp column in an inferred
    /// schema while `spark.sql.timestampNanosTypes.enabled` is off: a footer
    /// whose Spark schema types one is `FEATURE_NOT_ENABLED` (Spark fails
    /// reading that schema, `nanosAsLong` or not); any other
    /// `INT64 TIMESTAMP(NANOS)` leaf that `nanosAsLong` left a timestamp is
    /// `PARQUET_TYPE_ILLEGAL`, named as parquet-mr prints the type (the
    /// first such leaf, in schema order). A user schema infers nothing, so
    /// such a column is then a per-column type mismatch.
    fn refuse_nanos(m: &meta::ParquetMetadata, o: &FormatOptions) -> FormatResult<()> {
        if o.bool("timestampNanosTypes").unwrap_or(false)
            && o.bool("nanosTypesKnown").unwrap_or(true)
        {
            return Ok(());
        }
        if m.footer_nanos {
            return Err(FormatError::Other(
                krishiv_common::error::FeatureNotEnabled {
                    feature_name: "Nanosecond-precision timestamp types".to_owned(),
                    config_key: "spark.sql.timestampNanosTypes.enabled".to_owned(),
                    config_value: "true".to_owned(),
                }
                .into(),
            ));
        }
        if o.bool("spark.sql.legacy.parquet.nanosAsLong")
            .unwrap_or(false)
        {
            return Ok(());
        }
        let descr = m.reader.metadata().file_metadata().schema_descr();
        let nanos =
            descr
                .columns()
                .iter()
                .find_map(|c| match (c.physical_type(), c.logical_type_ref()) {
                    (
                        parquet::basic::Type::INT64,
                        Some(parquet::basic::LogicalType::Timestamp(t)),
                    ) if t.unit == parquet::basic::TimeUnit::NANOS => Some(t.is_adjusted_to_u_t_c),
                    _ => None,
                });
        match nanos {
            Some(adjusted) => Err(FormatError::Other(
                krishiv_common::error::ParquetTypeIllegal {
                    parquet_type: format!("INT64 (TIMESTAMP(NANOS,{adjusted}))"),
                }
                .into(),
            )),
            None => Ok(()),
        }
    }

    /// An encoder of `schema` with `o`, its arrow-rs writer properties
    /// adjusted by `tweak` (tests cut row groups or mimic other writers
    /// this way); [`FileFormat::writer`] is this without a tweak.
    ///
    /// # Errors
    /// As [`FileFormat::check_write`].
    pub fn encoder_with(
        schema: &SchemaRef,
        o: &FormatOptions,
        tweak: impl FnOnce(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
    ) -> FormatResult<Box<dyn Encoder>> {
        if encryption::options::write_options(o)?.is_some() {
            return Err(encryption::options::unsupported(
                "Parquet encryption options in this write",
            ));
        }
        Ok(Box::new(write::ParquetEncoder::new(schema, o, tweak)?))
    }

    /// Describes a footer already decoded (a writer's, for its statistics).
    ///
    /// # Errors
    /// [`FormatError::CorruptFooter`] if the footer does not fit a
    /// `size`-byte file.
    pub fn describe(
        meta: &Arc<parquet::file::metadata::ParquetMetaData>,
        size: u64,
        o: &FormatOptions,
    ) -> FormatResult<ParquetMetadata> {
        meta::describe(meta, size, Self::schema_options(o))
    }
}

/// Runs arrow-rs code over untrusted bytes. arrow-rs asserts on some
/// corrupt inputs (an out-of-range dictionary index slices out of bounds):
/// such a panic is contained here and reported as the data error it is
/// (`what` says which step), so a corrupt file fails its scan with a typed
/// error instead of taking the task down. Callers drop the arrow-rs state
/// the panic interrupted.
pub(crate) fn contain<T>(
    what: &str,
    error: fn(String) -> FormatError,
    f: impl FnOnce() -> FormatResult<T>,
) -> FormatResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        tracing::warn!(what, message, "arrow-rs panicked on corrupt Parquet data");
        Err(error(format!("{what} failed on corrupt data: {message}")))
    })
}

fn downcast(m: Arc<dyn FileMetadata>) -> FormatResult<Arc<ParquetMetadata>> {
    let any: Arc<dyn std::any::Any + Send + Sync> = m;
    any.downcast::<ParquetMetadata>()
        .map_err(|_| FormatError::Corrupt("not Parquet metadata".to_owned()))
}

impl FileFormat for ParquetFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::Yes);
        c.self_describing = true;
        c.statistics = true;
        c.row_index = true;
        c.selection = true;
        c.write = true;
        c.variant_requests = true;
        c.random_access = Some(Granularity::Unit);
        c
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        // An invalid codec fails `check_write` before a file is named.
        let codec = write::Settings::new(&arrow_schema::Schema::empty(), o)
            .map(|s| s.extension())
            .unwrap_or_default();
        format!("{codec}.parquet")
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(async move {
            let Some(first) = files.first() else {
                return Err(FormatError::Other(crate::error::internal(
                    "schema inference without files",
                )));
            };
            let m = downcast(
                io.read_metadata(self, first, MetadataNeeds::default(), o)
                    .await?,
            )?;
            Self::refuse_nanos(&m, o)?;
            Ok(m.schema())
        })
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(async move {
            let m = meta::read(io, file, Self::schema_options(o), o).await?;
            Ok(Arc::new(m) as Arc<dyn FileMetadata>)
        })
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let any: &dyn std::any::Any = m;
        let meta = any
            .downcast_ref::<ParquetMetadata>()
            .ok_or_else(|| FormatError::Corrupt("not Parquet metadata".to_owned()))?;
        // Dates and timestamps Spark would rebase do not prune by an ancient
        // literal, nor by a runtime filter's run-time values (`calendar.rs`).
        let rebased = calendar::rebased_datetime_roots(
            meta.calendars,
            meta.reader.parquet_schema(),
            meta.legacy_rebase.then_some("LEGACY"),
        );
        let runtime: Vec<_> = req
            .dynamic
            .iter()
            .filter(|d| !calendar::reads_root(d, &rebased))
            .filter_map(|d| Some((d.predicate()?, d.filter())))
            .collect();
        let mut plan = UnitPlan::default();
        let predicate = calendar::without_columns(req.predicate.as_ref(), &rebased);
        let variant_predicates: Vec<_> = req
            .variant_predicates
            .iter()
            .filter_map(|p| calendar::without_columns(Some(p), &rebased))
            .collect();
        for (index, rg) in meta.row_groups.iter().enumerate() {
            if !split.owns(&rg.bytes) {
                continue;
            }
            plan.owned += 1;
            if predicate
                .as_ref()
                .is_some_and(|p| prune(p, &rg.statistics) == TriState::False)
                || variant_prune::excludes(
                    meta,
                    index,
                    rg.statistics.rows.clone(),
                    &req.variant_requests,
                    &variant_predicates,
                )
            {
                plan.pruned_by_statistics += 1;
                continue;
            }
            if let Some((_, f)) = runtime
                .iter()
                .find(|(p, _)| prune(p, &rg.statistics) == TriState::False)
            {
                f.stats().add_unit(rg.bytes.end - rg.bytes.start);
                plan.pruned_by_statistics += 1;
                continue;
            }
            plan.units.push(ScanUnit {
                index,
                first_row: rg.first_row,
                rows: rg.rows,
                bytes: rg.bytes.clone(),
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
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(async move {
            let meta = downcast(m)?;
            let d = decode::ParquetDecoder::new(&meta, &units, req, o)?;
            Ok(Box::new(d) as Box<dyn Decoder>)
        })
    }

    fn check_read(
        &self,
        m: &dyn FileMetadata,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<()> {
        let FieldMapping::ByName { case_sensitive } = req.mapping else {
            return Ok(());
        };
        if req.projection.is_empty() || o.bool(IGNORE_VARIANT_ANNOTATION).unwrap_or(false) {
            return Ok(());
        }
        let any: &dyn std::any::Any = m;
        let Some(meta) = any.downcast_ref::<ParquetMetadata>() else {
            return Ok(());
        };
        if meta.variants.annotated.is_empty() {
            return Ok(());
        }
        let requested = crate::request::project_schema(&req.table_schema, &req.projection)
            .map_err(FormatError::Other)?;
        variant_check::check(&meta.variants.annotated, &requested, case_sensitive)
    }

    fn writer<'a>(
        &'a self,
        io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(async move {
            let Some(w) = encryption::options::write_options(o)? else {
                return Self::encoder_with(&schema, o, |p| p);
            };
            let leaves = if w.uniform {
                Vec::new()
            } else {
                write::ParquetEncoder::new(&schema, o, |p| p)?.leaves()?
            };
            let keys = encryption::writer::properties(io, &leaves, &w, o).await?;
            let mut encoder = write::ParquetEncoder::new(&schema, o, |p| {
                p.with_file_encryption_properties(keys)
            })?;
            if !w.uniform {
                // Shredding adds columns after the keys are fixed, and they
                // would be written plain.
                encoder.disable_shredding();
            }
            Ok(Box::new(encoder) as Box<dyn Encoder>)
        })
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        encryption::options::write_options(o)?;
        write::Settings::new(schema, o).map(drop)
    }
}

#[cfg(test)]
mod late_tests;
#[cfg(test)]
mod name_mapping_tests;
#[cfg(test)]
mod nanos_tests;
#[cfg(test)]
mod page_size_tests;
#[cfg(test)]
mod store_reads_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod type_matrix_tests;
#[cfg(test)]
mod unknown_columns_tests;
#[cfg(test)]
mod width_tests;
