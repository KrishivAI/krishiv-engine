// SPDX-License-Identifier: Apache-2.0
//! The options of the Avro format (Spark's names and defaults) and the
//! parsed [`AvroOptions`] the reader and writer use.
//!
//! Names, defaults and spellings follow Spark 4.2's Avro docs.
//! `compression` falls back to `spark.sql.avro.compression.codec` and
//! `datetimeRebaseMode` to `spark.sql.avro.datetimeRebaseModeInRead`;
//! `krishiv.avro.blockRows` caps a written block's rows for tests.

use std::sync::LazyLock;

use crate::error::{Result, unsupported};
use crate::options::{
    FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec, on_bad_record_spec,
};
use crate::text::invalid_option;

/// How malformed records are handled.
const MODES: &[&str] = &["PERMISSIVE", "DROPMALFORMED", "FAILFAST"];

/// How dates and timestamps before the calendar switch are handled.
const REBASE_MODES: &[&str] = &["EXCEPTION", "CORRECTED", "LEGACY"];

/// Spark's compression names, stored in this spelling: `uncompressed` and
/// `null` both mean no codec.
const COMPRESSIONS: &[&str] = &[
    "uncompressed",
    "null",
    "snappy",
    "deflate",
    "bzip2",
    "xz",
    "zstandard",
    "zstd",
];

/// A flag as Spark's Avro source reads it: not trimmed, a value that is
/// neither `true` nor `false` is `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE`.
fn flag(name: &'static str, default: bool, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::SourceBoolean,
        default: OptionDefault::Bool(default),
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

fn spec(name: &'static str, value: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::Str(value),
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    vec![
        OptionSpec {
            name: "avroSchema",
            kind: OptionKind::String,
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: true,
            doc: "The Avro schema (JSON) to read or write with: the reader schema for a read, the output schema for a write. When unset, a read uses each file's own schema and a write builds one from the data.",
        },
        OptionSpec {
            name: "compression",
            kind: OptionKind::Enum(COMPRESSIONS),
            default: OptionDefault::Str("snappy"),
            conf_fallback: Some("spark.sql.avro.compression.codec"),
            metadata_key: false,
            doc: "The block codec: uncompressed (null), snappy (default), deflate, bzip2, xz, zstandard.",
        },
        spec(
            "recordName",
            "topLevelRecord",
            "The record name of a written schema built from the data (without `avroSchema`).",
        ),
        spec(
            "recordNamespace",
            "",
            "The record namespace of a written schema built from the data (without `avroSchema`).",
        ),
        flag(
            "ignoreExtension",
            true,
            "Must be true (the default): the framework lists files without filtering by extension, so extensions are always ignored; false is refused.",
        ),
        flag(
            "positionalFieldMatching",
            false,
            "Match a file's fields to the read schema by position instead of by name.",
        ),
        OptionSpec {
            name: "mode",
            kind: OptionKind::Enum(MODES),
            default: OptionDefault::Str("FAILFAST"),
            conf_fallback: None,
            metadata_key: false,
            doc: "How corrupt records are handled: FAILFAST (the default, as Spark's) fails the read; PERMISSIVE and DROPMALFORMED drop the rest of the block (PERMISSIVE keeps one null row).",
        },
        on_bad_record_spec(),
        OptionSpec {
            name: "datetimeRebaseMode",
            kind: OptionKind::Enum(REBASE_MODES),
            default: OptionDefault::Str("EXCEPTION"),
            conf_fallback: Some("spark.sql.avro.datetimeRebaseModeInRead"),
            metadata_key: false,
            doc: "How dates and timestamps before 1582-10-15 are handled in files whose writer is unknown (Spark's Avro default is EXCEPTION); files written by Spark 3.0 or later say how they were written.",
        },
        OptionSpec {
            name: "krishiv.avro.blockRows",
            kind: OptionKind::Int {
                min: 1,
                max: i64::MAX,
            },
            default: OptionDefault::None,
            conf_fallback: None,
            metadata_key: false,
            doc: "Internal: the most rows a written block holds (the default and the ceiling are 4096).",
        },
    ]
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "avro",
    options: SPECS.as_slice(),
});

/// How malformed records are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Permissive,
    DropMalformed,
    FailFast,
}

/// How dates and timestamps before the calendar switch are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rebase {
    Exception,
    Corrected,
    Legacy,
}

/// The block codec of a read or write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Codec {
    Null,
    Snappy,
    Deflate,
    Bzip2,
    Xz,
    Zstandard,
}

impl Codec {
    /// The codec named by the `compression` option (validated by the
    /// option schema, matched case-insensitively like Spark's).
    pub(crate) fn of(name: &str) -> Self {
        match name.trim().to_ascii_lowercase().as_str() {
            "snappy" => Self::Snappy,
            "deflate" => Self::Deflate,
            "bzip2" => Self::Bzip2,
            "xz" => Self::Xz,
            "zstandard" | "zstd" => Self::Zstandard,
            _ => Self::Null,
        }
    }

    /// The name stored in an Avro file header (`avro.codec`).
    pub(crate) fn header_name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Snappy => "snappy",
            Self::Deflate => "deflate",
            Self::Bzip2 => "bzip2",
            Self::Xz => "xz",
            Self::Zstandard => "zstandard",
        }
    }
}

/// The parsed options of a read or write.
#[derive(Debug, Clone)]
pub(crate) struct AvroOptions {
    pub avro_schema: Option<String>,
    pub codec: Codec,
    pub record_name: String,
    pub record_namespace: String,
    pub positional: bool,
    pub mode: Mode,
    /// Whether dropped records go to a dead-letter table.
    pub keep_bad: bool,
    pub rebase: Rebase,
    /// Whether the file belongs to an Iceberg table: its schema carries field
    /// ids and Iceberg's own types. No option sets it.
    pub iceberg: bool,
    /// The rows a written block holds at most, when below the default.
    pub block_rows: Option<usize>,
    /// The write job's seed (see [`FormatOptions::write_seed`]).
    pub sync_seed: Option<String>,
}

impl AvroOptions {
    /// The options of a read or a write.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that cannot be
    /// honoured; `KRISHIV_UNSUPPORTED_FEATURE` for `ignoreExtension=false`.
    pub(crate) fn new(o: &FormatOptions) -> Result<Self> {
        if matches!(o.bool("ignoreExtension"), Some(false)) {
            return Err(unsupported(
                "ignoreExtension=false (Avro files are always listed without filtering by extension)".to_owned(),
            ));
        }
        let record_name = o.str("recordName").unwrap_or("topLevelRecord").to_owned();
        if record_name.trim().is_empty() {
            return Err(invalid_option(
                "avro",
                "recordName",
                &record_name,
                "the record name cannot be empty",
            ));
        }
        let record_namespace = o.str("recordNamespace").unwrap_or("").to_owned();
        Ok(Self {
            avro_schema: o.str("avroSchema").map(str::to_owned),
            codec: Codec::of(o.str("compression").unwrap_or("snappy")),
            record_name,
            record_namespace,
            positional: o.bool("positionalFieldMatching").unwrap_or(false),
            mode: match o.str("mode") {
                Some("DROPMALFORMED") => Mode::DropMalformed,
                Some("PERMISSIVE") => Mode::Permissive,
                _ => Mode::FailFast,
            },
            keep_bad: crate::bad_record::keeps_bad(o),
            rebase: match o.str("datetimeRebaseMode") {
                Some("CORRECTED") => Rebase::Corrected,
                Some("LEGACY") => Rebase::Legacy,
                _ => Rebase::Exception,
            },
            iceberg: false,
            block_rows: o
                .int("krishiv.avro.blockRows")
                .and_then(|v| usize::try_from(v).ok()),
            sync_seed: o.write_seed().map(str::to_owned),
        })
    }

    /// The options of a read of an Iceberg table's file. Iceberg stores days
    /// and microseconds of the proleptic calendar, so nothing is rebased.
    ///
    /// # Errors
    /// None in practice: the format's defaults are valid.
    pub(crate) fn iceberg() -> Result<Self> {
        Ok(Self {
            rebase: Rebase::Corrected,
            iceberg: true,
            ..Self::new(&FormatOptions::defaults(&OPTIONS))?
        })
    }
}
