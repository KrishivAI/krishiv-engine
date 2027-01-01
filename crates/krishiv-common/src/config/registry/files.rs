// SPDX-License-Identifier: Apache-2.0
//! The file source and sink entries: split sizes, bucketing, commit protocol, overwrite mode and Avro.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};
use std::borrow::Cow;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &IO_STRICT_OPTIONS,
    &FILES_MAX_PARTITION_BYTES,
    &FILES_OPEN_COST_IN_BYTES,
    &FILES_MIN_PARTITION_NUM,
    &FILES_MAX_PARTITION_NUM,
    &BUCKETING_MAX_BUCKETS,
    &LEAF_NODE_DEFAULT_PARALLELISM,
    &AVRO_COMPRESSION_CODEC,
    &ORC_COMPRESSION_CODEC,
    &AVRO_DATETIME_REBASE_MODE_IN_READ,
    &PARTITION_OVERWRITE_MODE,
    &FILES_COMMIT_PROTOCOL,
];

/// `krishiv.io.strictOptions`.
pub static IO_STRICT_OPTIONS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.strictOptions",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, a data source option that the format does not know is an error \
          (`KRISHIV_UNKNOWN_FORMAT_OPTION`). When false (the default, as in Spark), it is \
          ignored with a warning that suggests the closest known option.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.sql.files.maxPartitionBytes`.
pub static FILES_MAX_PARTITION_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.maxPartitionBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 * MIB)),
    doc: "Most bytes packed into one file-scan partition (Spark's split planning).",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.maxPartitionBytes"),
};

/// `krishiv.sql.files.openCostInBytes`.
pub static FILES_OPEN_COST_IN_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.openCostInBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(4 * MIB)),
    doc: "Estimated cost of opening a file, in bytes that could be scanned in the same time; \
          added per file when files are packed into scan partitions.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.openCostInBytes"),
};

/// `krishiv.sql.files.minPartitionNum`.
pub static FILES_MIN_PARTITION_NUM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.minPartitionNum",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Suggested minimum number of file-scan partitions. When unset: \
          `krishiv.sql.leafNodeDefaultParallelism`, else the number of worker slots.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.minPartitionNum"),
};

/// `krishiv.sql.files.maxPartitionNum`.
pub static FILES_MAX_PARTITION_NUM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.maxPartitionNum",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Suggested maximum number of file-scan partitions: when splitting yields more, the \
          split size is raised so that about this many remain. Unset: no maximum.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.maxPartitionNum"),
};

/// `spark.sql.sources.bucketing.maxBuckets` (Spark's default: 100,000).
pub static BUCKETING_MAX_BUCKETS: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.sources.bucketing.maxBuckets",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(100_000)),
    doc: "Maximum `CLUSTERED BY ... INTO n BUCKETS` bucket count: a count above it fails \
          with `INVALID_BUCKET_COUNT`.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.sources.bucketing.maxBuckets"),
};

/// `krishiv.sql.leafNodeDefaultParallelism`.
pub static LEAF_NODE_DEFAULT_PARALLELISM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.leafNodeDefaultParallelism",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Default parallelism of leaf scans (used when `krishiv.sql.files.minPartitionNum` is \
          unset). When unset: the number of worker slots.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.leafNodeDefaultParallelism"),
};

/// `spark.sql.avro.compression.codec`.
pub static AVRO_COMPRESSION_CODEC: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.avro.compression.codec",
    // The order Spark prints (a Scala `Set` of six, so hash order), which the error text shows.
    value_type: ValueType::Enum(&[
        "bzip2",
        "deflate",
        "uncompressed",
        "xz",
        "snappy",
        "zstandard",
    ]),
    default: Some(ConfigValue::String(Cow::Borrowed("snappy"))),
    doc: "The block codec of Avro files written without a `compression` option. Writing with \
          `bzip2`, `xz` or `zstandard` is refused.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.avro.compression.codec"),
};

/// `spark.sql.orc.compression.codec`.
pub static ORC_COMPRESSION_CODEC: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.orc.compression.codec",
    // The order Spark prints (a Scala `Set`, so hash order), which the error text shows.
    value_type: ValueType::Enum(&[
        "brotli",
        "uncompressed",
        "lz4",
        "lzo",
        "snappy",
        "zlib",
        "none",
        "zstd",
    ]),
    default: Some(ConfigValue::String(Cow::Borrowed("zstd"))),
    doc: "The codec of ORC files written without a `compression` or `orc.compress` option. \
          Writing with `lzo` or `brotli` is refused.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    group: ConfigGroup::General,
    spark_alias: Some("spark.sql.orc.compression.codec"),
};

/// `spark.sql.avro.datetimeRebaseModeInRead`.
pub static AVRO_DATETIME_REBASE_MODE_IN_READ: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.avro.datetimeRebaseModeInRead",
    value_type: ValueType::Enum(&["EXCEPTION", "LEGACY", "CORRECTED"]),
    default: Some(ConfigValue::String(Cow::Borrowed("EXCEPTION"))),
    doc: "How an Avro read treats dates and timestamps before 1582-10-15 in files whose writer \
          is unknown (files written by Spark 3.0 or later say how they were written): \
          `EXCEPTION` fails, `CORRECTED` reads the stored values, `LEGACY` is refused. Used when \
          the `datetimeRebaseMode` option is not given.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.avro.datetimeRebaseModeInRead"),
};

/// `spark.sql.sources.partitionOverwriteMode`.
pub static PARTITION_OVERWRITE_MODE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.sources.partitionOverwriteMode",
    value_type: ValueType::Enum(&["STATIC", "DYNAMIC"]),
    default: Some(ConfigValue::String(Cow::Borrowed("STATIC"))),
    doc: "Which partitions an overwrite of partitioned output replaces: `STATIC` (the default, \
          as in Spark) replaces the whole output directory once the new files are complete; \
          `DYNAMIC` replaces only the partition directories the write produced.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.sources.partitionOverwriteMode"),
};

/// `krishiv.sql.files.commitProtocol`.
pub static FILES_COMMIT_PROTOCOL: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.commitProtocol",
    value_type: ValueType::Enum(&["AUTO", "LOG", "NONE"]),
    default: Some(ConfigValue::String(Cow::Borrowed("AUTO"))),
    doc: "How a write to a plain directory is committed: `LOG` records every commit in \
          `_krishiv_log/` (put-if-absent, so concurrent writers cannot both take a version), and \
          Krishiv readers of the directory then see only committed files; `NONE` is Spark's plain \
          commit (files under their final names, `_SUCCESS`); `AUTO` (the default) uses the log \
          where the store supports put-if-absent and the plain commit, with a warning, where it \
          does not. A directory that already has a `_krishiv_log/` keeps being written through \
          it, whatever this is set to (`NONE` does not switch an existing log off).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
