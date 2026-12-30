// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.sql.*` entries that are not about files or the optimizer, with Spark's legacy switches.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};
use std::borrow::Cow;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &AUTO_BROADCAST_JOIN_THRESHOLD,
    &SHUFFLE_PARTITIONS_HINT,
    &UNION_OUTPUT_PARTITIONING,
    &CTE_RECURSION_LEVEL_LIMIT,
    &CTE_RECURSION_ROW_LIMIT,
    &LEGACY_CODING_ERROR_ACTION,
    &LEGACY_JAVA_CHARSETS,
    &BINARY_OUTPUT_STYLE,
    &LEGACY_TIME_PARSER_POLICY,
    &LEGACY_STATISTICAL_AGGREGATE,
    &LEGACY_VIEW_SCHEMA_BINDING_MODE,
    &LEGACY_VIEW_SCHEMA_COMPENSATION,
];

/// The largest estimated join build broadcast without a hint (P2-T174
/// unit 4).
pub static AUTO_BROADCAST_JOIN_THRESHOLD: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.autoBroadcastJoinThreshold",
    value_type: ValueType::SignedSize,
    #[expect(clippy::cast_possible_wrap, reason = "10 MiB")]
    default: Some(ConfigValue::Int((10 * MIB) as i64)),
    doc: "The largest estimated size, in bytes, of a join input that is broadcast to every \
          task without a hint. A negative value turns broadcasting by size off; a \
          `BROADCAST` hint still broadcasts.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.autoBroadcastJoinThreshold"),
};

/// `spark.sql.shuffle.partitions`, accepted as a hint only.
pub static SHUFFLE_PARTITIONS_HINT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.shuffle.partitionsHint",
    value_type: ValueType::Int32 { min: 1 },
    default: None,
    doc: "Shuffle partition count requested by the user. Nothing reads it yet: the value is \
          accepted and has no effect.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.shuffle.partitions"),
};

/// `spark.sql.unionOutputPartitioning`.
pub static UNION_OUTPUT_PARTITIONING: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.unionOutputPartitioning",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A UNION ALL whose inputs are each one partition (Spark's SinglePartition: a range of \
          one slice with rows or a global aggregate, through projections, filters, samples, \
          generators and LIMITs) is one partition, its inputs read in turn, as Spark's UnionExec \
          reports its output partitioning: partition-indexed functions above it \
          (spark_partition_id, rand with a seed, monotonically_increasing_id) see index 0 and one \
          stream. Not applied when the inputs run together (a hash-join probe above the union). \
          Off: the union's partitions follow one another, one per input partition.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.unionOutputPartitioning"),
};

/// `spark.sql.cteRecursionLevelLimit`.
pub static CTE_RECURSION_LEVEL_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.cteRecursionLevelLimit",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(100)),
    doc: "Most rounds a recursive common table expression may run before the query fails with \
          RECURSION_LEVEL_LIMIT_EXCEEDED; -1 removes the limit. A MAX RECURSION LEVEL clause on \
          the expression overrides it.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.cteRecursionLevelLimit"),
};

/// `spark.sql.cteRecursionRowLimit`.
pub static CTE_RECURSION_ROW_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.cteRecursionRowLimit",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(1_000_000)),
    doc: "Most rows a recursive common table expression may produce in all rounds before the \
          query fails with RECURSION_ROW_LIMIT_EXCEEDED; -1 removes the limit.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.cteRecursionRowLimit"),
};

/// `spark.sql.legacy.codingErrorAction`.
pub static LEGACY_CODING_ERROR_ACTION: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.codingErrorAction",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `encode` writes `?` for a character the charset cannot hold and `decode` \
          reads malformed input as U+FFFD; when false both raise \
          `MALFORMED_CHARACTER_CODING`. The session sets it from its Spark profile: `true` under \
          the 3.5 profile.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.codingErrorAction"),
};

/// `spark.sql.legacy.javaCharsets`.
pub static LEGACY_JAVA_CHARSETS: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.javaCharsets",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `encode` and `decode` also accept `windows-1252` and the ISO-8859 family \
          under Java's names; other Java charsets are not supported. When false they accept \
          only Spark's default seven. The session sets it from its Spark profile: `true` under \
          the 3.5 profile.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.javaCharsets"),
};

/// `spark.sql.binaryOutputStyle`.
pub static BINARY_OUTPUT_STYLE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.binaryOutputStyle",
    value_type: ValueType::Enum(&["UTF-8", "BASIC", "BASE64", "HEX", "HEX_DISCRETE"]),
    default: None,
    doc: "How `to_csv` and `to_xml` print a `BINARY` value: `UTF-8` text, `BASIC` signed byte \
          values (`[69, 97]`), `BASE64` without padding, `HEX` (`4561`) or `HEX_DISCRETE` \
          (`[45 61]`). When unset the values print as `HEX_DISCRETE`, as in Spark. \
          `CAST(binary AS STRING)` ignores the setting.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.binaryOutputStyle"),
};

/// `spark.sql.legacy.timeParserPolicy`.
pub static LEGACY_TIME_PARSER_POLICY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.timeParserPolicy",
    value_type: ValueType::Enum(&["EXCEPTION", "LEGACY", "CORRECTED"]),
    default: Some(ConfigValue::String(Cow::Borrowed("CORRECTED"))),
    doc: "How the datetime pattern functions (`date_format`, `to_date`, `to_timestamp`, \
          `unix_timestamp`, `from_unixtime`) and the JSON, CSV and XML functions read and print \
          patterns. `LEGACY` is the pre-3.0 behaviour: `SimpleDateFormat` for the datetime \
          functions, and a lenient commons-lang `FastDateFormat` for the `DATE` and `TIMESTAMP` \
          fields of the JSON, CSV and XML functions; `CORRECTED` and `EXCEPTION` use the \
          `DateTimeFormatter` patterns. Under `EXCEPTION` (the Spark 3.5 profile's default) JSON \
          and CSV file reads and `from_json`, `from_csv` and `from_xml` fail with \
          `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER` on a `DATE`, \
          `TIMESTAMP` or (with `timestampNTZFormat` named) `TIMESTAMP_NTZ` text that the \
          `DateTimeFormatter` pattern and the parsing fallback refuse and the legacy \
          `FastDateFormat` one reads; a JSON map value is NULL instead and its record malformed. \
          Nanosecond timestamps (`TIMESTAMP_LTZ(p)`, `TIMESTAMP_NTZ(p)`) are checked the same way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.timeParserPolicy"),
};

/// `spark.sql.legacy.statisticalAggregate`.
pub static LEGACY_STATISTICAL_AGGREGATE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.statisticalAggregate",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `stddev_samp`, `var_samp`, `covar_samp` and `corr` of a single row, and \
          `skewness` and `kurtosis` of values without variance, return NaN; when false they \
          return NULL, as Spark 4 does.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.statisticalAggregate"),
};

/// `spark.sql.legacy.viewSchemaBindingMode`.
pub static LEGACY_VIEW_SCHEMA_BINDING_MODE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.viewSchemaBindingMode",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When true, a permanent view may take `WITH SCHEMA BINDING | COMPENSATION | TYPE \
          EVOLUTION | EVOLUTION`, records its schema binding mode (shown by `DESCRIBE EXTENDED` \
          and `SHOW CREATE TABLE`) and reads by it; a view stored without a mode reads as \
          `BINDING`. When false, the clause is `FEATURE_NOT_ENABLED` and every view reads as \
          before the modes existed (see `viewSchemaCompensation`).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.viewSchemaBindingMode"),
};

/// `spark.sql.legacy.viewSchemaCompensation`.
pub static LEGACY_VIEW_SCHEMA_COMPENSATION: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.viewSchemaCompensation",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When true, a view created without `WITH SCHEMA` is `COMPENSATION` (a changed column \
          type is cast to the stored one with an ANSI cast) and a view without a mode casts so \
          when `viewSchemaBindingMode` is false; when false, such views are `BINDING` (only \
          up-casts are allowed).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.viewSchemaCompensation"),
};
