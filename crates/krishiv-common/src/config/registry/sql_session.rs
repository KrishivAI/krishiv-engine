// SPDX-License-Identifier: Apache-2.0
//! The SQL-session entries (`krishiv.sql.*` with a Spark alias): ANSI mode, time zone, path, collations and the
//! store-assignment, CTE and map-key policies.

use std::borrow::Cow;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &ANSI_ENABLED,
    &SESSION_TIME_ZONE,
    &IO_TEXT_TIME_NANOS,
    &TIME_TYPE,
    &VARIANT_PUSH_INTO_SCAN,
    &IO_TEXT_INFER_TIME,
    &IO_TEXT_COMPRESSION_SUFFIXES,
    &IO_TEXT_JAVA_CHARSETS,
    &IO_JSON_EXACT_STRINGS,
    &IO_JSON_SORT_KEYS,
    &IO_JSON_SURROGATES,
    &IO_PARQUET_INFER_EMPTY_FILES,
    &IO_PARQUET_VARIANT_ANNOTATE,
    &IO_PARQUET_VARIANT_SHRED,
    &IO_PARQUET_VARIANT_INFER,
    &IO_PARQUET_VARIANT_FORCED,
    &IO_PARQUET_VARIANT_MAX_WIDTH,
    &IO_PARQUET_VARIANT_MAX_DEPTH,
    &IO_PARQUET_VARIANT_FIELD_STATISTICS,
    &IO_PARQUET_IGNORE_VARIANT_ANNOTATION,
    &IO_TEXT_SECOND_OFFSETS,
    &SQL_PATH_ENABLED,
    &SCHEMA_LEVEL_COLLATIONS_ENABLED,
    &TIME_TRAVEL_AT_SYNTAX_ENABLED,
    &SQL_DEFAULT_PATH,
    &STORE_ASSIGNMENT_POLICY,
    &CTE_PRECEDENCE_POLICY,
    &MAP_KEY_DEDUP_POLICY,
];

/// ANSI SQL mode (Spark 4 default: on).
pub static ANSI_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.ansi.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When true, follow ANSI SQL semantics: invalid casts and arithmetic overflow raise \
          errors instead of returning NULL.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.ansi.enabled"),
};

/// Session time zone.
pub static SESSION_TIME_ZONE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.session.timeZone",
    value_type: ValueType::TimeZone,
    default: None,
    doc: "Session time zone: a region ID such as `America/Los_Angeles` or a zone offset. \
          When unset, the local system time zone is used, as in Spark.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.session.timeZone"),
};

/// How many fraction digits a `TIME` read from a CSV or JSON file keeps.
pub static IO_TEXT_TIME_NANOS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.text.timeNanos",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a `TIME` value read from a CSV or JSON file keeps nine fraction digits (Spark \
          4.3.0) or is cut to six (Spark 4.2 with the default `TIME` grammar; a `timeFormat` pattern keeps every digit it reads). The session \
          sets it from its Spark profile: `true` under the 4.3 profile, `false` under older ones.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Spark's `TIME` gate (`spark.sql.timeType.enabled`, default off in 4.2 and 4.3).
pub static TIME_TYPE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.timeType.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether the `TIME` type is fully on, as Spark's `spark.sql.timeType.enabled`. Off, a `TIME` \
          value is still produced, compared, combined, aggregated, grouped, sorted and shown, but the \
          written type (a cast target, a typed `NULL`) and the time functions (`hour` or `extract` of a \
          `TIME`, `make_time`, `to_time`, `time_diff`, `time_trunc`, `TIME + interval`, `TIME - TIME`, \
          ...) are `UNSUPPORTED_TIME_TYPE`; CSV and JSON inference gives no `TIME`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: Some("spark.sql.timeType.enabled"),
};

/// Spark's `spark.sql.variant.pushVariantIntoScan`.
pub static VARIANT_PUSH_INTO_SCAN: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.variant.pushIntoScan",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a scan reads the fields a query extracts from a VARIANT column (`variant_get`, \
          `try_variant_get`, `::`, casts, null tests) in place of the whole variant (Spark's \
          `pushVariantIntoScan` rule). The session sets it from its Spark profile: `false` under \
          profiles before 4.1. A value that is not a Boolean is `INVALID_CONF_VALUE`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.pushVariantIntoScan"),
};

/// Whether CSV and JSON file-read schema inference may give `TIME`.
pub static IO_TEXT_INFER_TIME: ConfigEntry = ConfigEntry {
    key: "krishiv.io.text.inferTime",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether CSV and JSON file-read schema inference may \
          give `TIME` while `spark.sql.timeType.enabled` is on (Spark 4.3.0); Spark 4.2 infers a \
          time-only string as `TIMESTAMP` either way. The session sets it from its Spark profile: \
          `true` under the 4.3 profile, `false` under older ones. `schema_of_csv` follows the \
          session's Spark profile directly.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Which suffixes name the compression codec of a CSV, JSON or text file.
pub static IO_TEXT_COMPRESSION_SUFFIXES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.text.compressionSuffixes",
    value_type: ValueType::Enum(&["exact", "anyCase", "extended"]),
    default: Some(ConfigValue::String(Cow::Borrowed("extended"))),
    doc: "Which file suffixes make a CSV, JSON or text read decompress a file. `exact`: `.gz`, \
          `.deflate`, `.bz2`, `.lz4` and `.snappy` in lower case (Spark 3.5). `anyCase`: the same \
          in any case (Spark 4.0). `extended`: also `.gzip`, `.zst` and `.zstd`, in any case \
          (Spark 4.1 and later). A file with another suffix is read as text; a `.zst` or `.zstd` \
          file under the first two is `KRISHIV_UNSUPPORTED_FEATURE`. The session sets it from its \
          Spark profile.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether CSV and JSON files take Java's charset names.
pub static IO_TEXT_JAVA_CHARSETS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.text.javaCharsets",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether `encoding` of a CSV or JSON read or write takes any alias of a supported charset \
          (Spark 3.5) or only Spark 4's names (`iso-8859-1`, `us-ascii`, `utf-8`, in any case), \
          raising `INVALID_PARAMETER_VALUE.CHARSET` for another. The session sets it from its Spark \
          profile: `true` under the 3.5 profile. `spark.sql.legacy.javaCharsets` turns the aliases \
          on under any profile.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether a string column of a JSON read takes other values as written.
pub static IO_JSON_EXACT_STRINGS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.json.exactStrings",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a string column of a JSON file read without an `encoding` takes an object, array \
          or number as the file writes it (Spark 4.0 and later) or as Jackson writes it, without \
          white space and with Java's numbers (`1e2` is `100.0`; Spark 3.5). With an `encoding` it \
          is always the latter. The session sets it from its Spark profile: `false` under 3.5; \
          a value set by the user wins, so `true` under 3.5 gives the text as written, which Spark \
          3.5 has no switch for. Spark's `spark.sql.json.enableExactStringParsing`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: Some("spark.sql.json.enableExactStringParsing"),
};

/// Whether the JSON writer's `sortKeys` option takes effect.
pub static IO_JSON_SORT_KEYS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.json.sortKeys",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether the JSON write option `sortKeys` sorts columns, struct fields and map keys \
          (Spark 4.2 and later), or is ignored (Spark before 4.2). The session sets it from its \
          Spark profile: `false` under profiles before 4.2.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Whether JSON reads take encoded surrogates.
pub static IO_JSON_SURROGATES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.json.surrogates",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether a JSON file read without an `encoding` takes UTF-8 bytes that encode a surrogate \
          (a pair of them is its character, a lone one `?`) and a field name with a lone `\\ud800` \
          escape (Spark before 4.2), or such a string makes its record malformed (Spark 4.2 and \
          later). The session sets it from its Spark profile: `true` under profiles before 4.2.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether Parquet schema inference opens zero-byte files.
pub static IO_PARQUET_INFER_EMPTY_FILES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.inferFromEmptyFiles",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether Parquet schema inference opens a zero-byte file and fails on it with \
          `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` (Spark up to 4.2: the first file, or every \
          file under `mergeSchema`) or leaves it out (Spark 4.3.0). No read scans a zero-byte \
          file. The session sets it from its Spark profile: `true` under profiles before 4.3.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// Whether Parquet writes annotate a VARIANT group with the `VARIANT(1)` logical type.
pub static IO_PARQUET_VARIANT_ANNOTATE: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.annotateLogicalType",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet write annotates each VARIANT group (at any depth) with the Parquet \
          `VARIANT(1)` logical type (Spark 4.1 and later) or writes it as a plain group that only \
          the footer's Spark schema types `variant` (Spark 4.0, whose readers cannot open a file \
          with the annotation). The session sets it from its Spark profile: `false` under \
          profiles before 4.1. A write option of the Spark key's name overrides it for one \
          write, as in Spark. Spark's \
          `spark.sql.parquet.variant.annotateLogicalType.enabled`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.parquet.variant.annotateLogicalType.enabled"),
};

/// Whether Parquet writes shred VARIANT columns.
pub static IO_PARQUET_VARIANT_SHRED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.writeShredding.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet write stores the frequent fields of VARIANT columns as typed Parquet \
          columns (Parquet's variant shredding), as Spark does by default from 4.1. The session \
          sets it from its Spark profile: `false` under profiles before 4.1. Spark's \
          `spark.sql.variant.writeShredding.enabled`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.writeShredding.enabled"),
};

/// Whether a shredding Parquet write infers each file's shredding schema.
pub static IO_PARQUET_VARIANT_INFER: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.inferShreddingSchema",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet write that shreds VARIANT columns infers the shredding schema of \
          each file from its first 4,096 rows. Off, VARIANT columns are written unshredded. \
          Spark's `spark.sql.variant.inferShreddingSchema`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.inferShreddingSchema"),
};

/// The shredding schema Parquet writes use in place of an inferred one.
pub static IO_PARQUET_VARIANT_FORCED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.forceShreddingSchemaForTest",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "For tests. A DDL type (`array<bigint>`) or field list (`a int, b string`) that a \
          shredding Parquet write uses for every VARIANT column instead of inferring a schema \
          per file; empty infers. Spark's `spark.sql.variant.forceShreddingSchemaForTest`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.forceShreddingSchemaForTest"),
};

/// The most columns the shredded VARIANT columns of one Parquet file use.
pub static IO_PARQUET_VARIANT_MAX_WIDTH: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.shredding.maxSchemaWidth",
    value_type: ValueType::Int32 { min: i32::MIN },
    default: Some(ConfigValue::Int(300)),
    doc: "The most `value` and `typed_value` columns that shredding adds to one Parquet file, \
          over all its VARIANT columns together. Spark's \
          `spark.sql.variant.shredding.maxSchemaWidth`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.shredding.maxSchemaWidth"),
};

/// How deep into a VARIANT value Parquet writes shred.
pub static IO_PARQUET_VARIANT_MAX_DEPTH: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.shredding.maxSchemaDepth",
    value_type: ValueType::Int32 { min: i32::MIN },
    default: Some(ConfigValue::Int(50)),
    doc: "How many levels of objects and arrays of a VARIANT value a Parquet write shreds; what \
          is nested deeper stays in `value`. Spark's `spark.sql.variant.shredding.maxSchemaDepth`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.variant.shredding.maxSchemaDepth"),
};

/// Whether shredding schemas are inferred with Spark 4.3's algorithm.
pub static IO_PARQUET_VARIANT_FIELD_STATISTICS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.variant.shredding.fieldStatistics",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether a Parquet write infers VARIANT shredding schemas as Spark 4.3 does (from \
          per-field statistics: an object keeps its most frequent fields, a rare array gets no \
          typed elements) or as Spark 4.1 and 4.2 do. The session sets it from its Spark \
          profile: `true` from 4.3.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Whether Parquet reads treat a `VARIANT`-annotated group as its plain struct.
pub static IO_PARQUET_IGNORE_VARIANT_ANNOTATION: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.ignoreVariantAnnotation",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether a Parquet read may read a group annotated `VARIANT` as a struct of its \
          fields when the read schema asks for a struct there (`struct<value: binary, \
          metadata: binary>`). Off, such a read fails with `FAILED_READ_FILE.NO_HINT`, as \
          Spark 4.1 and later fail it. A column the read schema types `variant` reads as a \
          variant either way. Spark reads it from the session only, so a read option of this \
          name is ignored. Spark's `spark.sql.parquet.ignoreVariantAnnotation`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.parquet.ignoreVariantAnnotation"),
};

/// Whether CSV and JSON writes and `to_json` / `to_csv` / `to_xml` keep the seconds of a zone
/// offset.
pub static IO_TEXT_SECOND_OFFSETS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.text.secondOffsets",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether CSV and JSON writes, `to_json`, `to_csv` and `to_xml` of a `TIMESTAMP` with the \
          default `timestampFormat` (outside `timeParserPolicy=LEGACY`) keep the \
          seconds of a zone offset (`yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]`: `-07:52:58` for \
          `America/Los_Angeles` before 1883, Spark 4.0 and later) or drop them (`[XXX]`: `-07:52`, \
          Spark 3.5). The session sets it from its Spark profile: `true` from the 4.0 profile on, \
          `false` under 3.5. Spark's `spark.sql.files.supportSecondOffsetFormat`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: Some("spark.sql.files.supportSecondOffsetFormat"),
};

/// Whether `SET PATH` is allowed.
pub static SQL_PATH_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.path.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether `SET PATH` (the SQL standard routine and relation search path) is enabled.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.path.enabled"),
};

/// Whether schema-level default collations (`CREATE|ALTER SCHEMA .. DEFAULT COLLATION`) are allowed.
pub static SCHEMA_LEVEL_COLLATIONS_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.collation.schemaLevel.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether a schema may have a default collation (`CREATE SCHEMA .. DEFAULT COLLATION`, \
          `ALTER SCHEMA .. DEFAULT COLLATION`). Off, as in Spark 4.2, the clause is \
          `UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS`. On, the schema stores it and `DESCRIBE \
          SCHEMA` shows it; tables, views and functions are not created in such a schema yet \
          (Spark gives their strings the schema's collation; Krishiv does not apply it).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.collation.schemaLevel.enabled"),
};

/// Whether a table name may carry a time travel suffix (`name@v123`, `name@20240101000000000`).
pub static TIME_TRAVEL_AT_SYNTAX_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.timeTravel.atSyntax.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a table name in a query can carry a time travel suffix: `name@v123` (a version) or \
          `name@20240101000000000` (yyyyMMddHHmmssSSS). This setting only enables parsing the \
          suffix: reading an older version or timestamp is not supported yet, so a read with a \
          suffix is `UNSUPPORTED_FEATURE.TIME_TRAVEL`. Off, `@` in a table name is \
          `UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX` at parse time (Spark 4.3).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.timeTravel.atSyntax.enabled"),
};

/// What `DEFAULT_PATH` expands to.
pub static SQL_DEFAULT_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.defaultPath",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "What `DEFAULT_PATH` expands to: a comma-separated `SET PATH` element list without `PATH`. \
          Empty means `system.builtin, system.session, current_schema`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.defaultPath"),
};

/// Table-insertion type coercion policy.
pub static STORE_ASSIGNMENT_POLICY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.storeAssignmentPolicy",
    value_type: ValueType::Enum(&["ANSI", "LEGACY", "STRICT"]),
    default: Some(ConfigValue::String(Cow::Borrowed("ANSI"))),
    doc: "Type coercion rules when inserting a value into a column of a different type.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.storeAssignmentPolicy"),
};

/// How nested `WITH` definitions with the same name resolve.
pub static CTE_PRECEDENCE_POLICY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.ctePrecedencePolicy",
    value_type: ValueType::Enum(&["EXCEPTION", "LEGACY", "CORRECTED"]),
    default: Some(ConfigValue::String(Cow::Borrowed("CORRECTED"))),
    doc: "How nested WITH definitions with the same name resolve: EXCEPTION fails on a \
          nested definition shadowing an outer one, LEGACY inlines outer definitions first, \
          CORRECTED lets inner definitions shadow outer ones.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.ctePrecedencePolicy"),
};

/// Map key deduplication policy.
pub static MAP_KEY_DEDUP_POLICY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.mapKeyDedupPolicy",
    value_type: ValueType::Enum(&["EXCEPTION", "LAST_WIN"]),
    default: Some(ConfigValue::String(Cow::Borrowed("EXCEPTION"))),
    doc: "How duplicate map keys are handled by the map functions (`map`, `map_concat`, \
          `map_from_arrays`, `map_from_entries`, `str_to_map`): `EXCEPTION` fails the query, \
          `LAST_WIN` keeps the value inserted last.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.mapKeyDedupPolicy"),
};
