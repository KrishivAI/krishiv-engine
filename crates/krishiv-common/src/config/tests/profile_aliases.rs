// SPDX-License-Identifier: Apache-2.0
//! Connect profile and enum-alias config tests (kept out of `tests.rs`, which is at its size cap).

use super::*;

#[test]
fn the_connect_spark_profile_parses_and_defaults_to_auto() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&CONNECT_SPARK_PROFILE)
            .and_then(ConfigValue::as_str)
            .map(str::to_owned)
    };
    assert_eq!(get(&c).as_deref(), Some("auto"));
    for v in ["3.5", "4.0", "4.1", "4.2", "4.3", "auto"] {
        c.set("krishiv.connect.sparkProfile", v).unwrap();
        assert_eq!(get(&c).as_deref(), Some(v));
    }
    for bad in ["3.4", "4", "4.4", "latest", ""] {
        assert!(c.set("krishiv.connect.sparkProfile", bad).is_err(), "{bad}");
    }
}

/// The options text of every enum-typed Spark alias is what a Spark 4.3.0 `SET` of a bad value
/// prints (run 2026-12-02), in Spark's order, so a new alias or a reorder cannot drift.
#[test]
fn enum_aliases_list_their_options_in_spark_order() {
    let expected: &[(&str, &str)] = &[
        (
            "spark.sql.defaultCacheStorageLevel",
            "NONE, DISK_ONLY, DISK_ONLY_2, DISK_ONLY_3, MEMORY_ONLY, MEMORY_ONLY_2, \
             MEMORY_ONLY_SER, MEMORY_ONLY_SER_2, MEMORY_AND_DISK, MEMORY_AND_DISK_2, \
             MEMORY_AND_DISK_SER, MEMORY_AND_DISK_SER_2, OFF_HEAP",
        ),
        (
            "spark.sql.binaryOutputStyle",
            "UTF-8, BASIC, BASE64, HEX, HEX_DISCRETE",
        ),
        (
            "spark.sql.legacy.timeParserPolicy",
            "EXCEPTION, LEGACY, CORRECTED",
        ),
        (
            "spark.sql.avro.compression.codec",
            "bzip2, deflate, uncompressed, xz, snappy, zstandard",
        ),
        (
            "spark.sql.orc.compression.codec",
            "brotli, uncompressed, lz4, lzo, snappy, zlib, none, zstd",
        ),
        (
            "spark.sql.avro.datetimeRebaseModeInRead",
            "EXCEPTION, LEGACY, CORRECTED",
        ),
        (
            "spark.sql.sources.partitionOverwriteMode",
            "STATIC, DYNAMIC",
        ),
        ("spark.sql.storeAssignmentPolicy", "ANSI, LEGACY, STRICT"),
        // Spark 4.2.0, run 2026-12-23.
        (
            "spark.connect.session.planCompression.defaultAlgorithm",
            "NONE, ZSTD",
        ),
        (
            "spark.sql.legacy.ctePrecedencePolicy",
            "EXCEPTION, LEGACY, CORRECTED",
        ),
        ("spark.sql.mapKeyDedupPolicy", "EXCEPTION, LAST_WIN"),
        ("spark.sql.timestampType", "TIMESTAMP_NTZ, TIMESTAMP_LTZ"),
        (
            "spark.sql.execution.pandas.structHandlingMode",
            "legacy, row, dict",
        ),
        // An Iceberg conf, not a Spark `SQLConf`: Spark's `SET` takes any value. The values and
        // their order are from Iceberg's Spark configuration reference.
        (
            "spark.sql.iceberg.view.schema-binding-mode",
            "BINDING, COMPENSATION",
        ),
    ];
    let mut seen = BTreeSet::new();
    for e in REGISTRY {
        let (Some(alias), ValueType::Enum(allowed) | ValueType::ExactEnum(allowed)) =
            (e.spark_alias, e.value_type)
        else {
            continue;
        };
        let want = expected
            .iter()
            .find(|(k, _)| *k == alias)
            .unwrap_or_else(|| panic!("{alias}: enum alias without a pinned Spark options text"));
        assert_eq!(allowed.join(", "), want.1, "{alias}");
        seen.insert(alias);
    }
    assert_eq!(
        seen.len(),
        expected.len(),
        "a pinned alias is not registered"
    );
}
