// SPDX-License-Identifier: Apache-2.0
//! Tests for the typed configuration registry: keys, defaults, parsing, aliases and the snapshot.
use std::collections::BTreeSet;
use std::time::Duration;

use super::*;
use crate::error::ErrorClass;

mod readiness;

#[test]
fn defaults_are_returned_when_unset() {
    let c = Config::new();
    assert_eq!(c.get(&ANSI_ENABLED), Some(&ConfigValue::Bool(true)));
    assert_eq!(
        c.get(&TARGET_PARTITION_BYTES),
        Some(&ConfigValue::Size(128 * 1024 * 1024))
    );
    assert_eq!(c.get(&SESSION_TIME_ZONE), None);
    assert_eq!(
        c.get(&ANSI_ENABLED).and_then(ConfigValue::as_bool),
        Some(true)
    );
}

#[test]
fn parses_each_value_type() {
    let mut c = Config::new();
    c.set("krishiv.sql.ansi.enabled", " FALSE ").unwrap();
    c.set("krishiv.exec.targetPartitionBytes", "64m").unwrap();
    c.set("krishiv.network.timeout", "90s").unwrap();
    c.set("krishiv.sql.shuffle.partitionsHint", "400").unwrap();
    c.set("krishiv.sql.storeAssignmentPolicy", "legacy")
        .unwrap();
    c.set("krishiv.sql.session.timeZone", "America/Los_Angeles")
        .unwrap();
    assert_eq!(c.get(&ANSI_ENABLED), Some(&ConfigValue::Bool(false)));
    assert_eq!(
        c.get(&TARGET_PARTITION_BYTES),
        Some(&ConfigValue::Size(64 * 1024 * 1024))
    );
    assert_eq!(
        c.get(&NETWORK_TIMEOUT).and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(90))
    );
    assert_eq!(
        c.get(&SHUFFLE_PARTITIONS_HINT),
        Some(&ConfigValue::Int(400))
    );
    // Enum values match case-insensitively and are stored canonically.
    assert_eq!(
        c.get(&STORE_ASSIGNMENT_POLICY)
            .and_then(ConfigValue::as_str),
        Some("LEGACY")
    );
    assert_eq!(
        c.get(&SESSION_TIME_ZONE).and_then(ConfigValue::as_str),
        Some("America/Los_Angeles")
    );
}

#[test]
fn size_and_duration_units() {
    let size = |s| ValueType::Size.parse(s);
    assert_eq!(size("1024"), Ok(ConfigValue::Size(1024)));
    assert_eq!(size("2k"), Ok(ConfigValue::Size(2048)));
    assert_eq!(size("1GB"), Ok(ConfigValue::Size(1 << 30)));
    assert!(size("12xb").is_err());
    assert!(size("-1").is_err());
    assert!(size("99999999999999999999t").is_err());
    let dur = |s| ValueType::Duration.parse(s);
    assert_eq!(
        dur("120"),
        Ok(ConfigValue::Duration(Duration::from_secs(120)))
    );
    assert_eq!(
        dur("250ms"),
        Ok(ConfigValue::Duration(Duration::from_millis(250)))
    );
    assert_eq!(
        dur("2min"),
        Ok(ConfigValue::Duration(Duration::from_secs(120)))
    );
    assert_eq!(
        dur("1h"),
        Ok(ConfigValue::Duration(Duration::from_secs(3600)))
    );
    assert!(dur("1 fortnight").is_err());
    let millis = |s| ValueType::Millis.parse(s);
    assert_eq!(
        millis("250"),
        Ok(ConfigValue::Duration(Duration::from_millis(250)))
    );
    assert_eq!(
        millis("2s"),
        Ok(ConfigValue::Duration(Duration::from_secs(2)))
    );
    assert_eq!(
        millis("soon"),
        Err(
            "expected a duration such as `500ms` or `120s` (a bare number is milliseconds)"
                .to_owned()
        )
    );
}

#[test]
fn metrics_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&METRICS_ENABLED).and_then(ConfigValue::as_bool),
        Some(false)
    );
    c.set("krishiv.metrics.enabled", "true").unwrap();
    assert_eq!(
        c.get(&METRICS_ENABLED).and_then(ConfigValue::as_bool),
        Some(true)
    );
    for bad in ["yes", "1", ""] {
        let e = c.set("krishiv.metrics.enabled", bad).unwrap_err();
        assert_eq!(
            e.error_class(),
            crate::error::ErrorClass::KrishivInvalidConfigValue,
            "{bad}"
        );
    }
    // A rejected value leaves the setting.
    assert_eq!(
        c.get(&METRICS_ENABLED).and_then(ConfigValue::as_bool),
        Some(true)
    );
}

#[test]
fn memory_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&MEMORY_LIMIT), None);
    assert_eq!(
        c.get(&MEMORY_RESERVATION_QUANTUM)
            .and_then(ConfigValue::as_size),
        Some(1024 * 1024)
    );
    assert_eq!(
        c.get(&MEMORY_SPILL_WAIT_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(2))
    );
    c.set("krishiv.memory.limit", "2g").unwrap();
    c.set("krishiv.memory.reservationQuantum", "64k").unwrap();
    c.set("krishiv.memory.spillWaitTimeout", "500ms").unwrap();
    assert_eq!(
        c.get(&MEMORY_ABORT_RELEASE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(30))
    );
    c.set("krishiv.memory.abortReleaseTimeout", "1min").unwrap();
    assert_eq!(
        c.get(&MEMORY_ABORT_RELEASE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(60))
    );
    assert_eq!(
        c.get(&MEMORY_LIMIT).and_then(ConfigValue::as_size),
        Some(2 << 30)
    );
    assert_eq!(
        c.get(&MEMORY_RESERVATION_QUANTUM)
            .and_then(ConfigValue::as_size),
        Some(64 << 10)
    );
    assert_eq!(
        c.get(&MEMORY_SPILL_WAIT_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_millis(500))
    );
    assert!(c.set("krishiv.memory.limit", "lots").is_err());
}

#[test]
fn the_exec_seed_is_unset_until_given() {
    let mut c = Config::new();
    assert_eq!(c.get(&EXEC_SEED), None);
    c.set("krishiv.exec.seed", "-7").unwrap();
    assert_eq!(c.get(&EXEC_SEED).and_then(ConfigValue::as_int), Some(-7));
    assert!(c.set("krishiv.exec.seed", "abc").is_err());
}

#[test]
fn late_fetch_max_rows_parses_and_defaults() {
    let mut c = Config::new();
    let get = |c: &Config| c.get(&LATE_FETCH_MAX_ROWS).and_then(ConfigValue::as_int);
    assert_eq!(get(&c), Some(50));
    c.set("krishiv.exec.lateFetch.maxRows", "0").unwrap();
    assert_eq!(get(&c), Some(0));
    assert!(c.set("krishiv.exec.lateFetch.maxRows", "many").is_err());
}

/// The shared broadcast cap is a size, unset (0) by default.
#[test]
fn shared_broadcast_bytes_parses_and_defaults_to_no_cap() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_JOIN_SHARED_BROADCAST_BYTES)
            .and_then(ConfigValue::as_size)
    };
    assert_eq!(get(&c), Some(0));
    c.set("krishiv.exec.join.sharedBroadcastBytes", "256m")
        .unwrap();
    assert_eq!(get(&c), Some(256 << 20));
    assert!(
        c.set("krishiv.exec.join.sharedBroadcastBytes", "big")
            .is_err()
    );
}

#[test]
fn bloom_at_scale_is_on_by_default_and_parses() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&RUNTIME_FILTER_BLOOM_AT_SCALE)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.runtimeFilter.bloom.atScale", "false")
        .unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(
        c.set("krishiv.runtimeFilter.bloom.atScale", "sometimes")
            .is_err()
    );
    // The experimental key it graduated from never shipped and is not registered.
    assert!(
        c.set("krishiv.experimental.runtimeFilterBloomAtScale", "true")
            .is_err()
    );
}

#[test]
fn bloom_memory_tier_defaults_on_and_parses() {
    let mut c = Config::new();
    let tier = |c: &Config| {
        c.get(&RUNTIME_FILTER_BLOOM_MEMORY_TIER)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(tier(&c), Some(true));
    c.set("krishiv.runtimeFilter.bloom.memoryTier", "false")
        .unwrap();
    assert_eq!(tier(&c), Some(false));
    assert!(
        c.set("krishiv.runtimeFilter.bloom.memoryTier", "maybe")
            .is_err()
    );
    // Part A of Polars item 2 (the 8x ratio as a key) was killed: no key.
    assert!(
        c.set("krishiv.runtimeFilter.bloom.atScaleRatio", "8")
            .is_err()
    );
}

#[test]
fn spill_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&SPILL_DIR)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
            c.get(&SPILL_MAX_BYTES).and_then(ConfigValue::as_size),
            c.get(&SPILL_COMPRESSION)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
            c.get(&SPILL_ZSTD_LEVEL).and_then(ConfigValue::as_int),
        )
    };
    assert_eq!(get(&c), (None, Some(64 << 30), Some("lz4".into()), Some(1)));
    c.set("krishiv.spill.dir", "/mnt/ssd/spill").unwrap();
    c.set("krishiv.spill.maxBytes", "10g").unwrap();
    c.set("krishiv.spill.compression", "ZSTD").unwrap();
    c.set("krishiv.spill.zstd.level", "9").unwrap();
    assert_eq!(
        get(&c),
        (
            Some("/mnt/ssd/spill".into()),
            Some(10 << 30),
            Some("zstd".into()),
            Some(9)
        )
    );
    assert!(c.set("krishiv.spill.compression", "gzip").is_err());
    assert!(c.set("krishiv.spill.maxBytes", "lots").is_err());
}

#[test]
fn ndv_sampling_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&NDV_SAMPLING_ENABLED).and_then(ConfigValue::as_bool),
            c.get(&NDV_SAMPLING_ROWS).and_then(ConfigValue::as_int),
            c.get(&NDV_SAMPLING_TIMEOUT)
                .and_then(ConfigValue::as_duration),
        )
    };
    assert_eq!(
        get(&c),
        (
            Some(true),
            Some(131_072),
            Some(std::time::Duration::from_secs(5))
        )
    );
    c.set("krishiv.optimizer.ndvSampling.enabled", "false")
        .unwrap();
    c.set("krishiv.optimizer.ndvSampling.rows", "1000").unwrap();
    c.set("krishiv.optimizer.ndvSampling.timeout", "1s")
        .unwrap();
    assert_eq!(
        get(&c),
        (
            Some(false),
            Some(1000),
            Some(std::time::Duration::from_secs(1))
        )
    );
    assert!(c.set("krishiv.optimizer.ndvSampling.rows", "0").is_err());
    assert!(c.set("krishiv.optimizer.ndvSampling.rows", "many").is_err());
    assert!(
        c.set("krishiv.optimizer.ndvSampling.timeout", "soon")
            .is_err()
    );
}

#[test]
fn avro_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&AVRO_COMPRESSION_CODEC)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
            c.get(&AVRO_DATETIME_REBASE_MODE_IN_READ)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
        )
    };
    assert_eq!(get(&c), (Some("snappy".into()), Some("EXCEPTION".into())));
    c.set("spark.sql.avro.compression.codec", "DEFLATE")
        .unwrap();
    c.set("spark.sql.avro.datetimeRebaseModeInRead", "corrected")
        .unwrap();
    assert_eq!(get(&c), (Some("deflate".into()), Some("CORRECTED".into())));
    // The Krishiv keys address the same entries as the Spark aliases.
    c.set("krishiv.sql.avro.compression.codec", "uncompressed")
        .unwrap();
    c.set("krishiv.sql.avro.datetimeRebaseModeInRead", "LEGACY")
        .unwrap();
    assert_eq!(
        get(&c),
        (Some("uncompressed".into()), Some("LEGACY".into()))
    );
    assert!(c.set("spark.sql.avro.compression.codec", "gzip").is_err());
    assert!(
        c.set("spark.sql.avro.datetimeRebaseModeInRead", "never")
            .is_err()
    );
}

#[test]
fn legacy_charset_switches_parse_and_default() {
    for (alias, entry) in [
        ("spark.sql.legacy.javaCharsets", &LEGACY_JAVA_CHARSETS),
        (
            "spark.sql.legacy.codingErrorAction",
            &LEGACY_CODING_ERROR_ACTION,
        ),
    ] {
        let mut c = Config::default();
        assert_eq!(c.get(entry).and_then(ConfigValue::as_bool), Some(false));
        c.set(alias, "true").unwrap();
        assert_eq!(c.get(entry).and_then(ConfigValue::as_bool), Some(true));
        assert!(c.set(alias, "sometimes").is_err());
        assert_eq!(lookup(alias).map(|e| e.key), Some(entry.key));
    }
}

#[test]
fn map_key_dedup_policy_parses_and_defaults() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&MAP_KEY_DEDUP_POLICY).and_then(ConfigValue::as_str),
        Some("EXCEPTION")
    );
    c.set("krishiv.sql.mapKeyDedupPolicy", "LAST_WIN").unwrap();
    assert_eq!(
        c.get(&MAP_KEY_DEDUP_POLICY).and_then(ConfigValue::as_str),
        Some("LAST_WIN")
    );
    // The Spark alias sets the same entry.
    c.set("spark.sql.mapKeyDedupPolicy", "EXCEPTION").unwrap();
    assert_eq!(
        c.get(&MAP_KEY_DEDUP_POLICY).and_then(ConfigValue::as_str),
        Some("EXCEPTION")
    );
    assert!(c.set("spark.sql.mapKeyDedupPolicy", "FIRST_WIN").is_err());
    assert_eq!(
        c.get(&MAP_KEY_DEDUP_POLICY).and_then(ConfigValue::as_str),
        Some("EXCEPTION")
    );
}

#[test]
fn invalid_values_are_typed_errors() {
    let mut c = Config::new();
    for (k, v) in [
        ("krishiv.sql.ansi.enabled", "1"),
        ("krishiv.exec.targetPartitionBytes", "big"),
        ("krishiv.sql.shuffle.partitionsHint", "4.5"),
        ("krishiv.sql.storeAssignmentPolicy", "LOOSE"),
        ("spark.sql.ansi.enabled", "yes"),
        ("spark.sql.legacy.ctePrecedencePolicy", "sometimes"),
    ] {
        let e = c.set(k, v).unwrap_err();
        // A Spark key fails with Spark's class and state (Spark 4.2.0 and 4.3.0 runs).
        let (class, state) = match k {
            "spark.sql.ansi.enabled" => (ErrorClass::InvalidConfValueTypeMismatch, "22022"),
            "spark.sql.legacy.ctePrecedencePolicy" => {
                (ErrorClass::InvalidConfValueOutOfRangeOfOptions, "22022")
            }
            _ => (ErrorClass::KrishivInvalidConfigValue, "22023"),
        };
        assert_eq!(e.error_class(), class, "{k}");
        assert_eq!(e.sql_state(), Some(state), "{k}");
    }
    // A failed set leaves the previous value in place.
    assert_eq!(c.get(&ANSI_ENABLED), Some(&ConfigValue::Bool(true)));
}

#[test]
fn cte_precedence_policy_parses_and_defaults() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&CTE_PRECEDENCE_POLICY).and_then(ConfigValue::as_str),
        Some("CORRECTED")
    );
    for (raw, canonical) in [
        ("EXCEPTION", "EXCEPTION"),
        ("legacy", "LEGACY"),
        (" Corrected ", "CORRECTED"),
    ] {
        c.set("spark.sql.legacy.ctePrecedencePolicy", raw).unwrap();
        assert_eq!(
            c.get(&CTE_PRECEDENCE_POLICY).and_then(ConfigValue::as_str),
            Some(canonical),
            "{raw}"
        );
    }
    let e = c
        .set("spark.sql.legacy.ctePrecedencePolicy", "sometimes")
        .unwrap_err();
    // Spark 4.2.0 and 4.3.0 (run 2026-12-01) raise this class and list the same three options.
    assert_eq!(
        e.error_class(),
        ErrorClass::InvalidConfValueOutOfRangeOfOptions
    );
    assert!(e.message().contains("sometimes"), "{e}");
    assert!(e.message().contains("EXCEPTION, LEGACY, CORRECTED"), "{e}");
    // A rejected value leaves the previous one in place.
    assert_eq!(
        c.get(&CTE_PRECEDENCE_POLICY).and_then(ConfigValue::as_str),
        Some("CORRECTED")
    );
    // The Krishiv key takes the same values as its Spark alias.
    c.set("krishiv.sql.legacy.ctePrecedencePolicy", "exception")
        .unwrap();
    assert_eq!(
        c.get(&CTE_PRECEDENCE_POLICY).and_then(ConfigValue::as_str),
        Some("EXCEPTION")
    );
}

/// Spark's `byteFromString` (Spark 4.2 oracle, `ops/reports/2026-11-03-broadcast-threshold-semantics.md`).
#[test]
fn signed_sizes_parse_as_spark_does() {
    let size = |s| ValueType::SignedSize.parse(s);
    for (raw, want) in [
        ("10485760", 10 << 20),
        ("-1", -1),
        ("-10", -10),
        ("0", 0),
        ("10m", 10 << 20),
        ("10MB", 10 << 20),
        ("10mb", 10 << 20),
        (" 10m ", 10 << 20),
        ("-1m", -(1 << 20)),
        ("- 1", -1),
        ("-  1m", -(1 << 20)),
        ("1g", 1 << 30),
        ("1t", 1 << 40),
        ("1p", 1 << 50),
        ("9223372036854775807", i64::MAX),
        ("8589934591g", i64::MAX - (1 << 30) + 1),
    ] {
        assert_eq!(size(raw), Ok(ConfigValue::Int(want)), "{raw}");
    }
    for raw in [
        "1.5m",
        "1x",
        "abc",
        "",
        "-",
        "--1",
        "+5m",
        "10 m",
        "1e3",
        "9223372036854775808",
        "8589934592g",
    ] {
        assert!(size(raw).is_err(), "{raw}");
    }
}

#[test]
fn the_broadcast_threshold_defaults_to_10_mib_under_both_keys() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&AUTO_BROADCAST_JOIN_THRESHOLD),
        Some(&ConfigValue::Int(10 << 20))
    );
    c.set("spark.sql.autoBroadcastJoinThreshold", "-1").unwrap();
    assert_eq!(
        c.get(&AUTO_BROADCAST_JOIN_THRESHOLD),
        Some(&ConfigValue::Int(-1))
    );
    assert!(
        c.set("krishiv.sql.autoBroadcastJoinThreshold", "1.5m")
            .is_err()
    );
    assert_eq!(
        lookup("spark.sql.autoBroadcastJoinThreshold").map(|e| e.key),
        Some(AUTO_BROADCAST_JOIN_THRESHOLD.key)
    );
}

#[test]
fn spark_aliases_map_to_krishiv_keys() {
    let mut c = Config::new();
    assert_eq!(
        LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key,
        "krishiv.sql.legacy.skipTypeValidationOnAlterPartition"
    );
    assert_eq!(
        lookup("spark.sql.legacy.skipTypeValidationOnAlterPartition").map(|e| e.key),
        Some(LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key)
    );
    assert_eq!(
        c.get(&LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION),
        Some(&ConfigValue::Bool(false))
    );
    assert_eq!(c.set("spark.sql.ansi.enabled", "false").unwrap(), None);
    assert_eq!(c.get(&ANSI_ENABLED), Some(&ConfigValue::Bool(false)));
    assert_eq!(
        c.get(&IO_TEXT_SECOND_OFFSETS),
        Some(&ConfigValue::Bool(true))
    );
    c.set("spark.sql.files.supportSecondOffsetFormat", "false")
        .unwrap();
    assert_eq!(
        c.get(&IO_TEXT_SECOND_OFFSETS),
        Some(&ConfigValue::Bool(false))
    );
    assert!(c.set("krishiv.io.text.secondOffsets", "maybe").is_err());
    assert_eq!(
        lookup("spark.sql.session.timeZone").map(|e| e.key),
        Some(SESSION_TIME_ZONE.key)
    );
    assert_eq!(
        lookup("spark.sql.legacy.ctePrecedencePolicy").map(|e| e.key),
        Some(CTE_PRECEDENCE_POLICY.key)
    );
    assert_eq!(
        lookup("krishiv.sql.ansi.enabled").map(|e| e.key),
        Some(ANSI_ENABLED.key)
    );
    assert_eq!(
        lookup("spark.sql.collation.schemaLevel.enabled").map(|e| e.key),
        Some(SCHEMA_LEVEL_COLLATIONS_ENABLED.key)
    );
}

/// Schema-level collations: off by default (Spark 4.2), a boolean.
#[test]
fn schema_level_collations_default_off_and_parse() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&SCHEMA_LEVEL_COLLATIONS_ENABLED),
        Some(&ConfigValue::Bool(false))
    );
    c.set("spark.sql.collation.schemaLevel.enabled", "true")
        .unwrap();
    assert_eq!(
        c.get(&SCHEMA_LEVEL_COLLATIONS_ENABLED),
        Some(&ConfigValue::Bool(true))
    );
    assert!(
        c.set("krishiv.sql.collation.schemaLevel.enabled", "maybe")
            .is_err()
    );
}

#[test]
fn unknown_spark_key_warns_and_is_kept_verbatim() {
    let mut c = Config::new();
    let w = c.set("spark.some.unknown", "x").unwrap();
    assert_eq!(
        w,
        Some(ConfigWarning::UnknownKey {
            key: "spark.some.unknown".to_owned()
        })
    );
    assert_eq!(c.get_unregistered("spark.some.unknown"), Some("x"));
}

#[test]
fn unknown_krishiv_key_is_an_error() {
    let mut c = Config::new();
    let e = c.set("krishiv.no.such.key", "1").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnknownConfig);
    assert!(e.message().contains("krishiv.no.such.key"));
    let e = c
        .set("krishiv.experimental.noSuchFeature", "true")
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnknownConfig);
}

#[test]
fn from_pairs_collects_warnings_and_stops_at_first_error() {
    let (c, w) = Config::from_pairs([
        ("spark.sql.ansi.enabled", "false"),
        ("spark.unknown.a", "1"),
    ])
    .unwrap();
    assert_eq!(c.get(&ANSI_ENABLED), Some(&ConfigValue::Bool(false)));
    assert_eq!(w.len(), 1);
    assert!(Config::from_pairs([("krishiv.bogus", "1")]).is_err());
}

#[test]
fn registry_is_well_formed() {
    let mut keys = BTreeSet::new();
    for e in REGISTRY {
        assert!(e.key.starts_with("krishiv."), "{}", e.key);
        assert!(keys.insert(e.key), "duplicate key {}", e.key);
        if let Some(alias) = e.spark_alias {
            assert!(alias.starts_with("spark."), "{alias}");
            assert!(keys.insert(alias), "duplicate alias {alias}");
        }
        assert!(
            !e.doc.is_empty() && !e.version_added.is_empty(),
            "{}",
            e.key
        );
        if let Some(d) = &e.default {
            // Defaults have the entry's type and round-trip through the parser.
            assert_eq!(
                e.value_type.parse(&d.to_string()).as_ref(),
                Ok(d),
                "{}",
                e.key
            );
        }
        if e.key.starts_with(crate::experimental::PREFIX) {
            assert_eq!(e.value_type, ValueType::Bool, "{}", e.key);
            assert_eq!(e.default, Some(ConfigValue::Bool(false)), "{}", e.key);
        }
    }
}

#[test]
fn docs_markdown_lists_every_entry_deterministically() {
    let md = docs_markdown();
    assert!(md.contains("\n# Krishiv configuration reference\n"));
    assert!(md.contains(
        "| Key | Type | Default | Scope | Settable by | Since | Spark alias | Description |"
    ));
    for e in REGISTRY {
        assert!(md.contains(&format!("| `{}` |", e.key)), "{}", e.key);
    }
    assert!(
        md.contains("| `krishiv.exec.targetPartitionBytes` | size | `128MB` | session | admin |")
    );
    assert!(md.contains("`spark.sql.ansi.enabled`"));
    assert!(md.contains("enum (`ANSI`, `LEGACY`, `STRICT`)"));
    let rows: Vec<&str> = md.lines().filter(|l| l.starts_with("| `")).collect();
    // Sorted by key (a key may be a prefix of another: `maxSessions`,
    // `maxSessionsPerPrincipal`), not by the whole line.
    let key = |row: &&str| row.split('`').nth(1).unwrap_or_default().to_owned();
    let mut sorted = rows.clone();
    sorted.sort_unstable_by_key(key);
    assert_eq!(rows, sorted);
    assert_eq!(md, docs_markdown());
}

#[test]
fn session_time_zone_is_validated() {
    let mut c = Config::new();
    for ok in [
        "UTC",
        "Z",
        "America/Los_Angeles",
        "Etc/GMT+8",
        "+08:00",
        "-0530",
        "+8",
        "GMT+02:00",
        "PST",
    ] {
        c.set("spark.sql.session.timeZone", ok).unwrap();
        assert_eq!(
            c.get(&SESSION_TIME_ZONE).and_then(ConfigValue::as_str),
            Some(ok)
        );
    }
    for bad in [
        "",
        "Mars/ Olympus",
        "+25:00",
        "UTC+25",
        "GMT-19:00",
        "UT+08:75",
        "+08:75",
        "+8:0",
        "1/2",
        "a//b",
        " UTC ",
        "UTC ",
        " +01:00",
        "Europe/Paris\t",
    ] {
        let e = c.set("spark.sql.session.timeZone", bad).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInvalidConfigValue,
            "{bad}"
        );
    }
}

/// A rejected value for a Spark key raises what a Spark 4.3.0 server raises.
#[test]
fn a_spark_key_rejects_a_value_with_sparks_error() {
    for (key, value, class, parameter) in [
        (
            "spark.sql.shuffle.partitions",
            "abc",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "int"),
        ),
        (
            "spark.sql.shuffle.partitions",
            "99999999999",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "int"),
        ),
        (
            "spark.sql.shuffle.partitions",
            "0",
            ErrorClass::InvalidConfValueRequirement,
            (
                "confRequirement",
                "The value of spark.sql.shuffle.partitions must be positive",
            ),
        ),
        (
            "spark.sql.files.maxPartitionNum",
            "-1",
            ErrorClass::InvalidConfValueRequirement,
            (
                "confRequirement",
                "The maximum number of partitions must be a positive integer.",
            ),
        ),
        (
            "spark.sql.session.localRelationSizeLimit",
            "x",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "long"),
        ),
        (
            "spark.sql.ansi.enabled",
            "yes",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "boolean"),
        ),
        (
            "spark.sql.autoBroadcastJoinThreshold",
            "abc",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "bytes in BYTE"),
        ),
        (
            "spark.sql.timestampType",
            "x",
            ErrorClass::InvalidConfValueOutOfRangeOfOptions,
            ("confOptions", "TIMESTAMP_NTZ, TIMESTAMP_LTZ"),
        ),
        // Spark takes `-1` here; Krishiv does not, so the class is its own.
        (
            "spark.sql.files.openCostInBytes",
            "-1",
            ErrorClass::KrishivInvalidConfigValue,
            ("key", "\"spark.sql.files.openCostInBytes\""),
        ),
        // Not a Spark key.
        (
            "krishiv.metrics.enabled",
            "yes",
            ErrorClass::KrishivInvalidConfigValue,
            ("key", "\"krishiv.metrics.enabled\""),
        ),
    ] {
        let e = Config::new().set(key, value).unwrap_err();
        assert_eq!(e.error_class(), class, "{key}={value}");
        assert!(
            e.message_parameters()
                .contains(&(parameter.0, parameter.1.to_owned())),
            "{key}={value}: {:?}",
            e.message_parameters()
        );
    }
}

#[test]
fn partition_overwrite_mode_defaults_to_static() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&PARTITION_OVERWRITE_MODE)
            .and_then(ConfigValue::as_str),
        Some("STATIC")
    );
    c.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .unwrap();
    assert_eq!(
        c.get(&PARTITION_OVERWRITE_MODE)
            .and_then(ConfigValue::as_str),
        Some("DYNAMIC")
    );
    c.set("krishiv.sql.sources.partitionOverwriteMode", "STATIC")
        .unwrap();
    assert_eq!(
        c.get(&PARTITION_OVERWRITE_MODE)
            .and_then(ConfigValue::as_str),
        Some("STATIC")
    );
    let e = c
        .set("spark.sql.sources.partitionOverwriteMode", "SMART")
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::InvalidConfValueOutOfRangeOfOptions
    );
}

#[test]
fn spark_shuffle_partitions_maps_to_the_hint() {
    let mut c = Config::new();
    assert_eq!(c.set("spark.sql.shuffle.partitions", "64").unwrap(), None);
    assert_eq!(c.get(&SHUFFLE_PARTITIONS_HINT), Some(&ConfigValue::Int(64)));
}

/// Counts `WARN` events seen by a thread-local subscriber.
struct WarnCounter(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl tracing::Subscriber for WarnCounter {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn unknown_spark_key_logs_exactly_one_warning_per_key() {
    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut c = Config::new();
    tracing::subscriber::with_default(WarnCounter(std::sync::Arc::clone(&count)), || {
        // Mapped keys do not warn.
        c.set("spark.sql.ansi.enabled", "true").unwrap();
        assert!(c.set("spark.unknown.a", "1").unwrap().is_some());
        // Setting the same key again does not warn again.
        assert_eq!(c.set("spark.unknown.a", "2").unwrap(), None);
        assert!(c.set("spark.unknown.b", "1").unwrap().is_some());
    });
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(c.get_unregistered("spark.unknown.a"), Some("2"));
}

#[test]
fn the_lookup_index_is_sorted_and_complete() {
    use super::registry::{INDEX, REGISTRY};
    assert!(
        INDEX
            .windows(2)
            .all(|w| (w[0].0.len(), w[0].0) < (w[1].0.len(), w[1].0)),
        "INDEX must be strictly sorted by (length, name)"
    );
    let mut want: Vec<(&str, &str)> = REGISTRY
        .iter()
        .flat_map(|e| std::iter::once((e.key, e.key)).chain(e.spark_alias.map(|a| (a, e.key))))
        .collect();
    want.sort_unstable_by_key(|(n, _)| (n.len(), *n));
    let got: Vec<(&str, &str)> = INDEX.iter().map(|(n, e)| (*n, e.key)).collect();
    assert_eq!(got, want, "INDEX must hold exactly every key and alias");
}

#[test]
fn positive_ints_reject_zero_and_negatives() {
    for key in [
        "spark.sql.files.minPartitionNum",
        "spark.sql.files.maxPartitionNum",
        "spark.sql.leafNodeDefaultParallelism",
        "spark.sql.sources.bucketing.maxBuckets",
    ] {
        let mut c = Config::new();
        for bad in ["0", "-3", "x"] {
            let e = c.set(key, bad).unwrap_err();
            let class = if bad == "x" {
                crate::error::ErrorClass::InvalidConfValueTypeMismatch
            } else {
                crate::error::ErrorClass::InvalidConfValueRequirement
            };
            assert_eq!(e.error_class(), class, "{key}={bad}");
        }
        assert!(c.set(key, "4").is_ok());
    }
    assert_eq!(ValueType::PositiveInt.to_string(), "positive int");
}

#[test]
fn unset_restores_defaults() {
    let mut c = Config::new();
    c.set("spark.sql.ansi.enabled", "false").unwrap();
    c.set("my.app.flag", "1").unwrap();
    c.unset("krishiv.sql.ansi.enabled");
    c.unset("my.app.flag");
    c.unset("never.set");
    assert_eq!(c, Config::new());
}

#[test]
fn io_blocking_threads_parses_and_defaults() {
    let mut c = Config::new();
    let get = |c: &Config| c.get(&IO_BLOCKING_THREADS).and_then(ConfigValue::as_int);
    assert_eq!(get(&c), Some(8));
    c.set("krishiv.io.blockingThreads", "3").unwrap();
    assert_eq!(get(&c), Some(3));
    for bad in ["0", "-1", "two", "1.5"] {
        let e = c.set("krishiv.io.blockingThreads", bad).unwrap_err();
        assert!(
            e.to_string().contains("krishiv.io.blockingThreads"),
            "{bad}: {e}"
        );
    }
    assert_eq!(get(&c), Some(3), "a rejected value leaves the setting");
}

#[test]
fn release_at_query_end_defaults_on_and_parses() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&MEMORY_RELEASE_AT_QUERY_END)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.memory.releaseAtQueryEnd", "false").unwrap();
    assert_eq!(get(&c), Some(false));
    let e = c
        .set("krishiv.memory.releaseAtQueryEnd", "sometimes")
        .unwrap_err();
    assert!(
        e.to_string().contains("krishiv.memory.releaseAtQueryEnd"),
        "{e}"
    );
    assert_eq!(get(&c), Some(false), "a rejected value leaves the setting");
}

#[test]
fn agent_gate_defaults_to_one_gib_and_parses_sizes() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&AGENT_GATE_BYTES).and_then(ConfigValue::as_size),
        Some(1 << 30)
    );
    c.set("krishiv.agent.gateBytes", "256m").unwrap();
    assert_eq!(
        c.get(&AGENT_GATE_BYTES).and_then(ConfigValue::as_size),
        Some(256 << 20)
    );
    c.set("krishiv.agent.gateBytes", "0").unwrap();
    assert_eq!(
        c.get(&AGENT_GATE_BYTES).and_then(ConfigValue::as_size),
        Some(0)
    );
    assert!(c.set("krishiv.agent.gateBytes", "lots").is_err());
}

#[test]
fn join_enumerator_entries_default_and_parse() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&JOIN_ENUMERATOR).and_then(ConfigValue::as_str),
        Some("dpsub")
    );
    assert_eq!(
        c.get(&JOIN_DP_LIMIT).and_then(ConfigValue::as_int),
        Some(10)
    );
    c.set("krishiv.optimizer.joinEnumerator", "Greedy").unwrap();
    assert_eq!(
        c.get(&JOIN_ENUMERATOR).and_then(ConfigValue::as_str),
        Some("greedy")
    );
    c.set("krishiv.optimizer.joinDpLimit", "12").unwrap();
    assert_eq!(
        c.get(&JOIN_DP_LIMIT).and_then(ConfigValue::as_int),
        Some(12)
    );
    assert!(c.set("krishiv.optimizer.joinEnumerator", "dphyp").is_err());
    assert!(c.set("krishiv.optimizer.joinDpLimit", "0").is_err());
}

#[test]
fn the_w1_rule_keys_default_on_and_are_user_settable() {
    let mut c = Config::new();
    for (key, entry) in [
        ("krishiv.optimizer.subqueryAsWindow", &SUBQUERY_AS_WINDOW),
        (
            "krishiv.optimizer.shareRepeatedSubtrees",
            &SHARE_REPEATED_SUBTREES,
        ),
    ] {
        assert_eq!(c.get(entry).and_then(ConfigValue::as_bool), Some(true));
        c.set(key, "false").unwrap();
        assert_eq!(c.get(entry).and_then(ConfigValue::as_bool), Some(false));
    }
}

mod asof_join;
mod catalog_delegation;
mod connect;
mod delta;
mod derived_keys;
mod iceberg;
mod optimizer_sharing;

#[test]
fn semi_anti_join_order_defaults_on_and_is_user_settable() {
    let mut c = Config::new();
    let key = "krishiv.optimizer.semiAntiJoinOrder";
    assert_eq!(
        c.get(&SEMI_ANTI_JOIN_ORDER).and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(SEMI_ANTI_JOIN_ORDER.settable_by, SettableBy::User);
    c.set(key, "false").unwrap();
    assert_eq!(
        c.get(&SEMI_ANTI_JOIN_ORDER).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(c.set(key, "sometimes").is_err());
}

#[test]
fn exec_join_direct_index_defaults_on_and_is_user_settable() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&EXEC_JOIN_DIRECT_INDEX)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(EXEC_JOIN_DIRECT_INDEX.settable_by, SettableBy::User);
    c.set("krishiv.exec.join.directIndex", "false").unwrap();
    assert_eq!(
        c.get(&EXEC_JOIN_DIRECT_INDEX)
            .and_then(ConfigValue::as_bool),
        Some(false)
    );
}

#[test]
fn preserved_side_semi_join_defaults_on_and_is_user_settable() {
    let mut c = Config::new();
    let key = "krishiv.optimizer.preservedSideSemiJoin";
    assert_eq!(
        c.get(&PRESERVED_SIDE_SEMI_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(PRESERVED_SIDE_SEMI_JOIN.settable_by, SettableBy::User);
    c.set(key, "false").unwrap();
    assert_eq!(
        c.get(&PRESERVED_SIDE_SEMI_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(false)
    );
}

#[test]
fn eager_aggregation_defaults_on_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&EAGER_AGGREGATION).and_then(ConfigValue::as_bool),
        Some(true)
    );
    c.set("krishiv.optimizer.eagerAggregation", "false")
        .unwrap();
    assert_eq!(
        c.get(&EAGER_AGGREGATION).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(
        c.set("krishiv.optimizer.eagerAggregation", "maybe")
            .is_err()
    );
}

#[test]
fn pre_aggregate_expand_defaults_on_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&PRE_AGGREGATE_EXPAND).and_then(ConfigValue::as_bool),
        Some(true)
    );
    c.set("krishiv.optimizer.preAggregateExpand", "false")
        .unwrap();
    assert_eq!(
        c.get(&PRE_AGGREGATE_EXPAND).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(
        c.set("krishiv.optimizer.preAggregateExpand", "maybe")
            .is_err()
    );
}

#[test]
fn share_cte_instances_defaults_on_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&SHARE_CTE_INSTANCES).and_then(ConfigValue::as_bool),
        Some(true)
    );
    c.set("krishiv.sql.optimizer.shareCteInstances", "false")
        .unwrap();
    assert_eq!(
        c.get(&SHARE_CTE_INSTANCES).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(
        c.set("krishiv.sql.optimizer.shareCteInstances", "maybe")
            .is_err()
    );
}

#[test]
fn cte_recursion_limits_default_and_alias() {
    use super::registry::{CTE_RECURSION_LEVEL_LIMIT, CTE_RECURSION_ROW_LIMIT};
    let mut c = Config::new();
    assert_eq!(
        c.get(&CTE_RECURSION_LEVEL_LIMIT),
        Some(&ConfigValue::Int(100))
    );
    assert_eq!(
        c.get(&CTE_RECURSION_ROW_LIMIT),
        Some(&ConfigValue::Int(1_000_000))
    );
    assert_eq!(c.set("spark.sql.cteRecursionRowLimit", "-1").unwrap(), None);
    assert_eq!(c.get(&CTE_RECURSION_ROW_LIMIT), Some(&ConfigValue::Int(-1)));
    assert!(c.set("krishiv.sql.cteRecursionLevelLimit", "many").is_err());
}

#[test]
fn time_parser_policy_parses_and_defaults() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&LEGACY_TIME_PARSER_POLICY)
            .and_then(ConfigValue::as_str),
        Some("EXCEPTION")
    );
    c.set("spark.sql.legacy.timeParserPolicy", "legacy")
        .unwrap();
    assert_eq!(
        c.get(&LEGACY_TIME_PARSER_POLICY)
            .and_then(ConfigValue::as_str),
        Some("LEGACY")
    );
    assert!(c.set("spark.sql.legacy.timeParserPolicy", "NEW").is_err());
    // The canonical key sets it too.
    let mut c = Config::new();
    c.set("krishiv.sql.legacy.timeParserPolicy", "LEGACY")
        .unwrap();
    assert_eq!(
        c.get(&LEGACY_TIME_PARSER_POLICY)
            .and_then(ConfigValue::as_str),
        Some("LEGACY")
    );
}

#[test]
fn result_cache_entries_parse_and_default() {
    use super::registry::{RESULT_CACHE_ENABLED, RESULT_CACHE_MAX_BYTES, RESULT_CACHE_TTL};
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&RESULT_CACHE_ENABLED).and_then(ConfigValue::as_bool),
            c.get(&RESULT_CACHE_TTL).and_then(ConfigValue::as_duration),
            c.get(&RESULT_CACHE_MAX_BYTES)
                .and_then(ConfigValue::as_size),
        )
    };
    // Off by default, a day, 64 MiB.
    assert_eq!(
        get(&c),
        (
            Some(false),
            Some(std::time::Duration::from_secs(24 * 60 * 60)),
            Some(64 << 20)
        )
    );
    c.set("krishiv.resultCache.enabled", "true").unwrap();
    c.set("krishiv.resultCache.ttl", "30m").unwrap();
    c.set("krishiv.resultCache.maxBytes", "1g").unwrap();
    assert_eq!(
        get(&c),
        (
            Some(true),
            Some(std::time::Duration::from_secs(1800)),
            Some(1 << 30)
        )
    );
    c.set("krishiv.resultCache.ttl", "0s").unwrap();
    assert_eq!(
        c.get(&RESULT_CACHE_TTL).and_then(ConfigValue::as_duration),
        Some(std::time::Duration::ZERO)
    );
    assert!(c.set("krishiv.resultCache.enabled", "maybe").is_err());
    assert!(c.set("krishiv.resultCache.maxBytes", "lots").is_err());
}

#[test]
fn deterministic_order_is_off_by_default_and_parses() {
    use super::registry::DETERMINISTIC_ORDER;
    let mut c = Config::new();
    assert_eq!(
        c.get(&DETERMINISTIC_ORDER).and_then(ConfigValue::as_bool),
        Some(false)
    );
    c.set("krishiv.deterministicOrder", "true").unwrap();
    assert_eq!(
        c.get(&DETERMINISTIC_ORDER).and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert!(c.set("krishiv.deterministicOrder", "sometimes").is_err());
}

#[test]
fn settable_by_agrees_with_scope() {
    for e in REGISTRY {
        // Cluster scope is fixed at startup; nothing else is.
        assert_eq!(
            e.scope == Scope::Cluster,
            e.settable_by == SettableBy::Startup,
            "{}: scope {:?} but settable_by {:?}",
            e.key,
            e.scope,
            e.settable_by
        );
    }
}

#[test]
fn settable_by_is_set_for_the_limits_a_user_must_not_raise() {
    for key in [
        "krishiv.memory.limit",
        "krishiv.spill.dir",
        "krishiv.io.cache.path",
        // One cap for the runtime's one shared store (design P2-E1 R6).
        "krishiv.resultCache.maxBytes",
        // What bounds a role stays startup-only: `SetConfigDefaults` cannot widen it (P3-T066 §5.5).
        "krishiv.io.local.allowedRoots",
        "krishiv.io.objectStore.allowedPrefixes",
    ] {
        assert_eq!(
            lookup(key).map(|e| e.settable_by),
            Some(SettableBy::Startup),
            "{key}"
        );
    }
    for key in ["krishiv.cache.maxBytes", "krishiv.experimental.ivm"] {
        assert_eq!(
            lookup(key).map(|e| e.settable_by),
            Some(SettableBy::Admin),
            "{key}"
        );
    }
    for key in ["krishiv.sql.ansi.enabled", "krishiv.sql.session.timeZone"] {
        assert_eq!(
            lookup(key).map(|e| e.settable_by),
            Some(SettableBy::User),
            "{key}"
        );
    }
    // Layers are ordered narrowest (startup) to widest (user).
    assert!(SettableBy::Startup < SettableBy::Admin && SettableBy::Admin < SettableBy::User);
}

#[test]
fn plan_round_trip_is_off_by_default_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&EXEC_DEBUG_PLAN_ROUND_TRIP),
        Some(&ConfigValue::Bool(false))
    );
    c.set("krishiv.exec.debug.planRoundTrip", "true").unwrap();
    assert_eq!(
        c.get(&EXEC_DEBUG_PLAN_ROUND_TRIP),
        Some(&ConfigValue::Bool(true))
    );
    assert!(
        c.set("krishiv.exec.debug.planRoundTrip", "sometimes")
            .is_err()
    );
}

#[test]
fn python_udf_entries_parse_and_default() {
    assert_eq!(
        ARROW_MAX_RECORDS_PER_BATCH.key,
        "krishiv.sql.execution.arrow.maxRecordsPerBatch"
    );
    assert_eq!(
        PYTHON_UDF_ARROW_ENABLED.key,
        "krishiv.sql.execution.pythonUDF.arrow.enabled"
    );
    let mut c = Config::new();
    assert_eq!(
        c.get(&ARROW_MAX_RECORDS_PER_BATCH)
            .and_then(ConfigValue::as_int),
        Some(10_000)
    );
    assert_eq!(
        c.get(&PYTHON_UDF_ARROW_ENABLED)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(
        c.get(&PYTHON_UDF_THREADS).and_then(ConfigValue::as_int),
        Some(0)
    );
    c.set("spark.sql.execution.arrow.maxRecordsPerBatch", "-1")
        .unwrap();
    c.set("spark.sql.execution.pythonUDF.arrow.enabled", "false")
        .unwrap();
    c.set("krishiv.python.udf.threads", "8").unwrap();
    assert_eq!(
        c.get(&ARROW_MAX_RECORDS_PER_BATCH)
            .and_then(ConfigValue::as_int),
        Some(-1)
    );
    assert_eq!(
        c.get(&PYTHON_UDF_ARROW_ENABLED)
            .and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert_eq!(
        c.get(&PYTHON_UDF_THREADS).and_then(ConfigValue::as_int),
        Some(8)
    );
    assert!(c.set("krishiv.python.udf.threads", "many").is_err());
}

#[test]
fn engine_runtime_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&SESSION_MEMORY_LIMIT), None);
    assert_eq!(
        c.get(&SYSTEM_QUERIES_CAPACITY)
            .and_then(ConfigValue::as_int),
        Some(10_000)
    );
    c.set("krishiv.session.memoryLimit", "48m").unwrap();
    c.set("krishiv.system.queries.capacity", "50").unwrap();
    assert_eq!(
        c.get(&SESSION_MEMORY_LIMIT).and_then(ConfigValue::as_size),
        Some(48 << 20)
    );
    assert_eq!(
        c.get(&SYSTEM_QUERIES_CAPACITY)
            .and_then(ConfigValue::as_int),
        Some(50)
    );
    assert!(c.set("krishiv.session.memoryLimit", "lots").is_err());
    assert!(c.set("krishiv.system.queries.capacity", "0").is_err());
    assert_eq!(SESSION_MEMORY_LIMIT.scope, Scope::Session);
    assert_eq!(SYSTEM_QUERIES_CAPACITY.scope, Scope::Cluster);
}

#[test]
fn binary_output_style_parses_and_has_no_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&BINARY_OUTPUT_STYLE), None);
    c.set("spark.sql.binaryOutputStyle", "hex_discrete")
        .unwrap();
    assert_eq!(
        c.get(&BINARY_OUTPUT_STYLE).and_then(ConfigValue::as_str),
        Some("HEX_DISCRETE")
    );
    c.set("spark.sql.binaryOutputStyle", "utf-8").unwrap();
    assert_eq!(
        c.get(&BINARY_OUTPUT_STYLE).and_then(ConfigValue::as_str),
        Some("UTF-8")
    );
    assert!(c.set("spark.sql.binaryOutputStyle", "ROT13").is_err());
    // The Krishiv key names the same entry.
    c.set("krishiv.sql.binaryOutputStyle", "Base64").unwrap();
    assert_eq!(
        c.get(&BINARY_OUTPUT_STYLE).and_then(ConfigValue::as_str),
        Some("BASE64")
    );
}

#[test]
fn the_dictionary_filter_is_on_by_default_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&IO_PARQUET_DICTIONARY_FILTER_ENABLED),
        Some(&ConfigValue::Bool(true))
    );
    c.set("krishiv.io.parquet.dictionaryFilter.enabled", "false")
        .unwrap();
    assert_eq!(
        c.get(&IO_PARQUET_DICTIONARY_FILTER_ENABLED),
        Some(&ConfigValue::Bool(false))
    );
    assert!(
        c.set("krishiv.io.parquet.dictionaryFilter.enabled", "maybe")
            .is_err()
    );
}

#[test]
fn ui_enabled_defaults_on_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&UI_ENABLED).and_then(ConfigValue::as_bool),
        Some(true)
    );
    c.set("krishiv.ui.enabled", "false").unwrap();
    assert_eq!(
        c.get(&UI_ENABLED).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(c.set("krishiv.ui.enabled", "maybe").is_err());
    assert_eq!(UI_ENABLED.scope, Scope::Cluster);
}

#[test]
fn system_query_text_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&SYSTEM_QUERY_TEXT_MAX_BYTES)
            .and_then(ConfigValue::as_int),
        Some(4096)
    );
    assert_eq!(
        c.get(&SYSTEM_QUERY_TEXT_LITERALS)
            .and_then(ConfigValue::as_str),
        Some("keep")
    );
    c.set("krishiv.system.queryText.maxBytes", "64").unwrap();
    c.set("krishiv.system.queryText.literals", "mask").unwrap();
    assert_eq!(
        c.get(&SYSTEM_QUERY_TEXT_MAX_BYTES)
            .and_then(ConfigValue::as_int),
        Some(64)
    );
    assert!(c.set("krishiv.system.queryText.maxBytes", "0").is_err());
    assert!(c.set("krishiv.system.queryText.literals", "hide").is_err());
    assert_eq!(SYSTEM_QUERY_TEXT_MAX_BYTES.scope, Scope::Session);
}

#[test]
fn build_side_projection_defaults_on_and_parses_booleans() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_JOIN_BUILD_PROJECTION)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.join.buildProjection", "false").unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(
        c.set("krishiv.exec.join.buildProjection", "sometimes")
            .is_err()
    );
}

#[test]
fn direct_agg_keys_default_on_and_parse_booleans() {
    let mut c = Config::new();
    let get = |c: &Config| c.get(&EXEC_AGG_DIRECT_KEYS).and_then(ConfigValue::as_bool);
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.agg.directKeys", "false").unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(c.set("krishiv.exec.agg.directKeys", "sometimes").is_err());
}

#[test]
fn distinct_count_at_merge_defaults_and_parses_booleans() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_AGG_DISTINCT_COUNT_AT_MERGE)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.agg.distinctCountAtMerge", "false")
        .unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(
        c.set("krishiv.exec.agg.distinctCountAtMerge", "sometimes")
            .is_err()
    );
}

#[test]
fn join_idle_spill_after_parses_and_defaults() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_JOIN_IDLE_SPILL_AFTER)
            .and_then(ConfigValue::as_duration)
    };
    assert_eq!(get(&c), Some(Duration::from_secs(1)));
    c.set("krishiv.exec.join.idleSpillAfter", "250ms").unwrap();
    assert_eq!(get(&c), Some(Duration::from_millis(250)));
    c.set("krishiv.exec.join.idleSpillAfter", "0s").unwrap();
    assert_eq!(get(&c), Some(Duration::ZERO));
    assert!(c.set("krishiv.exec.join.idleSpillAfter", "soon").is_err());
}

#[test]
fn fuse_probe_select_defaults_on_and_parses() {
    let mut config = Config::new();
    assert_eq!(
        config.get(&EXEC_JOIN_FUSE_PROBE_SELECT),
        Some(&ConfigValue::Bool(true))
    );
    assert!(
        config
            .set("krishiv.exec.join.fuseProbeSelect", "maybe")
            .is_err()
    );
    config
        .set("krishiv.exec.join.fuseProbeSelect", "false")
        .unwrap();
    assert_eq!(
        config.get(&EXEC_JOIN_FUSE_PROBE_SELECT),
        Some(&ConfigValue::Bool(false))
    );
}

#[test]
fn late_payload_join_defaults_on_and_parses() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&LATE_PAYLOAD_JOIN).and_then(ConfigValue::as_bool),
        Some(true)
    );
    c.set("krishiv.optimizer.latePayloadJoin", "false").unwrap();
    assert_eq!(
        c.get(&LATE_PAYLOAD_JOIN).and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(c.set("krishiv.optimizer.latePayloadJoin", "maybe").is_err());
}

mod flight_sql;
mod payload_above;

#[test]
fn history_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&HISTORY_PATH), None);
    assert_eq!(
        c.get(&HISTORY_MAX_BYTES).and_then(ConfigValue::as_size),
        Some(256 << 20)
    );
    c.set("krishiv.history.maxBytes", "50m").unwrap();
    c.set("krishiv.history.path", "/var/lib/krishiv/history")
        .unwrap();
    assert_eq!(
        c.get(&HISTORY_MAX_BYTES).and_then(ConfigValue::as_size),
        Some(50 << 20)
    );
    assert!(c.set("krishiv.history.maxBytes", "lots").is_err());
    assert_eq!(
        c.get(&HISTORY_LITERALS)
            .and_then(|v| v.as_str().map(str::to_owned))
            .as_deref(),
        Some("mask")
    );
    c.set("krishiv.history.literals", "keep").unwrap();
    assert!(c.set("krishiv.history.literals", "some").is_err());
    assert_eq!(HISTORY_PATH.scope, Scope::Cluster);
}

#[test]
fn python_worker_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&UDF_SANDBOX)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
            c.get(&PYTHON_WORKER_EXECUTABLES)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned),
            c.get(&PYTHON_WORKER_IDLE_TIMEOUT)
                .and_then(ConfigValue::as_duration),
            c.get(&PYTHON_WORKER_MAX_PER_SESSION)
                .and_then(ConfigValue::as_int),
            c.get(&PYTHON_WORKER_MAX_TOTAL)
                .and_then(ConfigValue::as_int),
            c.get(&PYTHON_WORKER_MEMORY_LIMIT)
                .and_then(ConfigValue::as_size),
            c.get(&PYTHON_WORKER_ALLOW_FORK)
                .and_then(ConfigValue::as_bool),
        )
    };
    assert_eq!(
        get(&c),
        (
            Some("on".into()),
            Some("python3".into()),
            Some(std::time::Duration::from_secs(60)),
            Some(8),
            Some(64),
            Some(1 << 30),
            Some(false)
        )
    );
    c.set("krishiv.udf.sandbox", "OFF").unwrap();
    c.set(
        "krishiv.python.worker.executables",
        "/opt/py311/bin/python3, /opt/py314/bin/python3",
    )
    .unwrap();
    c.set("krishiv.python.worker.idleTimeout", "5min").unwrap();
    c.set("krishiv.python.worker.maxPerSession", "2").unwrap();
    c.set("krishiv.python.worker.maxTotal", "16").unwrap();
    c.set("krishiv.python.worker.memoryLimit", "4g").unwrap();
    c.set("krishiv.python.worker.sandbox.allowFork", "true")
        .unwrap();
    assert_eq!(
        get(&c),
        (
            Some("off".into()),
            Some("/opt/py311/bin/python3, /opt/py314/bin/python3".into()),
            Some(std::time::Duration::from_secs(300)),
            Some(2),
            Some(16),
            Some(4 << 30),
            Some(true)
        )
    );
    assert!(c.set("krishiv.udf.sandbox", "maybe").is_err());
    assert!(c.set("krishiv.python.worker.maxPerSession", "0").is_err());
    assert!(c.set("krishiv.python.worker.memoryLimit", "lots").is_err());
}

#[test]
fn python_worker_tenant_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&PYTHON_WORKER_MAX_PER_TENANT)
            .and_then(ConfigValue::as_int),
        Some(32)
    );
    assert_eq!(c.get(&PYTHON_WORKER_TENANT_MEMORY_LIMIT), None);
    c.set("krishiv.python.worker.maxPerTenant", "4").unwrap();
    c.set("krishiv.python.worker.tenantMemoryLimit", "512m")
        .unwrap();
    assert_eq!(
        c.get(&PYTHON_WORKER_MAX_PER_TENANT)
            .and_then(ConfigValue::as_int),
        Some(4)
    );
    assert_eq!(
        c.get(&PYTHON_WORKER_TENANT_MEMORY_LIMIT)
            .and_then(ConfigValue::as_size),
        Some(512 << 20)
    );
    assert!(c.set("krishiv.python.worker.maxPerTenant", "0").is_err());
    assert!(
        c.set("krishiv.python.worker.tenantMemoryLimit", "lots")
            .is_err()
    );
    assert_eq!(
        PYTHON_WORKER_MAX_PER_TENANT.settable_by,
        SettableBy::Startup
    );
}

#[test]
fn access_provider_is_unset_and_startup_only() {
    let mut c = Config::new();
    assert_eq!(c.get(&ACCESS_PROVIDER), None);
    assert_eq!(ACCESS_PROVIDER.scope, Scope::Cluster);
    assert_eq!(ACCESS_PROVIDER.settable_by, SettableBy::Startup);
    c.set("krishiv.access.provider", "grants").unwrap();
    assert_eq!(
        c.get(&ACCESS_PROVIDER).and_then(ConfigValue::as_str),
        Some("grants")
    );
}

#[test]
fn path_confinement_entries_default_to_empty_and_are_startup_only() {
    let mut c = Config::new();
    for entry in [&IO_LOCAL_ALLOWED_ROOTS, &IO_OBJECT_STORE_ALLOWED_PREFIXES] {
        assert_eq!(c.get(entry), None, "{}", entry.key);
        assert_eq!(entry.scope, Scope::Cluster, "{}", entry.key);
        assert_eq!(entry.settable_by, SettableBy::Startup, "{}", entry.key);
    }
    c.set(
        "krishiv.io.objectStore.allowedPrefixes",
        "s3://lake/data, gs://shared",
    )
    .unwrap();
    assert_eq!(
        c.get(&IO_OBJECT_STORE_ALLOWED_PREFIXES)
            .and_then(ConfigValue::as_str),
        Some("s3://lake/data, gs://shared")
    );
}

#[test]
fn egress_entries_are_startup_only_and_parse() {
    let mut c = Config::new();
    for entry in [
        &IO_EGRESS_PRIVATE_ADDRESSES,
        &IO_EGRESS_ALLOWED_CIDRS,
        &IO_EGRESS_PROXY,
    ] {
        assert_eq!(c.get(entry), None, "{}", entry.key);
        assert_eq!(entry.scope, Scope::Cluster, "{}", entry.key);
        assert_eq!(entry.settable_by, SettableBy::Startup, "{}", entry.key);
    }
    // `deny` keeps certificate verification on, embedded too (review #803 n1).
    assert!(
        IO_EGRESS_PRIVATE_ADDRESSES
            .doc
            .contains("certificate verification stays on"),
        "{}",
        IO_EGRESS_PRIVATE_ADDRESSES.doc
    );
    c.set("krishiv.io.egress.privateAddresses", "deny").unwrap();
    assert!(
        c.set("krishiv.io.egress.privateAddresses", "maybe")
            .is_err()
    );
    c.set("krishiv.io.egress.allowedCidrs", "10.0.0.0/8")
        .unwrap();
    assert_eq!(
        c.get(&IO_EGRESS_ALLOWED_CIDRS)
            .and_then(ConfigValue::as_str),
        Some("10.0.0.0/8")
    );
}

#[test]
fn connect_max_plan_depth_defaults_and_rejects_non_positive() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&CONNECT_MAX_PLAN_DEPTH).and_then(ConfigValue::as_int),
        Some(1024)
    );
    c.set("krishiv.connect.maxPlanDepth", "2048").unwrap();
    assert_eq!(
        c.get(&CONNECT_MAX_PLAN_DEPTH).and_then(ConfigValue::as_int),
        Some(2048)
    );
    assert!(c.set("krishiv.connect.maxPlanDepth", "0").is_err());
    assert!(c.set("krishiv.connect.maxPlanDepth", "abc").is_err());
}

#[test]
fn server_entries_parse_default_and_take_sparks_names() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&CONNECT_PORT).and_then(ConfigValue::as_int),
        Some(15002)
    );
    assert_eq!(
        c.get(&CONNECT_ADDRESS).and_then(ConfigValue::as_str),
        Some("127.0.0.1")
    );
    assert_eq!(
        c.get(&CONNECT_MAX_INBOUND_MESSAGE_SIZE)
            .and_then(ConfigValue::as_size),
        Some(128 << 20)
    );
    assert_eq!(
        c.get(&CONNECT_SESSION_IDLE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(3600))
    );
    assert_eq!(
        c.get(&SERVER_SHUTDOWN_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(30))
    );
    c.set("spark.connect.grpc.binding.port", "16000").unwrap();
    c.set("spark.connect.session.manager.maintenanceInterval", "5s")
        .unwrap();
    // Spark's timeConf(MILLISECONDS): a bare number is milliseconds.
    let mut ms = Config::new();
    ms.set("spark.connect.session.manager.maintenanceInterval", "30000")
        .unwrap();
    assert_eq!(
        ms.get(&CONNECT_SESSION_MAINTENANCE_INTERVAL)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(30))
    );
    // keepAlive.* is timeConf(SECONDS) in Spark 4.3.0: a bare number is seconds.
    ms.set("spark.connect.grpc.keepAlive.time", "45").unwrap();
    assert_eq!(
        ms.get(&CONNECT_KEEPALIVE_TIME)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(45))
    );
    c.set("krishiv.connect.maxSessions", "7").unwrap();
    assert_eq!(
        c.get(&CONNECT_PORT).and_then(ConfigValue::as_int),
        Some(16000)
    );
    assert_eq!(
        c.get(&CONNECT_SESSION_MAINTENANCE_INTERVAL)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(5))
    );
    assert_eq!(
        c.get(&CONNECT_MAX_SESSIONS).and_then(ConfigValue::as_int),
        Some(7)
    );
    assert!(c.set("krishiv.connect.maxSessions", "0").is_err());
    assert!(c.set("krishiv.connect.port", "-1").is_err());
    assert_eq!(
        Config::new()
            .get(&CONNECT_MAX_OPERATIONS_PER_SESSION)
            .and_then(ConfigValue::as_int),
        Some(100)
    );
    assert_eq!(
        Config::new()
            .get(&CONNECT_EXECUTE_AHEAD_BYTES)
            .and_then(ConfigValue::as_size),
        Some(64 << 20)
    );
    c.set("krishiv.connect.maxOperationsPerSession", "3")
        .unwrap();
    c.set("krishiv.connect.execute.aheadBytes", "1m").unwrap();
    assert_eq!(
        c.get(&CONNECT_MAX_OPERATIONS_PER_SESSION)
            .and_then(ConfigValue::as_int),
        Some(3)
    );
    assert_eq!(
        c.get(&CONNECT_EXECUTE_AHEAD_BYTES)
            .and_then(ConfigValue::as_size),
        Some(1 << 20)
    );
    assert!(
        c.set("krishiv.connect.maxOperationsPerSession", "0")
            .is_err()
    );
    assert_eq!(
        CONNECT_MAX_OPERATIONS_PER_SESSION.settable_by,
        SettableBy::Startup
    );
    assert_eq!(CONNECT_PORT.settable_by, SettableBy::Startup);
}

/// P3-T020b: one catalog request is bounded, 30 s by default, fixed at startup.
#[test]
fn the_catalog_request_timeout_defaults_parses_and_rejects() {
    use std::time::Duration;
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&CATALOG_REQUEST_TIMEOUT)
            .and_then(ConfigValue::as_duration)
    };
    assert_eq!(get(&c), Some(Duration::from_secs(30)));
    c.set("krishiv.catalog.requestTimeout", "5s").unwrap();
    assert_eq!(get(&c), Some(Duration::from_secs(5)));
    assert!(c.set("krishiv.catalog.requestTimeout", "soon").is_err());
    assert_eq!(CATALOG_REQUEST_TIMEOUT.scope, Scope::Cluster);
    assert_eq!(CATALOG_REQUEST_TIMEOUT.settable_by, SettableBy::Startup);
}

#[test]
fn union_output_partitioning_is_a_spark_alias() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&UNION_OUTPUT_PARTITIONING),
        Some(&ConfigValue::Bool(true))
    );
    assert_eq!(
        lookup("spark.sql.unionOutputPartitioning").map(|e| e.key),
        Some("krishiv.sql.unionOutputPartitioning")
    );
    c.set("spark.sql.unionOutputPartitioning", "false").unwrap();
    assert_eq!(
        c.get(&UNION_OUTPUT_PARTITIONING),
        Some(&ConfigValue::Bool(false))
    );
    assert!(c.set("spark.sql.unionOutputPartitioning", "maybe").is_err());
}

#[test]
fn arrow_validate_schema_defaults_off_and_takes_spark_s_key() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&ARROW_PYSPARK_VALIDATE_SCHEMA)
            .and_then(ConfigValue::as_bool),
        Some(false)
    );
    c.set(
        "spark.sql.execution.arrow.pyspark.validateSchema.enabled",
        "true",
    )
    .unwrap();
    assert_eq!(
        c.get(&ARROW_PYSPARK_VALIDATE_SCHEMA)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    // A Python runner reads it by its canonical key.
    assert!(c.explicit_registered().contains(&(
        "krishiv.sql.execution.arrow.pyspark.validateSchema.enabled",
        "true".to_owned()
    )));
    assert!(
        c.set(
            "spark.sql.execution.arrow.pyspark.validateSchema.enabled",
            "maybe"
        )
        .is_err()
    );
}

/// Polars item 2, J1: the driver's input coalescing is on by default and
/// takes a boolean.
#[test]
fn exec_coalesce_input_defaults_on_and_parses() {
    let mut c = Config::new();
    let get = |c: &Config| c.get(&EXEC_COALESCE_INPUT).and_then(ConfigValue::as_bool);
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.coalesceInput", "false").unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(c.set("krishiv.exec.coalesceInput", "sometimes").is_err());
    assert_eq!(EXEC_COALESCE_INPUT.scope, Scope::Session);
}

/// The dataflow pipeline scheduler is on by default and takes a boolean.
#[test]
fn exec_dataflow_scheduling_defaults_on_and_parses() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_DATAFLOW_SCHEDULING)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.dataflowScheduling", "false").unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(c.set("krishiv.exec.dataflowScheduling", "often").is_err());
    assert_eq!(EXEC_DATAFLOW_SCHEDULING.scope, Scope::Session);
}

#[test]
fn scan_instance_projection_defaults_on_and_parses_booleans() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&EXEC_SCAN_INSTANCE_PROJECTION)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(true));
    c.set("krishiv.exec.scan.instanceProjection", "false")
        .unwrap();
    assert_eq!(get(&c), Some(false));
    assert!(
        c.set("krishiv.exec.scan.instanceProjection", "sometimes")
            .is_err()
    );
}

/// Design P3-T066 §5.5: a key that names a credential holds a secret reference (ADR 0038), never
/// the secret, so `GetConfig` can show its value. A key whose last segment ends in one of these
/// words is refused unless it is listed here with the reason it holds no secret.
#[test]
fn a_key_named_like_a_credential_is_on_the_allow_list() {
    const WORDS: [&str; 5] = ["password", "secret", "token", "credential", "key"];
    const ALLOWED: &[(&str, &str)] = &[
        (
            "krishiv.access.external.token",
            "a secret reference (`env:NAME` or `file:/path`); the server refuses a literal at startup",
        ),
        (
            "krishiv.write.idempotencyKey",
            "a caller-chosen job id that makes a retried write a no-op, not a credential",
        ),
    ];
    let mut found = Vec::new();
    for e in REGISTRY {
        let last = e
            .key
            .rsplit('.')
            .next()
            .unwrap_or(e.key)
            .to_ascii_lowercase();
        if WORDS.iter().any(|w| last.ends_with(w)) && !ALLOWED.iter().any(|(k, _)| *k == e.key) {
            found.push(e.key);
        }
    }
    assert!(
        found.is_empty(),
        "keys named like a credential that are not on the allow list: {found:?}"
    );
}

/// A registered value keeps the text it was set to (Spark's `setConfString` stores the string it validated), while
/// its typed value is parsed; unset and reset drop or restore the text with the value.
#[test]
fn a_registered_value_keeps_the_text_it_was_set_to() {
    let mut c = Config::new();
    c.set("spark.sql.repl.eagerEval.enabled", " TRUE ").unwrap();
    assert_eq!(
        c.get(&REPL_EAGER_EVAL_ENABLED),
        Some(&ConfigValue::Bool(true))
    );
    assert_eq!(c.text(&REPL_EAGER_EVAL_ENABLED).as_deref(), Some(" TRUE "));
    assert!(
        c.explicit_registered_as_set()
            .contains(&("krishiv.sql.repl.eagerEval.enabled", " TRUE ".to_owned()))
    );
    assert!(
        c.explicit_registered()
            .contains(&("krishiv.sql.repl.eagerEval.enabled", "true".to_owned()))
    );
    let baseline = c.clone();
    c.unset("krishiv.sql.repl.eagerEval.enabled");
    assert_eq!(c.text(&REPL_EAGER_EVAL_ENABLED).as_deref(), Some("false"));
    c.reset_key("spark.sql.repl.eagerEval.enabled", &baseline);
    assert_eq!(c.text(&REPL_EAGER_EVAL_ENABLED).as_deref(), Some(" TRUE "));
}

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
