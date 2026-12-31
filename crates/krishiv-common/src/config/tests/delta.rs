// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.delta.*` keys and the table-format commit retry bounds (kept out of `tests.rs`, which is at its size cap).

use super::*;

/// P3-T021: the Delta log pool and the catalog parse limits.
#[test]
fn delta_and_catalog_limit_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&DELTA_LOG_THREADS).and_then(ConfigValue::as_int),
            c.get(&CATALOG_MAX_METADATA_BYTES)
                .and_then(ConfigValue::as_size),
            c.get(&CATALOG_MAX_COLUMNS).and_then(ConfigValue::as_int),
            c.get(&CATALOG_MAX_PARTITIONS).and_then(ConfigValue::as_int),
        )
    };
    assert_eq!(
        get(&c),
        (Some(4), Some(256 << 20), Some(10_000), Some(100_000))
    );
    c.set("krishiv.delta.logThreads", "8").unwrap();
    c.set("krishiv.catalog.maxMetadataBytes", "1g").unwrap();
    c.set("krishiv.catalog.maxColumns", "50000").unwrap();
    c.set("krishiv.catalog.maxPartitions", "250000").unwrap();
    assert_eq!(
        get(&c),
        (Some(8), Some(1 << 30), Some(50_000), Some(250_000))
    );
    assert!(c.set("krishiv.delta.logThreads", "0").is_err());
    assert!(c.set("krishiv.catalog.maxColumns", "-1").is_err());
    assert!(c.set("krishiv.catalog.maxPartitions", "-1").is_err());
    assert!(c.set("krishiv.catalog.maxMetadataBytes", "lots").is_err());
    let cache = |c: &Config| {
        c.get(&ICEBERG_MANIFEST_CACHE_BYTES)
            .and_then(ConfigValue::as_size)
    };
    assert_eq!(cache(&c), Some(64 << 20));
    c.set("krishiv.iceberg.manifestCache.bytes", "0").unwrap();
    assert_eq!(cache(&c), Some(0));
    c.set("krishiv.iceberg.manifestCache.bytes", "1g").unwrap();
    assert_eq!(cache(&c), Some(1 << 30));
    assert!(
        c.set("krishiv.iceberg.manifestCache.bytes", "lots")
            .is_err()
    );
    for e in [
        &DELTA_LOG_THREADS,
        &CATALOG_MAX_METADATA_BYTES,
        &CATALOG_MAX_COLUMNS,
        &CATALOG_MAX_PARTITIONS,
        &ICEBERG_MANIFEST_CACHE_BYTES,
    ] {
        assert_eq!(e.scope, Scope::Cluster, "{}", e.key);
    }
}

/// Writes to an Iceberg table opened by its path are off unless the cluster turns them on.
#[test]
fn iceberg_path_table_writes_are_off_by_default_and_set_by_the_cluster() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&ICEBERG_PATH_TABLES_WRITES)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), Some(false));
    c.set("krishiv.iceberg.pathTables.writes", "true").unwrap();
    assert_eq!(get(&c), Some(true));
    let e = c
        .set("krishiv.iceberg.pathTables.writes", "maybe")
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        crate::error::ErrorClass::KrishivInvalidConfigValue
    );
    assert_eq!(e.sql_state(), Some("22023"));
    assert_eq!(ICEBERG_PATH_TABLES_WRITES.scope, Scope::Cluster);
}

/// P3-T021 PR-37a: the bounds of the Delta commit loop, `maxCommitAttempts` under Spark's name
/// too.
#[test]
fn delta_commit_retry_entries_parse_and_default() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&DELTA_MAX_COMMIT_ATTEMPTS)
            .and_then(ConfigValue::as_int),
        Some(10_000_000)
    );
    assert_eq!(
        c.get(&WRITE_COMMIT_RETRY_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(std::time::Duration::from_secs(1800))
    );
    c.set("spark.databricks.delta.maxCommitAttempts", "3")
        .unwrap();
    assert_eq!(
        c.get(&DELTA_MAX_COMMIT_ATTEMPTS)
            .and_then(ConfigValue::as_int),
        Some(3)
    );
    c.set("krishiv.write.commitRetryTimeout", "90s").unwrap();
    assert_eq!(
        c.get(&WRITE_COMMIT_RETRY_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(std::time::Duration::from_secs(90))
    );
    assert!(c.set("krishiv.delta.maxCommitAttempts", "0").is_err());
}

/// The own commit path is off until a session asks for it.
#[test]
fn the_own_delta_commit_path_is_off_by_default() {
    let mut c = Config::new();
    let on = |c: &Config| c.get(&DELTA_OWN_COMMIT).and_then(ConfigValue::as_bool);
    assert_eq!(on(&c), Some(false));
    c.set("krishiv.experimental.delta.ownCommit", "true")
        .unwrap();
    assert_eq!(on(&c), Some(true));
    assert!(c.set("krishiv.experimental.delta.ownCommit", "2").is_err());
}

/// E34: the write idempotency key has no default and keeps the caller's text.
#[test]
fn the_write_idempotency_key_has_no_default() {
    let mut c = Config::new();
    assert!(c.get(&WRITE_IDEMPOTENCY_KEY).is_none());
    c.set("krishiv.write.idempotencyKey", "job-7/run-2")
        .unwrap();
    assert_eq!(
        c.get(&WRITE_IDEMPOTENCY_KEY).and_then(ConfigValue::as_str),
        Some("job-7/run-2")
    );
}
