// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.stream.*` retention and recovery keys: defaults, the unset keys whose value the
//! query's API decides, parsing and the Spark alias.

use std::time::Duration;

use super::super::*;

#[test]
fn stream_recovery_entries_default() {
    let c = Config::new();
    assert_eq!(
        c.get(&STREAM_MIN_EPOCHS_TO_RETAIN)
            .and_then(ConfigValue::as_int),
        Some(100)
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_VERIFY_STATE)
            .and_then(ConfigValue::as_str),
        Some("structure")
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_CLOSE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(10))
    );
    assert_eq!(
        c.get(&STREAM_RESTORE_ON_DEFINITION_CHANGE)
            .and_then(ConfigValue::as_str),
        Some("spark")
    );
    // Derived from the query's API when unset (Spark API or pipeline), so no registry default.
    assert_eq!(c.get(&STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT), None);
    assert_eq!(c.get(&STREAM_RECOVERY_MAX_FAILED_STARTS), None);
    assert_eq!(c.get(&STREAM_RECOVERY_MAX_ANCESTORS), None);
}

#[test]
fn stream_recovery_entries_parse_and_refuse() {
    let mut c = Config::new();
    c.set("krishiv.stream.recovery.onCorruptCheckpoint", "Previous")
        .unwrap();
    c.set("krishiv.stream.recovery.verifyState", "FULL")
        .unwrap();
    c.set("krishiv.stream.restore.onDefinitionChange", "ERROR")
        .unwrap();
    c.set("krishiv.stream.recovery.maxFailedStarts", "0")
        .unwrap();
    c.set("krishiv.stream.recovery.maxAncestors", "200")
        .unwrap();
    c.set("krishiv.stream.recovery.closeTimeout", "2m").unwrap();
    assert_eq!(
        c.get(&STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT)
            .and_then(ConfigValue::as_str),
        Some("previous")
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_VERIFY_STATE)
            .and_then(ConfigValue::as_str),
        Some("full")
    );
    assert_eq!(
        c.get(&STREAM_RESTORE_ON_DEFINITION_CHANGE)
            .and_then(ConfigValue::as_str),
        Some("error")
    );
    assert!(
        c.set("krishiv.stream.restore.onDefinitionChange", "warn")
            .is_err()
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_MAX_FAILED_STARTS)
            .and_then(ConfigValue::as_int),
        Some(0)
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_MAX_ANCESTORS)
            .and_then(ConfigValue::as_int),
        Some(200)
    );
    assert_eq!(
        c.get(&STREAM_RECOVERY_CLOSE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(120))
    );
    assert!(
        c.set("krishiv.stream.recovery.onCorruptCheckpoint", "skip")
            .is_err()
    );
    assert!(
        c.set("krishiv.stream.recovery.verifyState", "none")
            .is_err()
    );
    assert!(
        c.set("krishiv.stream.recovery.maxFailedStarts", "-1")
            .is_err()
    );
    assert!(c.set("krishiv.stream.recovery.maxAncestors", "-1").is_err());
    // Spark 4.2.0 accepts 0 when set and refuses it when the query starts (S2 R16 (b)).
    assert!(c.set("krishiv.stream.minEpochsToRetain", "0").is_ok());
}

#[test]
fn min_batches_to_retain_is_the_spark_alias() {
    let mut c = Config::new();
    assert_eq!(
        lookup("spark.sql.streaming.minBatchesToRetain").map(|e| e.key),
        Some(STREAM_MIN_EPOCHS_TO_RETAIN.key)
    );
    c.set("spark.sql.streaming.minBatchesToRetain", "7")
        .unwrap();
    assert_eq!(
        c.get(&STREAM_MIN_EPOCHS_TO_RETAIN)
            .and_then(ConfigValue::as_int),
        Some(7)
    );
}

#[test]
fn writer_token_and_format_upgrade_are_unset_and_checked() {
    let mut c = Config::new();
    assert_eq!(c.get(&STREAM_WRITER_TOKEN), None);
    // The start's token decides the default.
    assert_eq!(c.get(&STREAM_STATE_FORMAT_UPGRADE), None);
    c.set("krishiv.stream.writerToken", "42").unwrap();
    assert_eq!(
        c.get(&STREAM_WRITER_TOKEN).and_then(ConfigValue::as_int),
        Some(42)
    );
    c.set("krishiv.stream.stateFormatUpgrade", "Allow").unwrap();
    assert_eq!(
        c.get(&STREAM_STATE_FORMAT_UPGRADE)
            .and_then(ConfigValue::as_str),
        Some("allow")
    );
    for bad in ["0", "-1", "x"] {
        assert!(c.set("krishiv.stream.writerToken", bad).is_err(), "{bad}");
    }
    assert!(c.set("krishiv.stream.stateFormatUpgrade", "yes").is_err());
}

#[test]
fn state_ttl_is_off_and_on_the_event_clock_by_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&STREAM_STATE_TTL), None);
    assert_eq!(
        c.get(&STREAM_STATE_TTL_CLOCK).and_then(ConfigValue::as_str),
        Some("event")
    );
    c.set("krishiv.stream.stateTtl", "2h").unwrap();
    c.set("krishiv.stream.stateTtl.clock", "processing")
        .unwrap();
    assert_eq!(
        c.get(&STREAM_STATE_TTL).and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(7200))
    );
    assert_eq!(
        c.get(&STREAM_STATE_TTL_CLOCK).and_then(ConfigValue::as_str),
        Some("processing")
    );
    assert!(c.set("krishiv.stream.stateTtl.clock", "ingest").is_err());
}

#[test]
fn the_state_size_warning_is_off_by_default() {
    let mut c = Config::new();
    assert_eq!(c.get(&STREAM_STATE_SIZE_WARN_BYTES), None);
    let key = "krishiv.stream.stateSize.warnBytes";
    c.set(key, "50g").unwrap();
    assert_eq!(
        c.get(&STREAM_STATE_SIZE_WARN_BYTES)
            .and_then(ConfigValue::as_size),
        Some(50 << 30)
    );
    assert!(c.set(key, "large").is_err());
}
