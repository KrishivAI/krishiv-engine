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
fn streaming_delivery_is_unset_until_a_guarantee_is_asked_for() {
    let mut c = Config::new();
    assert_eq!(c.get(&STREAMING_DELIVERY), None);
    assert_eq!(
        c.set("krishiv.streaming.delivery", "twice")
            .unwrap_err()
            .error_class(),
        crate::error::ErrorClass::KrishivInvalidConfigValue
    );
    c.set("krishiv.streaming.delivery", "exactly_once").unwrap();
    assert_eq!(
        c.get(&STREAMING_DELIVERY).and_then(ConfigValue::as_str),
        Some("exactly_once")
    );
}
