// SPDX-License-Identifier: Apache-2.0
//! The streaming runtime's credit, frame and adaptive epoch entries (S0 §1.3, S3).

use super::*;

#[test]
fn stream_credit_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&STREAM_MIN_INPUT_BYTES)
                .and_then(ConfigValue::as_size),
            c.get(&STREAM_RECEIVER_BYTES).and_then(ConfigValue::as_size),
            c.get(&STREAM_MAX_FRAME_BYTES)
                .and_then(ConfigValue::as_size),
        )
    };
    assert_eq!(get(&c), (Some(256 << 10), Some(8 << 20), Some(4 << 20)));
    c.set("krishiv.stream.minInputBytes", "64k").unwrap();
    c.set("krishiv.stream.receiverBytes", "0").unwrap();
    c.set("krishiv.stream.maxFrameBytes", "1m").unwrap();
    assert_eq!(get(&c), (Some(64 << 10), Some(0), Some(1 << 20)));
    for key in [
        "krishiv.stream.minInputBytes",
        "krishiv.stream.receiverBytes",
        "krishiv.stream.maxFrameBytes",
    ] {
        assert!(c.set(key, "lots").is_err(), "{key}");
        assert!(c.set(key, "-1m").is_err(), "{key}");
        assert!(lookup(key).is_some(), "{key}");
    }
}

#[test]
fn adaptive_epoch_entries_parse_and_default() {
    use std::time::Duration;
    let mut c = Config::new();
    let ceiling = |c: &Config| match c.get(&STREAM_MAX_EPOCH_INTERVAL) {
        Some(ConfigValue::Duration(d)) => Some(*d),
        _ => None,
    };
    assert_eq!(ceiling(&c), Some(Duration::from_secs(10)));
    c.set("krishiv.stream.maxEpochInterval", "2500ms").unwrap();
    assert_eq!(ceiling(&c), Some(Duration::from_millis(2500)));
    assert!(c.set("krishiv.stream.maxEpochInterval", "soon").is_err());
    assert_eq!(
        c.get(&EXPERIMENTAL_STREAM_ADAPT_EPOCHS),
        Some(&ConfigValue::Bool(false))
    );
    c.set("krishiv.experimental.stream.adaptEpochs", "true")
        .unwrap();
    assert_eq!(
        c.get(&EXPERIMENTAL_STREAM_ADAPT_EPOCHS),
        Some(&ConfigValue::Bool(true))
    );
    for key in [
        "krishiv.stream.maxEpochInterval",
        "krishiv.experimental.stream.adaptEpochs",
    ] {
        assert!(lookup(key).is_some(), "{key}");
    }
}

#[test]
fn join_state_bucket_parses_and_has_no_default() {
    let key = "krishiv.stream.join.stateBucketMs";
    let mut c = Config::new();
    assert_eq!(c.get(&STREAM_JOIN_STATE_BUCKET_MS), None);
    c.set(key, "2500").unwrap();
    assert_eq!(
        c.get(&STREAM_JOIN_STATE_BUCKET_MS),
        Some(&ConfigValue::Int(2500))
    );
    for bad in ["0", "-1", "wide"] {
        assert!(c.set(key, bad).is_err(), "{bad}");
    }
    assert!(lookup(key).is_some());
}

#[test]
fn future_row_entries_parse_and_default() {
    use std::time::Duration;
    let mut c = Config::new();
    assert_eq!(c.get(&STREAM_FUTURE_ROWS_MAX_AHEAD), None);
    assert_eq!(
        c.get(&STREAM_FUTURE_ROWS_ACTION)
            .and_then(ConfigValue::as_str),
        Some("ignore")
    );
    c.set("krishiv.stream.futureRows.maxAhead", "10m").unwrap();
    assert_eq!(
        c.get(&STREAM_FUTURE_ROWS_MAX_AHEAD),
        Some(&ConfigValue::Duration(Duration::from_mins(10)))
    );
    for action in ["cap", "side_output", "ignore"] {
        c.set("krishiv.stream.futureRows.action", action).unwrap();
    }
    assert!(c.set("krishiv.stream.futureRows.action", "drop").is_err());
    assert!(
        c.set("krishiv.stream.futureRows.maxAhead", "later")
            .is_err()
    );
    for key in [
        "krishiv.stream.futureRows.maxAhead",
        "krishiv.stream.futureRows.action",
    ] {
        assert!(lookup(key).is_some(), "{key}");
    }
}

#[test]
fn coordinator_cadence_entries_parse_and_default() {
    use std::time::Duration;
    let mut c = Config::new();
    let dur = |c: &Config, e: &ConfigEntry| match c.get(e) {
        Some(ConfigValue::Duration(d)) => Some(*d),
        _ => None,
    };
    let int = |c: &Config, e: &ConfigEntry| match c.get(e) {
        Some(ConfigValue::Int(n)) => Some(*n),
        _ => None,
    };
    assert_eq!(
        dur(&c, &STREAM_EPOCH_INTERVAL),
        Some(Duration::from_secs(1))
    );
    assert_eq!(
        dur(&c, &STREAM_CHECKPOINT_INTERVAL),
        Some(Duration::from_secs(10))
    );
    assert_eq!(
        dur(&c, &STREAM_CANCEL_GRACE_PERIOD),
        Some(Duration::from_secs(30))
    );
    assert_eq!(
        dur(&c, &STREAM_RECOVERY_CLOSE_TIMEOUT),
        Some(Duration::from_secs(10))
    );
    assert_eq!(int(&c, &STREAM_COMMIT_EVERY_CHECKPOINTS), Some(1));
    assert_eq!(int(&c, &STREAM_MAX_IN_FLIGHT_CHECKPOINTS), Some(1));
    assert_eq!(int(&c, &STREAM_MAX_EPOCH_ATTEMPTS), Some(4));
    c.set("krishiv.stream.epochInterval", "250ms").unwrap();
    c.set("krishiv.checkpointInterval", "1s").unwrap();
    c.set("krishiv.stream.cancelGracePeriod", "5s").unwrap();
    c.set("krishiv.stream.recovery.closeTimeout", "2s").unwrap();
    c.set("krishiv.stream.commitEveryCheckpoints", "3").unwrap();
    c.set("krishiv.stream.maxInFlightCheckpoints", "2").unwrap();
    c.set("krishiv.stream.maxEpochAttempts", "1").unwrap();
    assert_eq!(
        dur(&c, &STREAM_EPOCH_INTERVAL),
        Some(Duration::from_millis(250))
    );
    assert_eq!(
        dur(&c, &STREAM_CHECKPOINT_INTERVAL),
        Some(Duration::from_secs(1))
    );
    assert_eq!(
        dur(&c, &STREAM_CANCEL_GRACE_PERIOD),
        Some(Duration::from_secs(5))
    );
    assert_eq!(
        dur(&c, &STREAM_RECOVERY_CLOSE_TIMEOUT),
        Some(Duration::from_secs(2))
    );
    assert_eq!(int(&c, &STREAM_COMMIT_EVERY_CHECKPOINTS), Some(3));
    assert_eq!(int(&c, &STREAM_MAX_IN_FLIGHT_CHECKPOINTS), Some(2));
    assert_eq!(int(&c, &STREAM_MAX_EPOCH_ATTEMPTS), Some(1));
    for key in [
        "krishiv.stream.epochInterval",
        "krishiv.checkpointInterval",
        "krishiv.stream.cancelGracePeriod",
        "krishiv.stream.recovery.closeTimeout",
    ] {
        assert!(c.set(key, "soon").is_err(), "{key}");
        assert!(lookup(key).is_some(), "{key}");
    }
    for key in [
        "krishiv.stream.commitEveryCheckpoints",
        "krishiv.stream.maxInFlightCheckpoints",
        "krishiv.stream.maxEpochAttempts",
    ] {
        assert!(c.set(key, "0").is_err(), "{key}");
        assert!(c.set(key, "many").is_err(), "{key}");
        assert!(lookup(key).is_some(), "{key}");
    }
}

/// S2 R16 (b): `krishiv.stream.minEpochsToRetain` defaults to Spark's 100 and is set through
/// Spark's `spark.sql.streaming.minBatchesToRetain` too; as in Spark 4.2.0, `0` and `-1` are
/// accepted when set (the query refuses them when it starts).
#[test]
fn min_epochs_to_retain_aliases_spark_and_takes_any_int() {
    let mut c = Config::new();
    let int = |c: &Config| match c.get(&STREAM_MIN_EPOCHS_TO_RETAIN) {
        Some(ConfigValue::Int(n)) => Some(*n),
        _ => None,
    };
    assert_eq!(int(&c), Some(100));
    c.set("spark.sql.streaming.minBatchesToRetain", "3")
        .unwrap();
    assert_eq!(int(&c), Some(3));
    c.set("krishiv.stream.minEpochsToRetain", "0").unwrap();
    assert_eq!(int(&c), Some(0));
    c.set("spark.sql.streaming.minBatchesToRetain", "-1")
        .unwrap();
    assert_eq!(int(&c), Some(-1));
    assert!(c.set("krishiv.stream.minEpochsToRetain", "many").is_err());
}
