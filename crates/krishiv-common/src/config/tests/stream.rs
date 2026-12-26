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
