// SPDX-License-Identifier: Apache-2.0
//! The streaming runtime's credit and frame entries (S0 §1.3, S3).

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
