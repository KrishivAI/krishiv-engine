// SPDX-License-Identifier: Apache-2.0
//! Tests of the shared inbox options.

use krishiv_common::error::ErrorClass;

use super::*;

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let owned = |(k, v): &(&str, &str)| ((*k).to_owned(), (*v).to_owned());
    pairs.iter().map(owned).collect()
}

fn limits(pairs: &[(&str, &str)]) -> Result<InboxLimits> {
    InboxLimits::from_options("nats", &options(pairs))
}

#[test]
fn missing_options_keep_the_defaults() {
    assert_eq!(limits(&[]).unwrap(), InboxLimits::default());
    assert_eq!(limits(&[("subject", "a")]).unwrap(), InboxLimits::default());
}

#[test]
fn each_limit_is_read_and_names_ignore_case() {
    let read = limits(&[
        ("INBOXMAXBYTES", "2m"),
        ("inboxmaxdelay", "2s"),
        ("inboxMaxBacklogBytes", "4096"),
    ])
    .unwrap();
    assert_eq!(read.max_bytes, 2 << 20);
    assert_eq!(read.max_delay, Duration::from_secs(2));
    assert_eq!(read.max_backlog_bytes, 4096);
    assert_eq!(read.idle_roll, InboxLimits::default().idle_roll);
}

#[test]
fn sizes_take_binary_units() {
    for (text, bytes) in [("7", 7), ("7b", 7), (" 1K ", 1024), ("3gb", 3 << 30)] {
        assert_eq!(size(text), Some(bytes), "{text}");
    }
    for text in ["", "k", "-1", "+1", "1.5m", "1x", "1m2", "99999999999g"] {
        assert_eq!(size(text), None, "{text}");
    }
}

#[test]
fn values_out_of_range_name_their_option() {
    for (name, value) in [
        (MAX_BYTES, "0"),
        (MAX_BYTES, "1025m"),
        (MAX_BYTES, "many"),
        (MAX_DELAY, "0"),
        (MAX_DELAY, "61m"),
        (MAX_DELAY, "soon"),
        (MAX_BACKLOG_BYTES, "0"),
        (MAX_BACKLOG_BYTES, ""),
    ] {
        let error = limits(&[(name, value)]).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue
        );
        assert!(error.to_string().contains(name), "{error}");
    }
    let largest = limits(&[(MAX_BYTES, "1g"), (MAX_DELAY, "1h")]).unwrap();
    assert_eq!(largest.max_bytes, 1 << 30);
    assert_eq!(largest.max_delay, Duration::from_secs(3600));
}

#[test]
fn start_options_are_refused_by_name() {
    refuse_start_options("nats", &options(&[("inboxMaxBytes", "1m")])).unwrap();
    for name in ["startingOffsets", "STARTINGTIMESTAMP"] {
        let error = refuse_start_options("nats", &options(&[(name, "latest")])).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue
        );
        let text = error.to_string().to_lowercase();
        assert!(text.contains(&name.to_lowercase()), "{text}");
    }
}
