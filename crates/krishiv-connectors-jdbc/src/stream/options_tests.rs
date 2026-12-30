// SPDX-License-Identifier: Apache-2.0
use std::time::Duration;

use super::*;

const BASE: [(&str, &str); 2] = [
    ("url", "jdbc:postgresql://h/d?password=pw"),
    ("dbtable", "t"),
];

fn parse(more: &[(&'static str, &'static str)]) -> Result<SinkOptions, SinkOptionError> {
    SinkOptions::parse(BASE.into_iter().chain(more.iter().copied()))
}

#[test]
fn the_defaults_are_the_designs() {
    let options = parse(&[]).unwrap();
    assert_eq!(options.delivery, Delivery::ExactlyOnce);
    assert_eq!(options.on_lost_mark, OnLostMark::Fail);
    assert_eq!((options.batch_size, options.max_retries), (1000, 5));
    assert_eq!(options.flush_interval, Duration::from_millis(100));
    assert_eq!(options.retry_backoff, Duration::from_millis(200));
    assert!(options.key.is_empty() && !options.allow_unproven_key);
}

#[test]
fn names_have_no_case_and_values_are_read() {
    let options = parse(&[
        ("UPSERTKEY", "a, b"),
        ("deletecolumn", "gone"),
        ("onLostCommitMark", "COMMIT"),
        ("retryBackoff", "2 s"),
        ("flushInterval", "50"),
        ("checkpointLocation", "/c"),
    ])
    .unwrap();
    assert_eq!(options.key, ["a", "b"]);
    assert_eq!(options.delete_column.as_deref(), Some("gone"));
    assert_eq!(options.on_lost_mark, OnLostMark::Commit);
    assert_eq!(options.retry_backoff, Duration::from_secs(2));
    assert_eq!(options.flush_interval, Duration::from_millis(50));
}

#[test]
fn a_misspelt_option_is_refused() {
    assert_eq!(
        parse(&[("upsertKeys", "a")]),
        Err(SinkOptionError::Unknown("upsertKeys".to_owned()))
    );
}

#[test]
fn what_needs_a_key_is_refused_without_one() {
    for (name, value, wanted) in [
        (
            "deleteColumn",
            "d",
            SinkOptionError::NeedsKey("deleteColumn"),
        ),
        (
            "allowUnprovenKey",
            "true",
            SinkOptionError::NeedsKey("allowUnprovenKey"),
        ),
        (
            "delivery",
            "idempotent",
            SinkOptionError::NeedsKey("delivery=idempotent"),
        ),
        (
            "onLostCommitMark",
            "commit",
            SinkOptionError::CommitNeedsKey,
        ),
    ] {
        assert_eq!(parse(&[(name, value)]), Err(wanted));
    }
    let skip = parse(&[("onLostCommitMark", "skip")]).unwrap();
    assert_eq!(skip.on_lost_mark, OnLostMark::Skip);
    let proven = parse(&[("allowUnprovenKey", "false")]).unwrap();
    assert!(!proven.allow_unproven_key);
    assert!(proven.key.is_empty());
}

#[test]
fn a_column_is_named_once() {
    let repeated = Err(SinkOptionError::Repeated {
        column: "a".to_owned(),
    });
    assert_eq!(parse(&[("upsertKey", "a,b,a")]), repeated);
    assert_eq!(
        parse(&[("upsertKey", "a"), ("deleteColumn", "a")]),
        repeated
    );
}

#[test]
fn wrong_values_name_the_option_and_not_the_value() {
    for (name, value) in [
        ("upsertKey", "a,,b"),
        ("allowUnprovenKey", "yes"),
        ("deleteColumn", " "),
        ("markTable", ""),
        ("onLostCommitMark", "drop"),
        ("delivery", "twice"),
        ("batchsize", "0"),
        ("batchsize", "x"),
        ("maxRetries", "-1"),
        ("retryBackoff", "2 days"),
        ("flushInterval", "ms"),
        ("retryBackoff", "99999999999999999999"),
    ] {
        match parse(&[(name, value)]) {
            Err(SinkOptionError::Value { name: found, .. }) => assert_eq!(found, name),
            other => panic!("{name}={value}: {other:?}"),
        }
    }
}

#[test]
fn a_table_and_a_url_are_needed_and_secrets_are_not_shown() {
    assert_eq!(
        SinkOptions::parse([("dbtable", "t")]),
        Err(SinkOptionError::Missing("url"))
    );
    assert_eq!(
        SinkOptions::parse([("url", "u"), ("dbtable", " ")]),
        Err(SinkOptionError::Missing("dbtable"))
    );
    let shown = format!("{:?}", parse(&[("password", "hidden")]).unwrap());
    assert!(
        !shown.contains("hidden") && !shown.contains("pw"),
        "{shown}"
    );
}
