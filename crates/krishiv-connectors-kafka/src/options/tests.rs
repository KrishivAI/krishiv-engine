// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the Kafka option checks: Spark's messages, Spark's order, and no `kafka.*` value in
//! any message.

use std::collections::BTreeMap;

use krishiv_common::error::{ErrorClass, KrishivError};

use super::*;

fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn base(extra: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut o = opts(&[("kafka.bootstrap.servers", "h:9092"), ("subscribe", "t")]);
    o.extend(opts(extra));
    o
}

fn err(options: &BTreeMap<String, String>) -> KrishivError {
    match KafkaOptions::parse(options) {
        Ok(o) => panic!("expected an error, got {o:?}"),
        Err(e) => e,
    }
}

fn reason(e: &KrishivError) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == "reason")
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

#[test]
fn defaults() {
    let o = KafkaOptions::parse(&base(&[])).unwrap();
    assert_eq!(o.strategy, Strategy::Subscribe(vec!["t".to_owned()]));
    assert_eq!(o.starting, StartingOffsets::Latest);
    assert!(o.fail_on_data_loss);
    assert!(!o.include_headers);
    assert!(!o.read_committed);
    assert_eq!(o.group_id, None);
    assert_eq!(o.max_offsets_per_trigger, None);
    assert_eq!(o.max_records_per_partition, None);
}

#[test]
fn options_are_case_insensitive_and_parsed() {
    let o = KafkaOptions::parse(&opts(&[
        ("KAFKA.bootstrap.servers", "h:9092"),
        ("Subscribe", " b, a ,a,, "),
        ("INCLUDEHEADERS", "TRUE"),
        ("failondataloss", "False"),
        ("maxOffsetsPerTrigger", "10"),
        ("maxRecordsPerPartition", "5"),
        ("minPartitions", "3"),
        ("startingOffsets", " EARLIEST "),
        ("kafka.group.id", "g"),
        ("kafka.isolation.level", "read_committed"),
    ]))
    .unwrap();
    assert_eq!(
        o.strategy,
        Strategy::Subscribe(vec!["a".to_owned(), "b".to_owned()])
    );
    assert!(o.include_headers);
    assert!(!o.fail_on_data_loss);
    assert_eq!(o.max_offsets_per_trigger, Some(10));
    assert_eq!(o.max_records_per_partition, Some(5));
    assert_eq!(o.starting, StartingOffsets::Earliest);
    assert_eq!(o.group_id.as_deref(), Some("g"));
    assert!(o.read_committed);
}

#[test]
fn client_option_names_and_retries() {
    let o = KafkaOptions::parse(&base(&[
        ("KAFKA.GROUP.ID", "g"),
        ("kafka.Isolation.Level", " READ_COMMITTED "),
        ("fetchOffset.numRetries", "5"),
        ("fetchOffset.retryIntervalMs", "20"),
        ("kafkaConsumer.pollTimeoutMs", "700"),
    ]))
    .unwrap();
    assert_eq!(o.group_id.as_deref(), Some("g"));
    assert!(o.read_committed);
    assert_eq!(o.offset_attempts, 5);
    assert_eq!(o.offset_retry_interval.as_millis(), 20);
    assert_eq!(o.poll_timeout.as_millis(), 700);
    let e = err(&base(&[("kafkaConsumer.pollTimeoutMs", "x")]));
    assert_eq!(reason(&e), "For input string: \"x\"");
}

#[test]
fn option_names_of_any_text_are_accepted() {
    // Byte 6 is inside a character of the first; the prefix alone is no client option.
    KafkaOptions::parse(&base(&[
        ("abcde\u{e9}x", "1"),
        ("kafka.", "1"),
        ("\u{e9}", ""),
    ]))
    .unwrap();
    assert_eq!(client_option("abcde\u{e9}x"), None);
    assert_eq!(client_option("Kafka.a"), Some("a"));
    let e = invalid("abcde\u{e9}x", "shown", "r");
    assert!(e.to_string().contains("shown"), "{e}");
}

#[test]
fn assign_and_specific_offsets() {
    let o = KafkaOptions::parse(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("assign", r#"{"b":[1,0],"a":[2,2]}"#),
        ("startingOffsets", r#"{"a":{"2":-2},"b":{"0":7,"1":-1}}"#),
    ]))
    .unwrap();
    assert_eq!(
        o.strategy,
        Strategy::Assign(vec![("a".into(), 2), ("b".into(), 0), ("b".into(), 1)])
    );
    assert_eq!(
        o.starting,
        StartingOffsets::Specific(BTreeMap::from([
            (("a".into(), 2), EARLIEST),
            (("b".into(), 0), 7),
            (("b".into(), 1), LATEST),
        ]))
    );
}

#[test]
fn include_headers_must_be_boolean_first() {
    // includeHeaders is read when the table is built, before any other check.
    let e = err(&opts(&[("includeHeaders", "yes")]));
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp3206);
}

#[test]
fn ending_offsets_are_refused() {
    let e = err(&base(&[("endingOffsets", "latest")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
    assert_eq!(reason(&e), "ending offset not valid in streaming queries");
    let e = err(&base(&[("endingOffsetsByTimestamp", "{}")]));
    assert_eq!(
        reason(&e),
        "ending timestamp not valid in streaming queries"
    );
}

#[test]
fn strategy_checks() {
    let e = err(&opts(&[("kafka.bootstrap.servers", "h")]));
    assert!(reason(&e).starts_with("One of the following options must be specified"));
    let e = err(&base(&[("assign", "{}")]));
    assert!(reason(&e).starts_with("Only one of the following options can be specified"));
    let e = err(&opts(&[("assign", "x")]));
    assert_eq!(
        reason(&e),
        "No topicpartitions to assign as specified value for option 'assign' is 'x'"
    );
    let e = err(&opts(&[("subscribe", " , ")]));
    assert_eq!(
        reason(&e),
        "No topics to subscribe to as specified value for option 'subscribe' is ' , '"
    );
    let e = err(&opts(&[("subscribePattern", " ")]));
    assert!(reason(&e).starts_with("Pattern to subscribe is empty"));
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("subscribePattern", "t.*"),
    ]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("assign", "{\"t\":0}"),
    ]));
    assert_eq!(
        reason(&e),
        r#"Expected e.g. {"topicA":[0,1],"topicB":[0,1]}, got {"t":0}"#
    );
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("assign", "{\"t\":[\"x\"]}"),
    ]));
    assert!(reason(&e).starts_with("Expected e.g."));
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("assign", "{bad"),
    ]));
    assert!(reason(&e).starts_with("Expected e.g."));
}

#[test]
fn general_checks_in_spark_order() {
    let e = err(&base(&[
        ("minPartitions", "x"),
        ("maxRecordsPerPartition", "0"),
    ]));
    assert_eq!(reason(&e), "For input string: \"x\"");
    let e = err(&base(&[("minPartitions", "0")]));
    assert_eq!(reason(&e), "minPartitions must be positive");
    let e = err(&base(&[("maxRecordsPerPartition", "y")]));
    assert_eq!(reason(&e), "For input string: \"y\"");
    let e = err(&base(&[("maxRecordsPerPartition", "-1")]));
    assert_eq!(reason(&e), "maxrecordsperpartition must be positive");
    let e = err(&base(&[("kafka.auto.offset.reset", "earliest")]));
    assert!(reason(&e).contains("'auto.offset.reset' is not supported"));
    let e = err(&base(&[("kafka.key.deserializer", "x")]));
    assert!(reason(&e).starts_with("Kafka option 'key.deserializer' is not supported"));
    let e = err(&base(&[("kafka.value.deserializer", "x")]));
    assert!(reason(&e).starts_with("Kafka option 'value.deserializer' is not supported"));
    let e = err(&base(&[("kafka.enable.auto.commit", "true")]));
    assert_eq!(
        reason(&e),
        "Kafka option 'enable.auto.commit' is not supported"
    );
    let e = err(&base(&[("kafka.interceptor.classes", "c")]));
    assert_eq!(
        reason(&e),
        "Kafka option 'interceptor.classes' is not supported"
    );
    let e = err(&opts(&[("subscribe", "t")]));
    assert_eq!(
        reason(&e),
        "Option 'kafka.bootstrap.servers' must be specified for configuring Kafka consumer"
    );
}

#[test]
fn kafka_values_are_never_shown() {
    let e = err(&base(&[("kafka.enable.auto.commit", "s3cr3t")]));
    assert!(!e.message().contains("s3cr3t"));
    assert!(e.message().contains(REDACTED));
    let e = invalid("KAFKA.sasl.jaas.config", "pw", "r");
    assert!(!e.message().contains("pw"));
}

#[test]
fn trigger_bounds_checks() {
    let e = err(&base(&[("maxOffsetsPerTrigger", "z")]));
    assert_eq!(reason(&e), "For input string: \"z\"");
    let e = err(&base(&[
        ("minOffsetsPerTrigger", "5"),
        ("maxOffsetsPerTrigger", "4"),
    ]));
    assert_eq!(
        reason(&e),
        "The value of minOffsetPerTrigger(5) is higher than the maxOffsetsPerTrigger(4)."
    );
    let e = err(&base(&[("minOffsetsPerTrigger", "1")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = err(&base(&[("maxTriggerDelay", "1s")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = err(&base(&[("maxOffsetsPerTrigger", "0")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn starting_offsets_checks() {
    let e = err(&base(&[("startingOffsetsByTimestampStrategy", "nope")]));
    assert_eq!(reason(&e), "No value found for 'NOPE'");
    assert!(
        KafkaOptions::parse(&base(&[("startingOffsetsByTimestampStrategy", "Latest")])).is_ok()
    );
    let e = err(&base(&[("startingTimestamp", "1")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = err(&base(&[("startingOffsetsByTimestamp", "{}")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    for bad in [
        "[1]",
        r#"{"t":1}"#,
        r#"{"t":{"x":1}}"#,
        r#"{"t":{"0":"a"}}"#,
    ] {
        let e = err(&base(&[("startingOffsets", bad)]));
        assert_eq!(
            reason(&e),
            format!(
                r#"Expected e.g. {{"topicA":{{"0":23,"1":-1}},"topicB":{{"0":-2}}}}, got {bad}"#
            )
        );
    }
}

#[test]
fn fail_on_data_loss_must_be_boolean() {
    let e = err(&base(&[("failOnDataLoss", "maybe")]));
    assert_eq!(reason(&e), "For input string: \"maybe\"");
}

#[test]
fn client_errors_are_redacted() {
    let e = client_error("connect", &"password=hunter2");
    assert_eq!(e.error_class(), ErrorClass::KrishivKafkaClientError);
    assert!(!e.message().contains("hunter2"));
}
