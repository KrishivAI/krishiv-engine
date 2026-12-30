// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the Kafka option checks: Spark's messages, Spark's order, and no `kafka.*` value in
//! any message.

use std::collections::BTreeMap;

use krishiv_common::error::{ErrorClass, KrishivError};

use super::*;
use crate::testing::{context, engine_error};

/// The options with the services of a standalone task, and errors as the engine shows them.
fn parse(options: &BTreeMap<String, String>) -> std::result::Result<KafkaOptions, KrishivError> {
    KafkaOptions::parse(options, &context()).map_err(|e| engine_error(&e))
}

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
    match parse(options) {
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
    let o = parse(&base(&[])).unwrap();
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
    let o = parse(&opts(&[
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
    let o = parse(&base(&[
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
    parse(&base(&[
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
    let o = parse(&opts(&[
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
    assert_eq!(
        reason(&e),
        "One of the following options must be specified for Kafka source: \
         subscribe, subscribepattern, assign. See the docs for more details."
    );
    let e = err(&base(&[("assign", "{}")]));
    assert_eq!(
        reason(&e),
        "Only one of the following options can be specified for Kafka source: \
         subscribe, subscribepattern, assign. See the docs for more details."
    );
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
    assert_eq!(
        reason(&e),
        "Pattern to subscribe is empty as specified value for option 'subscribePattern' is ' '"
    );
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("subscribePattern", "t("),
    ]));
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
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
    assert_eq!(
        reason(&e),
        r#"Expected e.g. {"topicA":[0,1],"topicB":[0,1]}, got {"t":["x"]}"#
    );
    let e = err(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("assign", "{bad"),
    ]));
    assert_eq!(
        reason(&e),
        r#"Expected e.g. {"topicA":[0,1],"topicB":[0,1]}, got {bad"#
    );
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
    assert_eq!(
        reason(&e),
        "\nKafka option 'auto.offset.reset' is not supported.\n\
         Instead set the source option 'startingoffsets' to 'earliest' or 'latest'\n\
         to specify where to start. Structured Streaming manages which offsets are consumed\n\
         internally, rather than relying on the kafkaConsumer to do it. This will ensure that no\n\
         data is missed when new topics/partitions are dynamically subscribed. Note that\n\
         'startingoffsets' only applies when a new Streaming query is started, and\n\
         that resuming will always pick up from where the query left off. See the docs for more\n\
         details.\n         "
    );
    let e = err(&base(&[("kafka.key.deserializer", "x")]));
    assert_eq!(
        reason(&e),
        "Kafka option 'key.deserializer' is not supported as keys are deserialized as byte arrays \
         with ByteArrayDeserializer. Use DataFrame operations to explicitly deserialize the keys."
    );
    let e = err(&base(&[("kafka.value.deserializer", "x")]));
    assert_eq!(
        reason(&e),
        "Kafka option 'value.deserializer' is not supported as values are deserialized as byte \
         arrays with ByteArrayDeserializer. Use DataFrame operations to explicitly deserialize \
         the values."
    );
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
    // The debug form has the message and every parameter.
    assert!(!format!("{e:?}").contains("pw"));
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
    let o = parse(&base(&[("minOffsetsPerTrigger", "1")])).unwrap();
    assert_eq!(
        (o.min_offsets_per_trigger, o.max_trigger_delay),
        (Some(1), 900_000)
    );
    for (text, ms) in [("1s", 1_000), ("15m", 900_000), ("20", 20)] {
        let o = parse(&base(&[("maxTriggerDelay", text)])).unwrap();
        assert_eq!(o.max_trigger_delay, ms, "{text}");
    }
    let e = err(&base(&[("maxTriggerDelay", "soon")]));
    assert!(reason(&e).contains("soon"), "{e}");
    let e = err(&base(&[("maxOffsetsPerTrigger", "0")]));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn starting_offsets_checks() {
    let e = err(&base(&[("startingOffsetsByTimestampStrategy", "nope")]));
    assert_eq!(reason(&e), "No value found for 'NOPE'");
    let o = parse(&base(&[("startingOffsetsByTimestampStrategy", "Latest")]));
    assert_eq!(o.unwrap().starting, StartingOffsets::Latest);
    starting_timestamp_checks();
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

fn starting_timestamp_checks() {
    let starting = |extra: &[(&str, &str)]| parse(&base(extra)).unwrap().starting;
    // The global timestamp comes first, then the one per partition; what comes later is not read.
    assert_eq!(
        starting(&[
            ("startingTimestamp", " 7 "),
            ("startingOffsetsByTimestamp", "bad"),
            ("startingOffsets", "bad"),
        ]),
        StartingOffsets::Timestamp {
            at: 7,
            or_latest: false
        }
    );
    assert_eq!(
        starting(&[
            ("startingOffsetsByTimestamp", r#"{"t":{"0":5,"1":6}}"#),
            ("startingOffsetsByTimestampStrategy", "LATEST"),
            ("startingOffsets", "bad"),
        ]),
        StartingOffsets::ByTimestamp {
            at: BTreeMap::from([(("t".to_owned(), 0), 5), (("t".to_owned(), 1), 6)]),
            or_latest: true
        }
    );
    let e = err(&base(&[("startingTimestamp", " x ")]));
    assert_eq!(reason(&e), "Expected a single long value, got x");
    let e = err(&base(&[("startingOffsetsByTimestamp", "[1]")]));
    assert_eq!(
        reason(&e),
        "Expected e.g. {\"topicA\": {\"0\": 123456789, \"1\": 123456789},\n\
         \"topicB\": {\"0\": 123456789, \"1\": 123456789}}, got [1]"
    );
}

#[test]
fn partition_cache_ttl_checks() {
    let ttl = |v| parse(&base(&[("partition.metadata.cache.ttl.ms", v)]));
    assert_eq!(
        ttl("250").unwrap().partition_cache_ttl,
        Some(Duration::from_millis(250))
    );
    assert_eq!(ttl("-1").unwrap().partition_cache_ttl, None);
    for bad in ["0", "-2"] {
        assert_eq!(
            reason(&ttl(bad).unwrap_err()),
            "Option 'partition.metadata.cache.ttl.ms' must be a positive number of milliseconds, \
             or -1 to disable caching"
        );
    }
}

#[test]
fn a_pattern_matches_any_part_of_a_topic() {
    let o = parse(&opts(&[
        ("kafka.bootstrap.servers", "h"),
        ("subscribePattern", " a.c "),
    ]));
    let Strategy::Pattern(pattern) = o.unwrap().strategy else {
        panic!("not a pattern");
    };
    let topics = ["abc", "xabcx", "ab"].map(str::to_owned).to_vec();
    assert_eq!(pattern.select(topics).unwrap(), ["abc", "xabcx"]);
}

#[test]
fn fail_on_data_loss_must_be_boolean() {
    let e = err(&base(&[("failOnDataLoss", "maybe")]));
    assert_eq!(reason(&e), "For input string: \"maybe\"");
}

#[test]
fn client_errors_are_redacted() {
    let hidden = parse(&base(&[])).unwrap().hidden;
    let e = engine_error(&hidden.client_error("connect", &"password=hunter2"));
    assert_eq!(e.error_class(), ErrorClass::KrishivKafkaClientError);
    assert!(!e.message().contains("hunter2"));
}

#[test]
fn a_credential_that_looks_like_a_switch_or_a_count_is_still_hidden() {
    for value in ["true", "500", "1"] {
        let hidden = parse(&base(&[("kafka.sasl.password", value)]))
            .unwrap()
            .hidden;
        let e = engine_error(&hidden.client_error("connect", &format!("password {value}")));
        assert_eq!(reason(&e), format!("password {REDACTED}"));
    }
}

#[test]
fn client_errors_leave_out_every_kafka_option_value() {
    let hidden = parse(&base(&[
        (
            "kafka.bootstrap.servers",
            "canary-a.invalid:9092, canary-b.invalid:9093",
        ),
        ("kafka.group.id", "g"),
        ("kafka.client.id", "true"),
        ("kafka.fetch.max.wait.ms", "500"),
    ]))
    .unwrap()
    .hidden;
    let shown = |text: &str| reason(&engine_error(&hidden.client_error("connect", &text)));
    // krafka's text when no address resolves.
    assert_eq!(
        shown(
            "no bootstrap server resolved within 2s: canary-a.invalid:9092, canary-b.invalid:9093"
        ),
        format!("no bootstrap server resolved within 2s: {REDACTED}"),
        "the whole option value is one text"
    );
    assert_eq!(
        shown("tried canary-b.invalid:9093 and canary-a.invalid:9092"),
        format!("tried {REDACTED} and {REDACTED}")
    );
    assert_eq!(
        shown("cannot resolve canary-b.invalid."),
        format!("cannot resolve {REDACTED}.")
    );
    // A short value is hidden where it stands alone, and is not looked for inside other names.
    assert_eq!(
        shown("group g: g-0 of g.x is gone after 500 ms, true"),
        format!("group {REDACTED}: g-0 of g.x is gone after 500 ms, true")
    );
    assert_eq!(shown("group g."), format!("group {REDACTED}."));
    assert_eq!(format!("{hidden:?}"), "Hidden(6 values)");
}
