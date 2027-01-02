// SPDX-License-Identifier: Apache-2.0
//! Which options are accepted, and that a refusal names the option and shows no secret.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{SinkOptions, SourceOptions};
use crate::packet::{Qos, Version};

fn map(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let all = [("url", "mqtts://broker")]
        .into_iter()
        .chain(more.iter().copied());
    all.map(|(k, v)| (k.to_owned(), v.to_owned())).collect()
}

fn source(more: &[(&str, &str)]) -> SourceOptions {
    SourceOptions::parse(&map(more)).unwrap()
}

/// The text of the refusal of a source with these options.
fn refused(more: &[(&str, &str)]) -> String {
    let mut options = map(more);
    options
        .entry("topics".to_owned())
        .or_insert_with(|| "a".to_owned());
    SourceOptions::parse(&options).err().unwrap().to_string()
}

fn sink_refused(more: &[(&str, &str)]) -> String {
    SinkOptions::parse(&map(more)).err().unwrap().to_string()
}

#[test]
fn a_source_needs_only_a_url_and_topics() {
    let options = source(&[("topics", "b, a/+/c,b")]);
    assert_eq!(options.topics, ["a/+/c", "b"]);
    assert_eq!(options.qos, Qos::AtLeastOnce);
    assert_eq!(options.receivers, 1);
    assert_eq!(options.expiry, u32::MAX);
    assert!(options.fail_on_data_loss);
    assert!(!options.include_headers);
    assert_eq!(options.limits.max_bytes, 8 << 20);
    assert_eq!(options.limits.max_delay, Duration::from_millis(500));
    assert_eq!(options.limits.max_backlog_bytes, 1 << 30);
    assert_eq!(options.connection.version, Version::V5);
    let tls = options.connection.tls.unwrap();
    assert!(tls.ca.is_none() && tls.identity.is_none());
}

#[test]
fn names_ignore_case_and_values_are_read() {
    let options = source(&[
        ("TOPICS", "a"),
        ("QoS", "2"),
        ("Receivers", "3"),
        ("sessionexpiryseconds", "60"),
        ("failondataloss", "false"),
        ("INCLUDEHEADERS", "true"),
        ("inboxmaxbytes", "1000"),
        ("inboxMaxBacklogBytes", "5000"),
    ]);
    assert_eq!(options.qos, Qos::ExactlyOnce);
    assert_eq!(options.receivers, 3);
    assert_eq!(options.expiry, 60);
    assert!(!options.fail_on_data_loss);
    assert!(options.include_headers);
    assert_eq!(options.limits.max_bytes, 1000);
    assert_eq!(options.limits.max_backlog_bytes, 5000);
}

#[test]
fn a_refusal_names_the_option() {
    let cases = [
        ("url", "http://broker"),
        ("url", "mqtt://"),
        ("topics", ""),
        ("topics", "a,"),
        ("topics", "a/#/b"),
        ("topics", "a+"),
        ("topics", "$share/g/a"),
        ("qos", "3"),
        ("receivers", "0"),
        ("receivers", "257"),
        ("receivers", "x"),
        ("sessionExpirySeconds", "-1"),
        ("protocolVersion", "3.1"),
        ("failOnDataLoss", "maybe"),
        ("includeHeaders", "2"),
        ("inboxMaxBytes", "many"),
        ("inboxMaxDelay", "soon"),
        ("inboxMaxBacklogBytes", "-5"),
        ("requestTimeoutMs", "x"),
        ("reconnectTimeoutMs", "x"),
        ("tls", "perhaps"),
        ("tlsCaCertificate", "not a certificate"),
    ];
    for (name, value) in cases {
        let text = refused(&[(name, value)]);
        assert!(text.contains(name), "{name} = {value}: {text}");
    }
}

#[test]
fn topics_and_a_url_are_required() {
    let text = SourceOptions::parse(&map(&[])).err().unwrap().to_string();
    assert!(text.contains("topics"), "{text}");
    let only = BTreeMap::from([("topics".to_owned(), "a".to_owned())]);
    let text = SourceOptions::parse(&only).err().unwrap().to_string();
    assert!(text.contains("url"), "{text}");
}

#[test]
fn positions_are_refused_with_the_reason() {
    for name in [
        "startingOffsets",
        "startingTimestamp",
        "endingOffsets",
        "endingTimestamp",
        "maxOffsetsPerTrigger",
    ] {
        let text = refused(&[(name, "earliest")]);
        assert!(
            text.contains(name) && text.contains("no positions"),
            "{text}"
        );
    }
}

#[test]
fn an_unknown_option_is_refused_without_its_value() {
    let text = refused(&[("passphrase", "hunter2")]);
    assert!(text.contains("passphrase"), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
    let text = refused(&[("Topics", "x"), ("topics", "y")]);
    assert!(text.contains("more than once"), "{text}");
    // Options of the other direction are unknown too.
    assert!(refused(&[("retain", "true")]).contains("retain"));
    assert!(sink_refused(&[("receivers", "2")]).contains("receivers"));
}

#[test]
fn secrets_are_not_shown() {
    let options = source(&[
        ("topics", "a"),
        ("username", "someone"),
        ("password", "hunter2"),
    ]);
    assert!(!format!("{options:?}").contains("hunter2"));
    for more in [
        [("password", "hunter2"), ("qos", "7")],
        [("url", "mqtt://someone:hunter2@broker"), ("qos", "1")],
        [("tlsClientKey", "hunter2"), ("tls", "true")],
    ] {
        let text = refused(&more);
        assert!(!text.contains("hunter2"), "{text}");
    }
}

#[test]
fn several_receivers_need_mqtt_5() {
    let text = refused(&[("receivers", "2"), ("protocolVersion", "3.1.1")]);
    assert!(text.contains("receivers"), "{text}");
    let one = source(&[("topics", "a"), ("protocolVersion", "3.1.1")]);
    assert_eq!(one.connection.version, Version::V311);
}

#[test]
fn a_sink_has_a_topic_and_a_promise() {
    let options = SinkOptions::parse(&map(&[("topic", "a/b"), ("retain", "true")])).unwrap();
    assert_eq!(options.topic.as_deref(), Some("a/b"));
    assert_eq!(options.qos, Qos::AtLeastOnce);
    assert!(options.retain);
    // Without the option, the rows have the topic.
    assert!(SinkOptions::parse(&map(&[])).unwrap().topic.is_none());
    for (name, value) in [
        ("topic", "a/+"),
        ("topic", ""),
        ("qos", "0"),
        ("retain", "x"),
    ] {
        assert!(sink_refused(&[(name, value)]).contains(name));
    }
}

#[test]
fn a_plain_connection_is_asked_for_twice() {
    let text = refused(&[("url", "mqtt://broker")]);
    assert!(text.contains("not be encrypted"), "{text}");
    let text = refused(&[("tls", "false")]);
    assert!(text.contains("use `mqtt://`"), "{text}");
    let plain = [("topics", "a"), ("url", "mqtt://broker"), ("tls", "false")];
    assert!(source(&plain).connection.tls.is_none());
}

#[test]
fn a_source_that_tolerates_data_loss_may_lose_rows() {
    let fail = |value| source(&[("topics", "a"), ("failOnDataLoss", value)]).may_lose();
    assert!(!fail("true"));
    assert!(fail("false"));
}
