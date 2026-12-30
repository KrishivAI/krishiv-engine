// SPDX-License-Identifier: Apache-2.0
//! What each option takes, and which errors name it.

use super::*;

fn map(options: &[(&str, &str)]) -> BTreeMap<String, String> {
    let url = ("serviceUrl", "pulsar+ssl://broker:6651");
    let all = std::iter::once(&url).chain(options);
    all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn parse(options: &[(&str, &str)]) -> Result<PulsarOptions> {
    PulsarOptions::parse(&map(options))
}

fn refused(options: &[(&str, &str)]) -> String {
    parse(options).unwrap_err().to_string()
}

const TOPIC: (&str, &str) = ("topic", "orders");

#[test]
fn names_ignore_case_and_the_rest_has_defaults() {
    let options = parse(&[("TOPIC", "orders"), ("INCLUDEHEADERS", "true")]).unwrap();
    let Topics::Named(topics) = &options.topics else {
        panic!("not a list");
    };
    assert_eq!(topics[..], ["persistent://public/default/orders"]);
    assert!(options.include_headers && options.fail_on_data_loss);
    assert!(options.max_offsets_per_trigger.is_none());
}

#[test]
fn topics_are_named_in_exactly_one_way() {
    let two = parse(&[("topics", "a, t/n/b")]).unwrap();
    let Topics::Named(topics) = &two.topics else {
        panic!("not a list");
    };
    let expected = ["persistent://public/default/a", "persistent://t/n/b"];
    assert_eq!(topics[..], expected);
    let pattern = parse(&[("topicsPattern", "t/n/a.*")]).unwrap();
    assert!(matches!(&pattern.topics, Topics::Pattern { namespace, .. } if namespace == "t/n"));

    refused(&[]);
    refused(&[TOPIC, ("topics", "a")]);
    for (name, value) in [
        ("topic", "non-persistent://public/default/a"),
        ("topic", ""),
        ("topics", "a,,b"),
        ("topicsPattern", "t/n/("),
    ] {
        let error = refused(&[(name, value)]);
        assert!(error.contains(name), "{error}");
    }
}

#[test]
fn a_start_is_a_word_a_time_or_a_list() {
    let start = |value| parse(&[TOPIC, ("startingOffsets", value)]);
    assert!(matches!(
        start("earliest").unwrap().starting,
        Starting::All(_)
    ));
    assert!(matches!(
        start("LATEST").unwrap().starting,
        Starting::All(_)
    ));
    let list = start(r#"{"orders":"5:1","users":"earliest"}"#).unwrap();
    let Starting::Splits(list) = list.starting else {
        panic!("not a list");
    };
    let names: Vec<_> = list.keys().map(String::as_str).collect();
    let expected = [
        "persistent://public/default/orders",
        "persistent://public/default/users",
    ];
    assert_eq!(names, expected);
    for bad in ["", "17", "{}", "[]", r#"{"orders":5}"#, r#"{"orders":"x"}"#] {
        let error = refused(&[TOPIC, ("startingOffsets", bad)]);
        assert!(error.contains("startingOffsets"), "{error}");
    }

    parse(&[TOPIC, ("startingTimestamp", "1000")]).unwrap();
    refused(&[TOPIC, ("startingTimestamp", "yesterday")]);
    refused(&[
        TOPIC,
        ("startingTimestamp", "1"),
        ("startingOffsets", "latest"),
    ]);
}

#[test]
fn a_bad_value_and_an_unknown_name_are_named() {
    for (name, value) in [
        ("failOnDataLoss", "maybe"),
        ("maxOffsetsPerTrigger", "0"),
        ("receiverQueueSize", "0"),
        ("requestTimeoutMs", "soon"),
        ("includeHeaders", "1.5"),
        ("noSuchOption", "x"),
    ] {
        let error = refused(&[TOPIC, (name, value)]).to_lowercase();
        assert!(error.contains(&name.to_lowercase()), "{error}");
    }
}

#[test]
fn plain_text_needs_consent() {
    let with = |url: &str, tls: &[(&str, &str)]| {
        let mut options = map(&[TOPIC]);
        options.insert("serviceUrl".to_owned(), url.to_owned());
        options.extend(map(tls).into_iter().filter(|(k, _)| k != "serviceUrl"));
        PulsarOptions::parse(&options)
    };
    let error = with("pulsar://broker", &[]).unwrap_err().to_string();
    assert!(error.contains("tls"), "{error}");
    with("pulsar://broker", &[("tls", "false")]).unwrap();
    with("http://broker", &[]).unwrap_err();
}

#[test]
fn a_secret_is_in_no_text() {
    let options = parse(&[TOPIC, ("token", "hunter2")]).unwrap();
    assert!(!format!("{options:?}").contains("hunter2"));
    let error = refused(&[TOPIC, ("token", "hunter2"), ("failOnDataLoss", "x")]);
    assert!(!error.contains("hunter2"), "{error}");
}

#[test]
fn a_batch_read_has_an_end() {
    let batch = |options: &[_]| PulsarOptions::parse_batch(&map(options));
    batch(&[TOPIC]).unwrap();
    batch(&[TOPIC, ("endingOffsets", "latest")]).unwrap();
    batch(&[TOPIC, ("endingOffsets", "earliest")]).unwrap_err();
    batch(&[TOPIC, ("startingOffsets", "latest")]).unwrap_err();
    batch(&[TOPIC, ("maxOffsetsPerTrigger", "5")]).unwrap_err();
    refused(&[TOPIC, ("endingOffsets", "latest")]);
}

#[test]
fn writing_has_its_own_options() {
    let sink = |options: &[_]| SinkOptions::parse(&map(options));
    let options = sink(&[]).unwrap();
    assert!(options.topic.is_none() && !options.chunking && options.schema.is_none());
    assert_eq!(options.delivery_timeout, Duration::from_secs(120));
    sink(&[("schemaType", "json"), ("schemaDefinition", "{}")]).unwrap();
    for (name, value) in [
        ("compression", "brotli"),
        ("schemaType", "thrift"),
        ("deliveryTimeoutMs", "0"),
        ("startingOffsets", "latest"),
    ] {
        let error = sink(&[TOPIC, (name, value)]).unwrap_err().to_string();
        assert!(error.contains(name), "{error}");
    }
}
