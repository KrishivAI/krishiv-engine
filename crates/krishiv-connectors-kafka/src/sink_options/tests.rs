// SPDX-License-Identifier: Apache-2.0
//! The options of the Kafka sink and what each refuses.
use super::*;

fn parse(extra: &[(&str, &str)], exactly_once: bool) -> Result<SinkOptions> {
    let mut options = BTreeMap::from([(
        "kafka.bootstrap.servers".to_owned(),
        "broker-one:9092".to_owned(),
    )]);
    options.extend(
        extra
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
    );
    SinkOptions::parse(&options, exactly_once, &crate::testing::context())
}

fn message(extra: &[(&str, &str)], exactly_once: bool) -> String {
    parse(extra, exactly_once).unwrap_err().to_string()
}

#[test]
fn the_defaults() {
    let o = parse(&[], true).unwrap();
    assert_eq!(o.topic, None);
    assert_eq!(o.progress_topic, None);
    assert_eq!(o.transaction_timeout, Duration::from_secs(900));
    assert_eq!(o.progress_read_timeout, Duration::from_secs(960));
    assert_eq!((o.progress_replication, o.progress_min_isr), (3, 2));
}

#[test]
fn names_are_case_insensitive_and_topics_trimmed() {
    let o = parse(
        &[
            ("TOPIC", " out "),
            ("Kafka.Transaction.Timeout.Ms", "5000"),
            ("krishiv.progresstopic", " marks "),
            ("krishiv.progressTopic.replicationFactor", "1"),
        ],
        true,
    )
    .unwrap();
    assert_eq!(o.topic.as_deref(), Some("out"));
    assert_eq!(o.progress_topic.as_deref(), Some("marks"));
    assert_eq!(o.transaction_timeout, Duration::from_secs(5));
    assert_eq!((o.progress_replication, o.progress_min_isr), (1, 1));
}

#[test]
fn spark_refuses_the_serializers() {
    assert!(message(&[("kafka.key.serializer", "x")], false).contains(
        "Kafka option 'key.serializer' is not supported as keys are serialized with ByteArraySerializer."
    ));
    assert!(message(&[("kafka.value.serializer", "x")], false).contains(
        "Kafka option 'value.serializer' is not supported as value are serialized with ByteArraySerializer."
    ));
}

#[test]
fn what_breaks_the_guarantee_is_refused_only_for_exactly_once() {
    for option in [("kafka.enable.idempotence", "false"), ("kafka.acks", "1")] {
        let kept = parse(&[option], false).unwrap();
        let name = option.0.trim_start_matches("kafka.");
        assert_eq!(kept.client.get(name), Some(option.1), "{option:?}");
        assert!(message(&[option], true).contains(option.0));
    }
    assert!(parse(&[("kafka.acks", "-1")], true).is_ok());
    assert!(message(&[("kafka.transactional.id", "mine")], false).contains("transactional ids"));
}

#[test]
fn bad_numbers_and_a_missing_server_are_refused() {
    assert!(message(&[("kafka.transaction.timeout.ms", "0")], true).contains("above 0"));
    assert!(message(&[("krishiv.progressReadTimeoutMs", "3000000000")], true).contains("at most"));
    assert!(
        message(&[("krishiv.progressTopic.replicationFactor", "0")], true).contains("from 1 to")
    );
    let text = message(
        &[
            ("krishiv.progressTopic.replicationFactor", "1"),
            ("krishiv.progressTopic.minInsyncReplicas", "2"),
        ],
        true,
    );
    assert!(text.contains("is above"), "{text}");
    let text = message(&[("kafka.transaction.timeout.ms", "s3cr3t")], true);
    assert!(!text.contains("s3cr3t"), "{text}");
    let none = SinkOptions::parse(&BTreeMap::new(), false, &crate::testing::context()).unwrap_err();
    assert!(none.to_string().contains("configuring Kafka producer"));
}

/// A row in the progress topic would read as a damaged mark at the next start.
#[test]
fn rows_and_marks_need_two_topics() {
    let same = [("topic", " marks "), ("krishiv.progressTopic", "marks")];
    let refused = message(&same, true);
    assert!(refused.contains("need two topics"), "{refused}");
    // At least once there are no marks.
    assert!(parse(&same, false).is_ok());
    let other = [("topic", "rows"), ("krishiv.progressTopic", "marks")];
    assert!(parse(&other, true).is_ok());
}

#[test]
fn acks_0_is_noticed() {
    assert!(!parse(&[], false).unwrap().unacknowledged);
    assert!(!parse(&[("kafka.acks", "1")], false).unwrap().unacknowledged);
    assert!(
        parse(&[("kafka.acks", " 0")], false)
            .unwrap()
            .unacknowledged
    );
}
