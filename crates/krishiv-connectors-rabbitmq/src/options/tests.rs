// SPDX-License-Identifier: Apache-2.0
//! Which options are accepted, and that a refusal names the option and shows no secret.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{QueueOptions, SinkOptions, Start, Starting, StreamOptions, Streams, reads_queue};

type Given<'a> = &'a [(&'a str, &'a str)];

const LOGIN: [(&str, &str); 2] = [("username", "me"), ("password", "hunter2")];
const AMQP: (&str, &str) = ("url", "amqps://broker");
const STREAM: (&str, &str) = ("url", "rabbitmq-stream+tls://broker");
const ORDERS: (&str, &str) = ("stream", "orders");

fn map(first: Given<'_>, more: Given<'_>) -> BTreeMap<String, String> {
    let all = LOGIN.iter().chain(first).chain(more);
    all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn queue(more: Given<'_>) -> krishiv_exec::Result<QueueOptions> {
    QueueOptions::parse(&map(&[AMQP, ("queue", "work")], more))
}

fn stream(more: Given<'_>) -> krishiv_exec::Result<StreamOptions> {
    StreamOptions::parse(&map(&[STREAM, ORDERS], more))
}

fn sink(more: Given<'_>) -> krishiv_exec::Result<SinkOptions> {
    SinkOptions::parse(&map(&[AMQP], more))
}

/// The refusal has all the texts and no password.
#[track_caller]
fn refused<T>(result: krishiv_exec::Result<T>, texts: &[&str]) {
    let error = result.err().expect("a refusal").to_string();
    for text in texts {
        assert!(error.contains(text), "`{text}` is not in: {error}");
    }
    assert!(!error.contains("hunter2"), "{error}");
}

#[test]
fn a_queue_needs_only_a_url_a_login_and_a_name() {
    let options = queue(&[]).unwrap();
    assert_eq!(options.queue, "work");
    assert_eq!(options.receivers, 1);
    assert!(!options.include_headers);
    assert_eq!(options.limits.max_bytes, 8 << 20);
    assert_eq!(options.limits.max_delay, Duration::from_millis(500));
    assert_eq!(options.limits.max_backlog_bytes, 1 << 30);
    let connection = options.connection;
    assert!(connection.tls.is_some());
    assert_eq!(connection.virtual_host, "/");
    assert_eq!(connection.timeout, Duration::from_secs(30));
    assert_eq!(connection.reconnect, Duration::from_secs(300));
    let servers: Vec<_> = connection
        .servers
        .iter()
        .map(|s| (&*s.host, s.port))
        .collect();
    assert_eq!(servers, [("broker", 5671)]);
}

#[test]
fn names_ignore_case_and_values_are_read() {
    let options = queue(&[
        ("RECEIVERS", "3"),
        ("includeheaders", "TRUE"),
        ("inboxmaxbytes", "1000"),
        ("InboxMaxDelay", "20"),
        ("inboxMaxBacklogBytes", "5000"),
        ("virtualhost", "shop"),
        ("requestTimeoutMs", "7"),
        ("reconnectTimeoutMs", "9"),
    ])
    .unwrap();
    assert_eq!(options.receivers, 3);
    assert!(options.include_headers);
    assert_eq!(options.limits.max_bytes, 1000);
    assert_eq!(options.limits.max_delay, Duration::from_millis(20));
    assert_eq!(options.limits.max_backlog_bytes, 5000);
    assert_eq!(options.connection.virtual_host, "shop");
    assert_eq!(options.connection.timeout, Duration::from_millis(7));
    assert_eq!(options.connection.reconnect, Duration::from_millis(9));
}

#[test]
fn a_stream_starts_at_its_end_unless_told_otherwise() {
    let options = stream(&[]).unwrap();
    assert!(matches!(&options.streams, Streams::One(name) if name == "orders"));
    assert!(options.advertised && options.fail_on_data_loss && !options.include_headers);
    assert_eq!(options.max_offsets, None);
    assert!(matches!(options.start, Starting::All(Start::Latest)));
    assert_eq!(options.connection.servers[0].port, 5551);

    let start = |more: Given<'_>| stream(more).unwrap().start;
    let all = |more: Given<'_>| match start(more) {
        Starting::All(start) => start,
        Starting::Splits(_) => panic!("one start for all"),
    };
    assert!(matches!(
        all(&[("startingOffsets", "Earliest")]),
        Start::Earliest
    ));
    assert!(matches!(
        all(&[("startingTimestamp", "1500")]),
        Start::Time(1500)
    ));
    let json = r#"{"a": 5, "b": "earliest", "c": "18446744073709551615"}"#;
    let Starting::Splits(splits) = start(&[("startingOffsets", json)]) else {
        panic!("a start for each stream");
    };
    assert!(matches!(splits["a"], Start::At(5)));
    assert!(matches!(splits["b"], Start::Earliest));
    assert!(matches!(splits["c"], Start::At(u64::MAX)));
}

#[test]
fn a_batch_read_covers_the_whole_stream_unless_told_otherwise() {
    let all = |more: Given<'_>| StreamOptions::parse_batch(&map(&[STREAM, ORDERS], more));
    let (options, end) = all(&[]).unwrap();
    assert!(matches!(options.start, Starting::All(Start::Earliest)));
    assert!(matches!(end, Starting::All(Start::Latest)));
    let (_, end) = all(&[("endingOffsets", r#"{"orders": 9}"#)]).unwrap();
    assert!(matches!(end, Starting::Splits(s) if matches!(s["orders"], Start::At(9))));
    refused(
        all(&[("startingOffsets", "latest")]),
        &["startingOffsets", "`earliest`"],
    );
    refused(
        all(&[("endingOffsets", "earliest")]),
        &["endingOffsets", "`latest`"],
    );
    refused(
        all(&[("maxOffsetsPerTrigger", "5")]),
        &["maxOffsetsPerTrigger", "streaming"],
    );
}

#[test]
fn a_start_that_cannot_be_read_is_refused() {
    for wrong in [
        "",
        "soon",
        "{}",
        "[1]",
        r#"{"a": -1}"#,
        r#"{"a": 1.5}"#,
        r#"{"a": null}"#,
    ] {
        refused(
            stream(&[("startingOffsets", wrong)]),
            &["startingOffsets", "must be"],
        );
    }
    for wrong in ["", "-1", "today"] {
        refused(
            stream(&[("startingTimestamp", wrong)]),
            &["startingTimestamp", "milliseconds"],
        );
    }
    let both = [("startingTimestamp", "1"), ("startingOffsets", "earliest")];
    refused(
        stream(&both),
        &["startingTimestamp", "`startingOffsets` is also given"],
    );
}

#[test]
fn a_read_names_one_queue_or_stream() {
    let of = |more: Given<'_>| reads_queue(&map(&[], more));
    assert!(of(&[("Queue", "a")]).unwrap());
    assert!(!of(&[("stream", "a")]).unwrap());
    assert!(!of(&[("superstream", "a")]).unwrap());
    refused(of(&[]), &["`queue`", "`stream`", "`superStream`"]);
    refused(of(&[("queue", "a"), ("stream", "a")]), &["only one"]);
    refused(
        StreamOptions::parse(&map(&[AMQP], &[("queue", "a")])),
        &["queue", "streaming query"],
    );
    let long = "x".repeat(256);
    for name in ["", &long] {
        refused(
            QueueOptions::parse(&map(&[AMQP], &[("queue", name)])),
            &["queue", "255"],
        );
    }
}

#[test]
fn an_option_of_the_other_kind_is_refused() {
    for name in [
        "startingOffsets",
        "startingTimestamp",
        "failOnDataLoss",
        "maxOffsetsPerTrigger",
    ] {
        refused(queue(&[(name, "1")]), &[name, "a queue has no positions"]);
    }
    for name in [
        "receivers",
        "inboxMaxBytes",
        "inboxMaxDelay",
        "inboxMaxBacklogBytes",
    ] {
        refused(stream(&[(name, "1")]), &[name, "a queue only"]);
    }
    for name in ["endingOffsets", "endingTimestamp"] {
        refused(stream(&[(name, "1")]), &[name, "batch read"]);
    }
    for name in [
        "queue",
        "stream",
        "superStream",
        "receivers",
        "includeHeaders",
    ] {
        refused(sink(&[(name, "1")]), &[name, "reading only"]);
    }
}

#[test]
fn an_unknown_or_repeated_option_is_refused_without_its_value() {
    refused(queue(&[("passwort", "hunter2")]), &["passwort"]);
    refused(stream(&[("passwort", "hunter2")]), &["passwort"]);
    refused(sink(&[("passwort", "hunter2")]), &["passwort"]);
    refused(queue(&[("PASSWORD", "hunter2")]), &["more than once"]);
}

#[test]
fn values_out_of_range_are_refused() {
    for (name, rule) in [
        ("receivers", "whole number above 0"),
        ("inboxMaxBytes", "size from 1 byte to 1g"),
        ("inboxMaxDelay", "time from 1ms to 1h"),
        ("requestTimeoutMs", "whole number above 0"),
    ] {
        for wrong in ["0", "-1", "", "many"] {
            refused(
                queue(&[(name, wrong)]),
                &[name, rule, &format!("'{wrong}'")],
            );
        }
    }
    refused(
        queue(&[("receivers", "257")]),
        &["receivers", "at most 256", "'257'"],
    );
    refused(
        queue(&[("reconnectTimeoutMs", "86400001")]),
        &["reconnectTimeoutMs", "one day", "'86400001'"],
    );
    refused(
        queue(&[("includeHeaders", "yes")]),
        &["includeHeaders", "`true` or `false`", "'yes'"],
    );
}

#[test]
fn an_unencrypted_connection_must_be_asked_for() {
    let plain = ("url", "amqp://broker");
    refused(queue(&[plain]), &["url", "`amqps://`", "`tls`"]);
    let options = queue(&[plain, ("tls", "false")]).unwrap();
    assert!(options.connection.tls.is_none());
    assert_eq!(options.connection.servers[0].port, 5672);
    refused(queue(&[("tls", "false")]), &["url", "`amqp://`"]);
    let ca = ("tlsCaCertificate", "x");
    refused(queue(&[plain, ("tls", "false"), ca]), &["tlsCaCertificate"]);
}

#[test]
fn a_url_is_for_one_protocol_and_shows_no_password() {
    refused(queue(&[STREAM]), &["url", "`amqps://`"]);
    refused(stream(&[AMQP]), &["url", "`rabbitmq-stream+tls://`"]);
    for wrong in [
        "amqps://me:hunter2@broker",
        "broker",
        "http://broker",
        "amqps://",
        "amqps://b/v",
    ] {
        refused(queue(&[("url", wrong)]), &["url"]);
    }
    refused(
        QueueOptions::parse(&map(&[], &[("queue", "a")])),
        &["url", "required"],
    );
}

#[test]
fn a_login_is_complete() {
    let of = |given: Given<'_>| {
        let all = [AMQP, ("queue", "a")];
        let all = all.iter().chain(given);
        QueueOptions::parse(
            &all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    };
    refused(of(&[]), &["username", "client certificate"]);
    refused(
        of(&[("username", "me")]),
        &["password", "`username` needs it"],
    );
    refused(
        of(&[("password", "hunter2")]),
        &["username", "`password` needs it"],
    );
    let certificate = ("tlsClientCertificate", "c");
    let key = ("tlsClientKey", "hunter2");
    refused(of(&[certificate]), &["tlsClientKey"]);
    refused(of(&[key]), &["tlsClientCertificate"]);
    // The name of a file is refused here, not at the first connection.
    refused(of(&[certificate, key]), &["tlsClientCertificate", "PEM"]);
    let pem = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    let certificate = ("tlsClientCertificate", pem);
    refused(
        of(&[certificate, key, ("tlsCaCertificate", "/etc/ca.pem")]),
        &["tlsCaCertificate", "PEM"],
    );
    assert!(
        of(&[certificate, key])
            .unwrap()
            .connection
            .login
            .user
            .is_none()
    );
}

#[test]
fn a_write_needs_no_exchange() {
    let options = sink(&[]).unwrap();
    assert_eq!((options.exchange.as_str(), options.routing_key), ("", None));
    let options = sink(&[("Exchange", "e"), ("routingKey", "")]).unwrap();
    assert_eq!(
        (options.exchange.as_str(), options.routing_key.as_deref()),
        ("e", Some(""))
    );
    let long = "x".repeat(256);
    refused(sink(&[("exchange", &long)]), &["exchange", "255"]);
    refused(sink(&[("routingKey", &long)]), &["routingKey", "255"]);
}
