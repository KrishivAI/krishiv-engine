// SPDX-License-Identifier: Apache-2.0
//! Which options are accepted, and that a refusal names the option and shows no secret.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{Kind, SinkOptions, SourceOptions, full_name};
use crate::auth::Login;
use crate::auth::tests::key_file;

const LOGIN: (&str, &str) = ("applicationDefaultCredentials", "true");
const SUBSCRIPTION: (&str, &str) = ("subscription", "projects/p-1/subscriptions/orders");

fn map(options: &[(&str, &str)]) -> BTreeMap<String, String> {
    let options = options.iter();
    options
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn source(options: &[(&str, &str)]) -> SourceOptions {
    SourceOptions::parse(&map(options)).unwrap()
}

/// The text of the refusal of a source with these options.
fn refused(options: &[(&str, &str)]) -> String {
    let error = SourceOptions::parse(&map(options)).err().unwrap();
    format!("{error} {error:?}")
}

#[test]
fn a_source_needs_a_subscription_and_a_login() {
    let options = source(&[SUBSCRIPTION, LOGIN]);
    assert_eq!(options.subscription, SUBSCRIPTION.1);
    assert_eq!(options.receivers, 1);
    assert!(!options.include_headers && options.connection.tls);
    assert_eq!(options.connection.node.host, "pubsub.googleapis.com");
    assert_eq!(options.connection.node.port, 443);
    assert!(refused(&[LOGIN]).contains("subscription"));
    assert!(refused(&[SUBSCRIPTION]).contains("serviceAccountKey"));
}

#[test]
fn names_ignore_case_and_values_are_read() {
    let options = source(&[
        ("PROJECTID", "p-1"),
        ("Subscription", "orders"),
        ("ENDPOINT", "http://localhost:8085"),
        ("receivers", "4"),
        ("includeheaders", "TRUE"),
        ("inboxMaxBytes", "1000"),
        ("requesttimeoutms", "7"),
        ("reconnectTimeoutMs", "9"),
    ]);
    assert_eq!(options.subscription, SUBSCRIPTION.1);
    assert_eq!((options.receivers, options.include_headers), (4, true));
    assert_eq!(options.limits.max_bytes, 1000);
    let connection = options.connection;
    assert!(!connection.tls && connection.node.port == 8085);
    assert_eq!(connection.timeout, Duration::from_millis(7));
    assert_eq!(connection.reconnect, Duration::from_millis(9));
}

#[test]
fn a_refusal_names_the_option() {
    let cases = [
        ("receivers", "0"),
        ("receivers", "257"),
        ("includeHeaders", "yes"),
        ("inboxMaxBytes", "-1"),
        ("requestTimeoutMs", "0"),
        ("reconnectTimeoutMs", "86400001"),
        ("projectId", "a/b"),
        ("endpoint", "ftp://localhost"),
        ("startingOffsets", "earliest"),
        ("startingTimestamp", "1"),
        ("maxOffsetsPerTrigger", "1"),
        ("topic", "orders"),
    ];
    for (name, value) in cases {
        let text = refused(&[SUBSCRIPTION, LOGIN, (name, value)]);
        assert!(text.contains(name), "{name}: {text}");
    }
}

#[test]
fn an_unknown_option_is_refused_without_its_value() {
    let text = refused(&[SUBSCRIPTION, LOGIN, ("privateKey", "hunter2")]);
    assert!(text.to_lowercase().contains("privatekey") && !text.contains("hunter2"));
}

#[test]
fn tls_needs_exactly_one_login_and_plain_text_none() {
    let key = key_file();
    let key = ("serviceAccountKey", key.as_str());
    let login = |options: &[(&str, &str)]| source(options).connection.login;
    assert!(matches!(
        login(&[SUBSCRIPTION, key]),
        Login::ServiceAccount(_)
    ));
    assert!(matches!(
        login(&[SUBSCRIPTION, LOGIN]),
        Login::ApplicationDefault
    ));
    assert!(refused(&[SUBSCRIPTION, LOGIN, key]).contains(LOGIN.0));
    let plain = ("endpoint", "http://localhost:8085");
    assert!(matches!(login(&[SUBSCRIPTION, plain]), Login::None));
    assert!(refused(&[SUBSCRIPTION, plain, LOGIN]).contains(LOGIN.0));
    let text = refused(&[SUBSCRIPTION, plain, key]);
    assert!(text.contains(key.0) && !text.contains("PRIVATE KEY"));
}

#[test]
fn secrets_are_not_shown() {
    let text = refused(&[SUBSCRIPTION, ("serviceAccountKey", "hunter2")]);
    assert!(text.contains("serviceAccountKey") && !text.contains("hunter2"));
    let key = key_file();
    let options = source(&[SUBSCRIPTION, ("serviceAccountKey", &key)]);
    assert!(!format!("{options:?}").contains("PRIVATE KEY"));
}

#[test]
fn a_name_is_full_or_has_a_project() {
    let topic = |text, project| full_name(text, Kind::Topic, project);
    let full = "projects/p-1/topics/orders";
    assert_eq!(topic("orders", Some("p-1")).as_deref(), Some(full));
    assert_eq!(topic(full, Some("other")).as_deref(), Some(full));
    let wrong = [
        "",
        "a b",
        "projects/p-1/subscriptions/orders",
        "projects/p-1/topics/",
        "projects//topics/orders",
        "topics/orders",
    ];
    for name in wrong {
        assert_eq!(topic(name, Some("p-1")), None, "{name}");
    }
    assert_eq!(topic("orders", None), None);
}

#[test]
fn a_sink_has_a_topic_or_takes_the_column() {
    let sink = |more: &[(&str, &str)]| SinkOptions::parse(&map(more));
    let options = sink(&[LOGIN, ("projectId", "p-1"), ("topic", "orders")]).unwrap();
    assert_eq!(options.topic.as_deref(), Some("projects/p-1/topics/orders"));
    let options = sink(&[LOGIN]).unwrap();
    assert!(options.topic.is_none() && options.project.is_none());
    for (name, value) in [("topic", "a/b"), ("receivers", "2"), ("subscription", "s")] {
        let error = sink(&[LOGIN, (name, value)]).err().unwrap();
        assert!(error.to_string().contains(name), "{error}");
    }
}
