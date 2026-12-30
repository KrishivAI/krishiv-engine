// SPDX-License-Identifier: Apache-2.0
//! The sink against the in-memory broker of `crate::fake`, which records what it was sent.

use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{ArrayRef, BinaryArray, Int32Array, NullArray, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_common::error::ErrorClass;

use super::*;
use crate::fake::{Fake, Fault, Kind, scope};
use crate::packet::Qos;

const TOPIC: (&str, &str) = ("topic", "orders");

fn writer(fake: &Fake, options: &[(&str, &str)]) -> MqttWriter {
    let id = SinkId::parse("s").unwrap();
    MqttSink::try_new(id, &fake.options(options), scope())
        .unwrap()
        .task_writer(0)
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Batch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    Batch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap())
}

fn values(texts: &[&str]) -> Batch {
    let texts: Vec<_> = texts.iter().copied().map(Some).collect();
    batch(vec![("value", strings(&texts))])
}

/// Writes one epoch.
async fn write(writer: &mut MqttWriter, batch: &Batch) -> Result<PreparedTxn> {
    writer.write(batch).await?;
    writer.prepare(EpochId(1)).await
}

/// The messages the broker has, as text.
fn payloads(fake: &Fake) -> Vec<String> {
    let state = fake.state();
    let texts = state.published.iter();
    texts
        .map(|m| String::from_utf8(m.payload.to_vec()).unwrap())
        .collect()
}

/// The error of an epoch that must fail.
async fn failure(fake: &Fake, options: &[(&str, &str)], batch: &Batch) -> KrishivError {
    let result = write(&mut writer(fake, options), batch).await;
    result.err().unwrap()
}

#[tokio::test]
async fn rows_are_messages_in_order() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC, ("retain", "true")]);
    let txn = write(&mut writer, &values(&["a", "", "c"])).await.unwrap();
    assert_eq!(txn.payload, TxnPayload::None);
    assert_eq!(payloads(&fake), ["a", "", "c"]);
    let state = fake.state();
    for message in &state.published {
        assert_eq!(message.topic, "orders");
        assert_eq!(message.qos, Qos::AtLeastOnce);
        assert!(message.retain && !message.dup);
    }
    let (client, clean, ..) = &state.connects[0];
    assert!(client.starts_with("krishiv-sink-") && *clean);
}

#[tokio::test]
async fn columns_give_topic_content_type_and_headers() {
    let fake = Fake::start().await;
    let fields = vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ];
    let pair = StructBuilder::from_fields(fields, 2);
    let mut headers = ListBuilder::new(pair);
    for (key, value) in [("k", "1"), ("k", "2")] {
        let pair = headers.values();
        let keys = pair.field_builder::<StringBuilder>(0).unwrap();
        keys.append_value(key);
        let values = pair.field_builder::<BinaryBuilder>(1).unwrap();
        values.append_value(value);
        pair.append(true);
    }
    headers.append(true);
    headers.append(false);
    let rows = batch(vec![
        (
            "Value",
            Arc::new(BinaryArray::from(vec![&b"\xff\x00"[..], b"b"])),
        ),
        ("topic", strings(&[Some("x/1"), Some("x/2")])),
        ("contentType", strings(&[Some("text/plain"), None])),
        ("headers", Arc::new(headers.finish())),
    ]);
    write(&mut writer(&fake, &[]), &rows).await.unwrap();
    let state = fake.state();
    let [first, second] = &state.published[..] else {
        panic!("{:?}", state.published);
    };
    assert_eq!(
        (first.topic.as_str(), &first.payload[..]),
        ("x/1", &b"\xff\x00"[..])
    );
    assert_eq!(first.properties.content_type.as_deref(), Some("text/plain"));
    let pair = |k: &str, v: &str| (k.to_owned(), v.to_owned());
    assert_eq!(first.properties.user, [pair("k", "1"), pair("k", "2")]);
    assert_eq!(
        (second.topic.as_str(), &second.payload[..]),
        ("x/2", &b"b"[..])
    );
    assert_eq!(second.properties, Properties::default());
}

#[tokio::test]
async fn the_option_wins_over_the_column() {
    let fake = Fake::start().await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("topic", strings(&[None])),
    ]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    assert_eq!(fake.state().published[0].topic, "orders");
}

#[tokio::test]
async fn an_older_protocol_writes_plain_messages() {
    let fake = Fake::with(Version::V311).await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("contentType", strings(&[None])),
        ("headers", Arc::new(NullArray::new(1))),
    ]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    assert_eq!(payloads(&fake), ["a"]);

    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("contentType", strings(&[Some("text/plain")])),
    ]);
    let error = failure(&fake, &[TOPIC], &rows).await;
    assert!(error.to_string().contains("protocolVersion"), "{error}");
}

#[tokio::test]
async fn rows_that_are_no_messages_are_refused() {
    let fake = Fake::start().await;
    let one = || strings(&[Some("secret")]);
    let numbers = || Arc::new(Int32Array::from(vec![7])) as ArrayRef;
    let cases = [
        (vec![("other", one())], "value"),
        (vec![("value", one())], "topic"),
        (vec![("value", strings(&[None])), ("topic", one())], "NULL"),
        (vec![("value", one()), ("topic", strings(&[None]))], "NULL"),
        (
            vec![("value", one()), ("topic", strings(&[Some("secret/+")]))],
            "topic",
        ),
        (
            vec![("value", one()), ("topic", strings(&[Some("")]))],
            "topic",
        ),
        (vec![("value", numbers()), ("topic", one())], "value"),
        (vec![("value", one()), ("topic", numbers())], "topic"),
        (
            vec![
                ("value", one()),
                ("topic", one()),
                ("contentType", numbers()),
            ],
            "contentType",
        ),
        (
            vec![("value", one()), ("topic", one()), ("headers", numbers())],
            "headers",
        ),
    ];
    for (columns, part) in cases {
        let error = failure(&fake, &[], &batch(columns)).await;
        assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
        let text = error.to_string();
        assert!(text.contains(part) && !text.contains("secret"), "{text}");
    }
    assert!(fake.state().published.is_empty());
}

#[tokio::test]
async fn an_unanswered_message_is_sent_again() {
    let fake = Fake::start().await;
    fake.fault(Kind::Publish, Fault::Unanswered);
    let mut writer = writer(&fake, &[TOPIC]);
    write(&mut writer, &values(&["a", "b"])).await.unwrap();
    assert!(fake.faultless());
    let mut found = payloads(&fake);
    // The broker had the first one already: at least once.
    assert!(found.len() > 2, "{found:?}");
    found.sort();
    found.dedup();
    assert_eq!(found, ["a", "b"]);
}

#[tokio::test]
async fn lost_connections_lose_no_message() {
    for qos in ["1", "2"] {
        let fake = Fake::start().await;
        fake.fault(Kind::Connect, Fault::Lost);
        fake.fault(Kind::Publish, Fault::Lost);
        if qos == "2" {
            fake.fault(Kind::PubRel, Fault::Unanswered);
            fake.fault(Kind::PubRel, Fault::Lost);
        }
        let texts: Vec<String> = (0..500).map(|n| format!("{n:03}")).collect();
        let rows: Vec<&str> = texts.iter().map(String::as_str).collect();
        let mut writer = writer(&fake, &[TOPIC, ("qos", qos)]);
        write(&mut writer, &values(&rows)).await.unwrap();
        assert!(fake.faultless());
        let mut found = payloads(&fake);
        found.sort();
        found.dedup();
        assert_eq!(found, texts, "qos {qos}");
    }
}

#[tokio::test]
async fn qos_2_without_a_fault_writes_once() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC, ("qos", "2")]);
    write(&mut writer, &values(&["a", "b"])).await.unwrap();
    assert_eq!(payloads(&fake), ["a", "b"]);
    assert_eq!(fake.state().published[0].qos, Qos::ExactlyOnce);
}

#[tokio::test]
async fn a_broker_with_a_small_window_gets_everything() {
    let fake = Fake::start().await;
    fake.state().server.receive_maximum = Some(1);
    let mut writer = writer(&fake, &[TOPIC]);
    write(&mut writer, &values(&["a", "b", "c"])).await.unwrap();
    assert_eq!(payloads(&fake), ["a", "b", "c"]);
}

#[tokio::test]
async fn limits_of_the_broker_are_errors() {
    let fake = Fake::start().await;
    fake.state().server.maximum_qos = Some(1);
    let error = failure(&fake, &[TOPIC, ("qos", "2")], &values(&["a"])).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    fake.state().server = Properties {
        retain_available: Some(false),
        ..Properties::default()
    };
    let error = failure(&fake, &[TOPIC, ("retain", "true")], &values(&["a"])).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    fake.state().server = Properties {
        maximum_packet_size: Some(20),
        ..Properties::default()
    };
    let error = failure(&fake, &[TOPIC], &values(&["more than twenty bytes"])).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    assert!(fake.state().published.is_empty());
}

#[tokio::test]
async fn a_refused_message_fails_the_epoch_and_the_writer() {
    let fake = Fake::start().await;
    // Not authorized.
    fake.fault(Kind::Publish, Fault::Code(0x87));
    let mut writer = writer(&fake, &[TOPIC]);
    let error = write(&mut writer, &values(&["a"])).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    // Rows were lost, so the writer cannot go on.
    assert!(write(&mut writer, &values(&["b"])).await.is_err());
    assert!(payloads(&fake).is_empty());
}

#[tokio::test]
async fn a_refused_login_does_not_show_the_password() {
    let fake = Fake::start().await;
    // Bad user name or password.
    fake.fault(Kind::Connect, Fault::Code(0x86));
    let login = [TOPIC, ("username", "me"), ("password", "hunter2")];
    let error = failure(&fake, &login, &values(&["a"])).await;
    assert!(!format!("{error:?} {error}").contains("hunter2"));
    let state = fake.state();
    assert_eq!(
        state.connects.len(),
        1,
        "a refused login is not tried again"
    );
    let (_, _, user, password) = &state.connects[0];
    assert_eq!(user.as_deref(), Some("me"));
    assert_eq!(password.as_deref(), Some(&b"hunter2"[..]));
}

#[tokio::test]
async fn a_broker_that_is_away_is_a_timeout() {
    let fake = Fake::start().await;
    let options = [TOPIC, ("reconnectTimeoutMs", "200")];
    let mut writer = writer(&fake, &options);
    drop(fake);
    let error = write(&mut writer, &values(&["a"])).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
}

#[tokio::test]
async fn an_empty_epoch_makes_no_connection() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC]);
    write(&mut writer, &values(&[])).await.unwrap();
    assert!(fake.state().connects.is_empty());
}

#[test]
fn it_promises_at_least_once() {
    let options = [("url", "mqtts://broker"), TOPIC];
    let options = options.map(|(k, v)| (k.to_owned(), v.to_owned()));
    let id = SinkId::parse("s").unwrap();
    let sink = MqttSink::try_new(id, &options.into(), scope()).unwrap();
    assert!(matches!(sink.delivery(), Delivery::AtLeastOnceRow));
}

#[tokio::test]
async fn the_bytes_that_wait_include_the_properties() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC]);
    let long = "t".repeat(LONGEST_TEXT);
    let count = FLUSH_BYTES / LONGEST_TEXT + 1;
    let rows = batch(vec![
        ("value", strings(&vec![Some("v"); count])),
        ("contentType", strings(&vec![Some(long.as_str()); count])),
    ]);
    writer.write(&rows).await.unwrap();
    // Sent before the epoch ends, though the payloads alone are far below the limit.
    assert!(!payloads(&fake).is_empty());
}

#[test]
fn a_message_holds_its_headers_too() {
    let message = Publish {
        dup: false,
        qos: Qos::AtLeastOnce,
        retain: false,
        topic: "ab".to_owned(),
        id: 0,
        properties: Properties {
            content_type: Some("abc".to_owned()),
            user: vec![("k".to_owned(), "value".to_owned())],
            ..Properties::default()
        },
        payload: Bytes::from_static(b"1234"),
    };
    assert_eq!(
        held(&message),
        2 + 4 + 3 + 6 + size_of::<(String, String)>()
    );
}

#[tokio::test]
async fn two_columns_of_one_name_are_refused_even_when_one_matches_exactly() {
    let fake = Fake::start().await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("VALUE", strings(&[Some("b")])),
    ]);
    let error = failure(&fake, &[TOPIC], &rows).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    assert_eq!(payloads(&fake), Vec::<String>::new());
}
