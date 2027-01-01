// SPDX-License-Identifier: Apache-2.0
//! The sink against the in-memory broker of `crate::fake`, which records what it was sent.

use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_common::error::ErrorClass;

use super::*;
use crate::amqp::PERSISTENT;
use crate::fake::{Fake, Fault, Kind, scope};
use crate::value::Value;

const KEY: (&str, &str) = ("routingKey", "work");

fn writer(fake: &Fake, options: &[(&str, &str)]) -> QueueWriter {
    let id = SinkId::parse("s").unwrap();
    RabbitmqSink::try_new(id, &fake.options(options), scope())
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
async fn write(writer: &mut QueueWriter, batch: &Batch) -> Result<PreparedTxn> {
    writer.write(batch).await?;
    writer.prepare(EpochId(1)).await
}

/// The messages the broker has, as text.
fn payloads(fake: &Fake) -> Vec<String> {
    let state = fake.state();
    let texts = state.published.iter();
    texts
        .map(|m| String::from_utf8(m.body.to_vec()).unwrap())
        .collect()
}

/// The error of an epoch that must fail.
async fn failure(fake: &Fake, options: &[(&str, &str)], batch: &Batch) -> KrishivError {
    let result = write(&mut writer(fake, options), batch).await;
    result.err().unwrap()
}

/// The key and the value of one header.
type Header<'a> = (Option<&'a str>, Option<&'a [u8]>);

/// A `headers` column with one row for each list of keys and values.
fn headers(rows: &[&[Header<'_>]]) -> ArrayRef {
    let fields = vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ];
    let mut lists = ListBuilder::new(StructBuilder::from_fields(fields, 2));
    for row in rows {
        for (key, value) in *row {
            let pair = lists.values();
            let keys = pair.field_builder::<StringBuilder>(0).unwrap();
            keys.append_option(*key);
            let values = pair.field_builder::<BinaryBuilder>(1).unwrap();
            values.append_option(*value);
            pair.append(true);
        }
        lists.append(true);
    }
    Arc::new(lists.finish())
}

async fn start() -> Fake {
    let fake = Fake::start().await;
    fake.queue("work");
    fake
}

#[tokio::test]
async fn rows_are_messages_in_order() {
    let fake = start().await;
    let mut writer = writer(&fake, &[KEY]);
    let txn = write(&mut writer, &values(&["a", "", "c"])).await.unwrap();
    assert_eq!(txn.payload, TxnPayload::None);
    assert_eq!(payloads(&fake), ["a", "", "c"]);
    assert_eq!(fake.left(), 3);
    for message in &fake.state().published {
        assert_eq!(message.exchange, "");
        assert_eq!(message.routing_key, "work");
        assert_eq!(message.properties.delivery_mode, Some(PERSISTENT));
    }
}

#[tokio::test]
async fn a_second_epoch_is_sent_too() {
    let fake = start().await;
    let mut writer = writer(&fake, &[KEY]);
    write(&mut writer, &values(&["a"])).await.unwrap();
    writer.write(&values(&["b"])).await.unwrap();
    writer.prepare(EpochId(2)).await.unwrap();
    assert_eq!(payloads(&fake), ["a", "b"]);
}

#[tokio::test]
async fn columns_give_key_properties_and_headers() {
    let fake = start().await;
    fake.queue("other");
    let value: ArrayRef = Arc::new(BinaryArray::from(vec![&b"\xff\x00"[..], b"b"]));
    let pairs: &[(Option<&str>, Option<&[u8]>)] = &[(Some("k"), Some(b"1"))];
    let rows = batch(vec![
        ("Value", value),
        ("routingKey", strings(&[Some("work"), Some("other")])),
        ("messageId", strings(&[Some("m-1"), None])),
        ("contentType", strings(&[Some("text/plain"), None])),
        ("headers", headers(&[pairs, &[]])),
    ]);
    write(&mut writer(&fake, &[]), &rows).await.unwrap();
    let state = fake.state();
    let [first, second] = &state.published[..] else {
        panic!("two messages were expected");
    };
    assert_eq!(first.body.as_ref(), b"\xff\x00");
    assert_eq!(first.routing_key, "work");
    assert_eq!(first.properties.message_id.as_deref(), Some("m-1"));
    assert_eq!(first.properties.content_type.as_deref(), Some("text/plain"));
    assert_eq!(first.properties.headers, [("k".into(), Value::text("1"))]);
    assert_eq!(second.routing_key, "other");
    assert_eq!(second.properties.message_id, None);
    assert_eq!(second.properties.content_type, None);
    assert!(second.properties.headers.is_empty());
}

#[tokio::test]
async fn the_option_wins_over_the_column() {
    let fake = start().await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("routingKey", strings(&[None])),
    ]);
    write(&mut writer(&fake, &[KEY]), &rows).await.unwrap();
    assert_eq!(fake.state().published[0].routing_key, "work");
}

#[tokio::test]
async fn rows_that_cannot_be_sent_are_refused() {
    let fake = start().await;
    let long = "x".repeat(256);
    let value = || ("value", strings(&[Some("a")]));
    let one = |pairs: &[(Option<&str>, Option<&[u8]>)]| {
        batch(vec![value(), ("headers", headers(&[pairs]))])
    };
    let large = vec![0; 100_001];
    let numbers: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let cases = [
        (
            batch(vec![("other", strings(&[None]))]),
            "no column `value`",
        ),
        (batch(vec![("value", strings(&[None]))]), "`value` is NULL"),
        (
            batch(vec![("value", Arc::clone(&numbers))]),
            "not BINARY or STRING",
        ),
        (
            batch(vec![value(), ("VALUE", strings(&[None]))]),
            "more than one column",
        ),
        (
            batch(vec![value(), ("messageId", numbers)]),
            "`messageId` is not a STRING",
        ),
        (
            batch(vec![value(), ("contentType", strings(&[Some(&long)]))]),
            "`contentType` is longer than 255 bytes",
        ),
        (
            batch(vec![value(), ("headers", strings(&[None]))]),
            "is not an ARRAY",
        ),
        (one(&[(None, Some(b"1"))]), "a key or a value"),
        (one(&[(Some("k"), None)]), "a key or a value"),
        (one(&[(Some(""), Some(b"1"))]), "is empty or longer"),
        (
            one(&[(Some("k"), Some(b"1")), (Some("k"), Some(b"2"))]),
            "twice",
        ),
        (one(&[(Some("k"), Some(&large))]), "more than 100,000 bytes"),
    ];
    for (rows, expected) in cases {
        let error = failure(&fake, &[KEY], &rows).await.to_string();
        assert!(error.contains(expected), "{error}");
    }
    let error = failure(&fake, &[], &values(&["a"])).await.to_string();
    assert!(
        error.contains("the option `routingKey` is not set"),
        "{error}"
    );
    let rows = batch(vec![value(), ("routingKey", strings(&[None]))]);
    let error = failure(&fake, &[], &rows).await.to_string();
    assert!(error.contains("`routingKey` is NULL"), "{error}");
    assert!(fake.state().published.is_empty());
}

#[tokio::test]
async fn what_the_broker_did_not_confirm_is_sent_again() {
    // A code of 0 is a negative confirm; 541 is an internal error, which closes the channel.
    for fault in [Fault::Code(0), Fault::Code(541), Fault::Lost] {
        let fake = start().await;
        fake.fault(Kind::Publish, fault);
        write(&mut writer(&fake, &[KEY]), &values(&["a", "b", "c"]))
            .await
            .unwrap();
        assert!(fake.faultless());
        let mut found = payloads(&fake);
        found.sort();
        found.dedup();
        assert_eq!(found, ["a", "b", "c"]);
    }
}

#[tokio::test]
async fn a_message_without_a_queue_is_an_error() {
    let fake = start().await;
    let error = failure(&fake, &[("routingKey", "nobody")], &values(&["a"])).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
    assert!(error.to_string().contains("312"), "{error}");
}

#[tokio::test]
async fn a_refusal_has_the_code_and_not_the_servers_text() {
    let fake = start().await;
    for (kind, code) in [(Kind::Login, 403), (Kind::Publish, 403)] {
        fake.fault(kind, Fault::Code(code));
        let error = failure(&fake, &[KEY], &values(&["a"])).await;
        let text = format!("{error} {error:?}");
        assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
        assert!(text.contains("403"), "{text}");
        assert!(!text.contains("server text"), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}

#[tokio::test]
async fn a_writer_that_failed_refuses_further_calls() {
    let fake = start().await;
    fake.fault(Kind::Publish, Fault::Code(403));
    let mut writer = writer(&fake, &[KEY]);
    assert!(write(&mut writer, &values(&["a"])).await.is_err());
    assert!(writer.prepare(EpochId(2)).await.is_err());
    assert_eq!(fake.state().published.len(), 0);
}
