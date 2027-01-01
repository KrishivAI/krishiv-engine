// SPDX-License-Identifier: Apache-2.0
//! The sink against the in-process server of `crate::fake`, which records what it was sent.

use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{ArrayRef, BinaryArray, Int32Array, NullArray, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_common::error::ErrorClass;
use tonic::Code;

use super::*;
use crate::fake::{Fake, Fault, SERVER_TEXT, scope};

const TOPIC: (&str, &str) = ("topic", "orders");

fn writer(fake: &Fake, options: &[(&str, &str)]) -> PubsubWriter {
    let id = SinkId::parse("s").unwrap();
    PubsubSink::try_new(id, &fake.options(options), scope())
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
async fn write(writer: &mut PubsubWriter, batch: &Batch) -> Result<PreparedTxn> {
    writer.write(batch).await?;
    writer.prepare(EpochId(1)).await
}

/// The messages the server has, as text.
fn payloads(fake: &Fake) -> Vec<String> {
    let state = fake.state();
    let messages = state.published.iter().flat_map(|r| &r.messages);
    messages
        .map(|m| String::from_utf8(m.data.to_vec()).unwrap())
        .collect()
}

/// A column `headers`: one list for each row.
fn headers(rows: &[&[(&str, &[u8])]]) -> ArrayRef {
    let fields = vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ];
    let mut lists = ListBuilder::new(StructBuilder::from_fields(fields, 2));
    for row in rows {
        for (key, value) in *row {
            let pair = lists.values();
            let keys = pair.field_builder::<StringBuilder>(0).unwrap();
            keys.append_value(key);
            let values = pair.field_builder::<BinaryBuilder>(1).unwrap();
            values.append_value(value);
            pair.append(true);
        }
        lists.append(true);
    }
    Arc::new(lists.finish())
}

/// The error of an epoch that must fail.
async fn failure(fake: &Fake, options: &[(&str, &str)], batch: &Batch) -> KrishivError {
    let result = write(&mut writer(fake, options), batch).await;
    result.err().unwrap()
}

#[tokio::test]
async fn rows_are_messages_in_order() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC]);
    let txn = write(&mut writer, &values(&["a", "b", "c"])).await.unwrap();
    assert_eq!(txn.payload, TxnPayload::None);
    assert_eq!(payloads(&fake), ["a", "b", "c"]);
    let state = fake.state();
    assert_eq!(state.published.len(), 1);
    assert_eq!(state.published[0].topic, "projects/project-1/topics/orders");
    assert_eq!(
        state.routes,
        ["topic=projects%2Fproject-1%2Ftopics%2Forders"]
    );
}

#[tokio::test]
async fn columns_give_topic_ordering_key_and_headers() {
    let fake = Fake::start().await;
    let rows = batch(vec![
        (
            "Value",
            Arc::new(BinaryArray::from(vec![&b"\xff\x00"[..], b""])),
        ),
        (
            "topic",
            strings(&[Some("projects/other/topics/first"), Some("second")]),
        ),
        ("orderingKey", strings(&[Some("k"), None])),
        ("headers", headers(&[&[], &[("a", b"1"), ("b", b"")]])),
    ]);
    write(&mut writer(&fake, &[]), &rows).await.unwrap();
    let mut state = fake.state();
    state.published.sort_by(|a, b| a.topic.cmp(&b.topic));
    let [first, second] = &state.published[..] else {
        panic!("{:?}", state.published);
    };
    assert_eq!(first.topic, "projects/other/topics/first");
    assert_eq!(&first.messages[0].data[..], b"\xff\x00");
    assert_eq!(first.messages[0].ordering_key, "k");
    assert!(first.messages[0].attributes.is_empty());
    assert_eq!(second.topic, "projects/project-1/topics/second");
    // Without data, but with headers.
    assert!(second.messages[0].data.is_empty() && second.messages[0].ordering_key.is_empty());
    let pairs = [("a", "1"), ("b", "")].map(|(k, v)| (k.to_owned(), v.to_owned()));
    assert_eq!(second.messages[0].attributes, pairs.into());
}

#[tokio::test]
async fn the_option_wins_over_the_column() {
    let fake = Fake::start().await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("topic", strings(&[None])),
        ("headers", Arc::new(NullArray::new(1))),
    ]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    assert!(fake.state().published[0].topic.ends_with("/orders"));
}

#[tokio::test]
async fn rows_that_are_no_messages_are_refused() {
    let fake = Fake::start().await;
    let one = || strings(&[Some("secret")]);
    let numbers = || Arc::new(Int32Array::from(vec![7])) as ArrayRef;
    let long = "secret".repeat(200);
    let with = |name, column| vec![("value", one()), ("topic", one()), (name, column)];
    let many: Vec<String> = (0..101).map(|n| format!("k{n}")).collect();
    let many: Vec<(&str, &[u8])> = many.iter().map(|k| (k.as_str(), &b"v"[..])).collect();
    let huge = "x".repeat(10_000_000);
    let cases = [
        (vec![("other", one())], "value"),
        (vec![("value", one())], "topic"),
        (vec![("value", strings(&[None])), ("topic", one())], "NULL"),
        (
            vec![("value", strings(&[Some("")])), ("topic", one())],
            "empty",
        ),
        (
            vec![("value", strings(&[Some(&huge)])), ("topic", one())],
            "larger",
        ),
        (vec![("value", one()), ("topic", strings(&[None]))], "NULL"),
        (
            vec![("value", one()), ("topic", strings(&[Some("secret/x")]))],
            "topic",
        ),
        (vec![("value", numbers()), ("topic", one())], "value"),
        (vec![("value", one()), ("topic", numbers())], "topic"),
        (with("orderingKey", numbers()), "orderingKey"),
        (with("orderingKey", strings(&[Some(&long)])), "orderingKey"),
        (with("headers", numbers()), "headers"),
        (with("headers", headers(&[&[("", b"secret")]])), "headers"),
        (with("headers", headers(&[&[(&long, b"v")]])), "headers"),
        (
            with("headers", headers(&[&[("k", long.as_bytes())]])),
            "headers",
        ),
        (with("headers", headers(&[&[("k", b"\xff")]])), "UTF-8"),
        (
            with("headers", headers(&[&[("k", b"1"), ("k", b"2")]])),
            "twice",
        ),
        (with("headers", headers(&[&many])), "100"),
    ];
    for (columns, part) in cases {
        let error = failure(&fake, &[], &batch(columns)).await;
        assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
        let text = error.to_string();
        assert!(text.contains(part) && !text.contains("secret"), "{text}");
    }
    assert!(fake.state().published.is_empty());
}

#[tokio::test]
async fn requests_stay_within_the_limits_of_the_service() {
    let fake = Fake::start().await;
    let texts: Vec<String> = (0..2_500).map(|n| format!("{n:04}")).collect();
    let rows: Vec<&str> = texts.iter().map(String::as_str).collect();
    write(&mut writer(&fake, &[TOPIC]), &values(&rows))
        .await
        .unwrap();
    let mut sizes: Vec<usize> = fake
        .state()
        .published
        .iter()
        .map(|r| r.messages.len())
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [500, 1_000, 1_000]);
    let mut found = payloads(&fake);
    found.sort();
    assert_eq!(found, texts);

    fake.state().published.clear();
    let large = "x".repeat(4_000_000);
    let rows = values(&[&large, &large, &large]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    let state = fake.state();
    assert_eq!(state.published.len(), 2);
    assert!(state.published.iter().all(|r| r.encoded_len() < 10_000_000));
    let messages: Vec<&[u8]> = state
        .published
        .iter()
        .flat_map(|r| r.messages.iter().map(|m| &m.data[..]))
        .collect();
    assert_eq!(messages, [large.as_bytes(); 3]);
}

#[tokio::test]
async fn messages_with_an_ordering_key_stay_in_order() {
    let fake = Fake::start().await;
    // The second request has to wait for the first one's second try.
    fake.fault(method::PUBLISH, Fault::Code(Code::Unavailable));
    let texts: Vec<String> = (0..5_000).map(|n| format!("{n:04}")).collect();
    let rows = batch(vec![
        ("value", Arc::new(StringArray::from(texts.clone()))),
        ("orderingKey", Arc::new(StringArray::from(vec!["k"; 5_000]))),
    ]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    assert!(fake.faultless());
    assert_eq!(payloads(&fake), texts);
}

#[tokio::test]
async fn each_ordering_key_has_its_own_requests() {
    let fake = Fake::start().await;
    let rows = batch(vec![
        (
            "value",
            strings(&[Some("a1"), Some("b1"), Some("none"), Some("a2")]),
        ),
        (
            "orderingKey",
            strings(&[Some("a"), Some("b"), None, Some("a")]),
        ),
    ]);
    write(&mut writer(&fake, &[TOPIC]), &rows).await.unwrap();
    let mut requests: Vec<(String, Vec<u8>)> = fake
        .state()
        .published
        .iter()
        .map(|r| {
            let data: Vec<&[u8]> = r.messages.iter().map(|m| &m.data[..]).collect();
            let key = r.messages[0].ordering_key.clone();
            assert!(r.messages.iter().all(|m| m.ordering_key == key));
            (key, data.join(&b' '))
        })
        .collect();
    requests.sort();
    let expected = [("", "none"), ("a", "a1 a2"), ("b", "b1")];
    assert_eq!(
        requests,
        expected.map(|(k, v)| (k.to_owned(), v.as_bytes().to_vec()))
    );
}

#[tokio::test]
async fn a_lost_answer_sends_the_request_again() {
    let fake = Fake::start().await;
    fake.fault(method::PUBLISH, Fault::Lost);
    write(&mut writer(&fake, &[TOPIC]), &values(&["a", "b"]))
        .await
        .unwrap();
    // At least once.
    assert_eq!(payloads(&fake), ["a", "b", "a", "b"]);
}

#[tokio::test]
async fn an_answer_that_lacks_an_id_is_an_error() {
    let fake = Fake::start().await;
    fake.fault(method::PUBLISH, Fault::Short);
    let error = failure(&fake, &[TOPIC], &values(&["a", "b"])).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
}

#[tokio::test]
async fn a_refused_request_fails_the_epoch_and_the_writer() {
    let fake = Fake::start().await;
    fake.fault(method::PUBLISH, Fault::Code(Code::PermissionDenied));
    let mut writer = writer(&fake, &[TOPIC]);
    let error = write(&mut writer, &values(&["a"])).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
    assert!(!format!("{error:?} {error}").contains(SERVER_TEXT));
    // Rows were lost, so the writer cannot go on.
    assert!(write(&mut writer, &values(&["b"])).await.is_err());
    assert!(payloads(&fake).is_empty());
}

#[tokio::test]
async fn a_service_that_is_away_is_an_error_after_the_timeout() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC, ("reconnectTimeoutMs", "200")]);
    drop(fake);
    let error = write(&mut writer, &values(&["a"])).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
}

#[tokio::test]
async fn an_empty_epoch_sends_nothing() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC]);
    write(&mut writer, &values(&[])).await.unwrap();
    assert!(fake.state().routes.is_empty());
}

#[tokio::test]
async fn it_promises_at_least_once() {
    let fake = Fake::start().await;
    let id = SinkId::parse("s").unwrap();
    let sink = PubsubSink::try_new(id, &fake.options(&[TOPIC]), scope()).unwrap();
    assert!(matches!(sink.delivery(), Delivery::AtLeastOnceRow));
}
