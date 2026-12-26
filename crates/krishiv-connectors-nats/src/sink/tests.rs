// SPDX-License-Identifier: Apache-2.0
//! The sink against the fake server: what a message is, order, retries and refused rows.
use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, ListBuilder, StringBuilder, StructBuilder,
};
use arrow_array::{Int32Array, StringArray};
use arrow_schema::{Field, Schema};

use super::*;
use crate::fake::{FakeNats, Step, Stored, open_scope};

const SUBJECT: (&str, &str) = ("subject", "orders.new");
const ID: &str = "Nats-Msg-Id";

fn sink(fake: &FakeNats, more: &[(&str, &str)]) -> NatsSink {
    NatsSink::try_new(
        SinkId::parse("s").unwrap(),
        &fake.options(more),
        open_scope(),
    )
    .unwrap()
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Batch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, c)| Field::new(*name, c.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, c)| c).collect();
    Batch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap())
}

/// One row's names and values.
type Pairs<'a> = &'a [(&'a str, Option<&'a str>)];

/// A `headers` column: per row NULL or its names and values.
fn headers(rows: &[Option<Pairs<'_>>]) -> ArrayRef {
    let parts = vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ];
    let builders: Vec<Box<dyn ArrayBuilder>> = vec![
        Box::new(StringBuilder::new()),
        Box::new(BinaryBuilder::new()),
    ];
    let mut list = ListBuilder::new(StructBuilder::new(parts, builders));
    for row in rows {
        for (key, value) in row.unwrap_or_default() {
            let entry = list.values();
            let keys = entry.field_builder::<StringBuilder>(0).unwrap();
            keys.append_value(key);
            let values = entry.field_builder::<BinaryBuilder>(1).unwrap();
            values.append_option(value.map(str::as_bytes));
            entry.append(true);
        }
        list.append(row.is_some());
    }
    Arc::new(list.finish())
}

async fn write(sink: &NatsSink, batches: &[Batch]) -> Result<PreparedTxn> {
    let mut writer = sink.task_writer(0);
    for batch in batches {
        writer.write(batch).await?;
    }
    writer.prepare(EpochId(3)).await
}

/// One column `value` with `v<n>` for each number.
fn numbered(numbers: std::ops::Range<usize>) -> Batch {
    let texts: Vec<String> = numbers.map(|n| format!("v{n}")).collect();
    batch(vec![("value", Arc::new(StringArray::from(texts)))])
}

fn values(stored: &[Stored]) -> Vec<String> {
    let texts = stored.iter().map(|m| m.payload.clone());
    texts.map(|v| String::from_utf8(v).unwrap()).collect()
}

fn wanted(numbers: std::ops::Range<usize>) -> Vec<String> {
    numbers.map(|n| format!("v{n}")).collect()
}

#[tokio::test]
async fn a_row_becomes_a_message() {
    let fake = FakeNats::start().await;
    let rows = batch(vec![
        ("Value", strings(&[Some("a"), Some("b"), Some("")])),
        (
            "headers",
            headers(&[
                Some(&[("Trace", Some("t1")), ("Kind", Some("x"))]),
                None,
                None,
            ]),
        ),
        ("subject", strings(&[None, Some("orders.old"), None])),
        ("id", strings(&[Some("id-1"), None, None])),
    ]);
    let prepared = write(&sink(&fake, &[SUBJECT]), &[rows]).await.unwrap();
    assert_eq!(prepared.epoch, EpochId(3));
    let stored = fake.stored();
    assert_eq!(values(&stored), ["a", "b", ""]);
    let subjects: Vec<_> = stored.iter().map(|m| m.subject.as_str()).collect();
    assert_eq!(subjects, ["orders.new", "orders.old", "orders.new"]);
    assert_eq!(stored[0].header("Trace"), Some("t1"));
    assert_eq!(stored[0].header("Kind"), Some("x"));
    assert_eq!(stored[0].header(ID), Some("id-1"));
    let generated = [stored[1].header(ID).unwrap(), stored[2].header(ID).unwrap()];
    assert_ne!(generated[0], generated[1]);
}

#[tokio::test]
async fn an_id_in_the_headers_is_used() {
    let fake = FakeNats::start().await;
    let rows = batch(vec![
        ("value", strings(&[Some("a")])),
        ("headers", headers(&[Some(&[(ID, Some("mine"))])])),
    ]);
    write(&sink(&fake, &[SUBJECT]), &[rows]).await.unwrap();
    assert_eq!(fake.stored()[0].header(ID), Some("mine"));
}

#[tokio::test]
async fn the_order_of_a_task_is_kept_over_many_requests() {
    let fake = FakeNats::start().await;
    let batches = [numbered(0..1500), numbered(1500..4500)];
    write(&sink(&fake, &[SUBJECT]), &batches).await.unwrap();
    assert_eq!(values(&fake.stored()), wanted(0..4500));
}

#[tokio::test]
async fn faults_do_not_lose_or_repeat_a_message() {
    let faults = [
        Step::Close,
        Step::LoseReply,
        Step::NoResponders,
        Step::Error(503, 10_008, "system temporarily unavailable"),
    ];
    for fault in faults {
        let fake = FakeNats::start().await;
        fake.script("publish", [Step::Normal, fault.clone()]);
        let sink = sink(&fake, &[SUBJECT]);
        write(&sink, &[numbered(0..5)]).await.unwrap();
        // One that is sent again can come after the ones that followed it.
        let mut found = values(&fake.stored());
        found.sort_unstable();
        assert_eq!(found, wanted(0..5), "{fault:?}");
    }
}

#[tokio::test]
async fn a_server_that_never_confirms_is_an_error_after_the_time_limit() {
    let fake = FakeNats::start().await;
    fake.script("publish", std::iter::repeat_n(Step::NoResponders, 1000));
    let sink = sink(&fake, &[SUBJECT, ("deliveryTimeoutMs", "700")]);
    let error = write(&sink, &[numbered(0..1)]).await.unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_NATS_CLIENT_ERROR");
    assert!(fake.stored().is_empty());
}

#[tokio::test]
async fn a_writer_is_not_used_after_a_failure() {
    let fake = FakeNats::start().await;
    fake.script("publish", [Step::Error(400, 10_060, "private words")]);
    let sink = sink(&fake, &[SUBJECT]);
    let mut writer = sink.task_writer(0);
    writer.write(&numbered(0..1)).await.unwrap();
    let error = writer.prepare(EpochId(1)).await.unwrap_err();
    let text = format!("{error} {error:?}");
    assert!(
        text.contains("10060") && !text.contains("private words"),
        "{text}"
    );
    assert!(writer.prepare(EpochId(1)).await.is_err());
}

#[tokio::test]
async fn a_message_larger_than_the_server_takes_is_an_error() {
    let fake = FakeNats::start().await;
    fake.max_payload(100);
    let long = "x".repeat(200);
    let rows = batch(vec![("value", strings(&[Some(&long)]))]);
    let error = write(&sink(&fake, &[SUBJECT]), &[rows]).await.unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_NATS_CLIENT_ERROR");
    assert_eq!(fake.requests("publish"), 0);
}

#[tokio::test]
async fn rows_that_cannot_be_a_message_are_refused() {
    let fake = FakeNats::start().await;
    let one = || ("value", strings(&[Some("a")]));
    let refused = [
        ("no value column", vec![("v", strings(&[Some("a")]))]),
        ("NULL value", vec![("value", strings(&[None]))]),
        (
            "value of another type",
            vec![("value", Arc::new(Int32Array::from(vec![1])) as ArrayRef)],
        ),
        ("empty id", vec![one(), ("id", strings(&[Some("")]))]),
        (
            "line break in the id",
            vec![one(), ("id", strings(&[Some("a\r\nb: c")]))],
        ),
        (
            "line break in the subject",
            vec![one(), ("subject", strings(&[Some("a\r\nPUB b 0")]))],
        ),
        (
            "wildcard subject",
            vec![one(), ("subject", strings(&[Some("a.*")]))],
        ),
        (
            "NULL header",
            vec![one(), ("headers", headers(&[Some(&[("k", None)])]))],
        ),
        (
            "header name",
            vec![one(), ("headers", headers(&[Some(&[("a b", Some("c"))])]))],
        ),
        (
            "line break in a header",
            vec![
                one(),
                ("headers", headers(&[Some(&[("k", Some("a\r\nb"))])])),
            ],
        ),
        (
            "server's header",
            vec![
                one(),
                ("headers", headers(&[Some(&[("Nats-Rollup", Some("all"))])])),
            ],
        ),
        (
            "headers of another type",
            vec![one(), ("headers", strings(&[Some("a")]))],
        ),
    ];
    for (what, columns) in refused {
        let sink = sink(&fake, &[SUBJECT]);
        let error = write(&sink, &[batch(columns)]).await.unwrap_err();
        let class = error.error_class().name();
        assert_eq!(class, "KRISHIV_NATS_CLIENT_ERROR", "{what}");
    }
    // Without the option each row needs a subject.
    let no_subject = batch(vec![one()]);
    let error = write(&sink(&fake, &[]), &[no_subject]).await.unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_NATS_CLIENT_ERROR");
    assert_eq!(fake.requests("publish"), 0);
}
