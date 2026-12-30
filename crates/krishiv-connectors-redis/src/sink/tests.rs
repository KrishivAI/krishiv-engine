// SPDX-License-Identifier: Apache-2.0
//! The sink against the fake server: what an entry is, order, retries and refused rows.
use arrow_array::builder::{BinaryBuilder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{Int32Array, StringArray};
use arrow_schema::{Field, Schema};

use super::*;
use crate::fake::{FakeRedis, Step, open_scope};

fn sink(fake: &FakeRedis, more: &[(&str, &str)]) -> RedisSink {
    RedisSink::try_new(
        SinkId::parse("s").unwrap(),
        &fake.options("out", more),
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

/// A `fields` column: per row NULL or its names and values.
fn fields(rows: &[Option<Pairs<'_>>]) -> ArrayRef {
    let parts = vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("value", DataType::Binary, true),
    ];
    let builders: Vec<Box<dyn arrow_array::builder::ArrayBuilder>> = vec![
        Box::new(StringBuilder::new()),
        Box::new(BinaryBuilder::new()),
    ];
    let mut list = ListBuilder::new(StructBuilder::new(parts, builders));
    for row in rows {
        for (key, value) in row.unwrap_or_default() {
            let entry = list.values();
            entry
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(key);
            entry
                .field_builder::<BinaryBuilder>(1)
                .unwrap()
                .append_option(value.map(str::as_bytes));
            entry.append(true);
        }
        list.append(row.is_some());
    }
    Arc::new(list.finish())
}

async fn write(sink: &RedisSink, batches: &[Batch]) -> Result<PreparedTxn> {
    let mut writer = sink.task_writer(0);
    for batch in batches {
        writer.write(batch).await?;
    }
    writer.prepare(EpochId(3)).await
}

fn pairs(all: &[(&str, &str)]) -> Vec<(String, String)> {
    all.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn values(fake: &FakeRedis, key: &str) -> Vec<String> {
    fake.entries(key)
        .into_iter()
        .flatten()
        .map(|(_, value)| value)
        .collect()
}

#[tokio::test]
async fn a_row_becomes_an_entry() {
    let fake = FakeRedis::start().await;
    let rows = batch(vec![
        ("Value", strings(&[Some("a"), None, Some("c")])),
        (
            "fields",
            fields(&[
                Some(&[("x", Some("1")), ("y", Some("2"))]),
                Some(&[("z", Some("3"))]),
                None,
            ]),
        ),
        ("stream", strings(&[None, None, Some("other")])),
    ]);
    let prepared = write(&sink(&fake, &[]), &[rows]).await.unwrap();
    assert_eq!(
        (prepared.epoch, prepared.payload),
        (EpochId(3), TxnPayload::None)
    );
    let wanted = [
        pairs(&[("value", "a"), ("x", "1"), ("y", "2")]),
        pairs(&[("z", "3")]),
    ];
    assert_eq!(fake.entries("out"), wanted);
    assert_eq!(fake.entries("other"), [pairs(&[("value", "c")])]);
}

#[tokio::test]
async fn the_order_of_a_task_is_kept_over_many_requests() {
    let fake = FakeRedis::start().await;
    let texts: Vec<String> = (0..4_500).map(|n| n.to_string()).collect();
    let rows: Vec<Option<&str>> = texts.iter().map(|t| Some(t.as_str())).collect();
    let options = [("maxLength", "10000"), ("valueField", "body")];
    write(
        &sink(&fake, &options),
        &[batch(vec![("value", strings(&rows))])],
    )
    .await
    .unwrap();
    assert_eq!(values(&fake, "out"), texts);
    assert_eq!(
        fake.commands("XADD")[0][1..],
        ["out", "MAXLEN", "~", "10000", "*", "body", "0"]
    );
}

#[tokio::test]
async fn a_failed_request_is_sent_again_from_the_first_entry_not_taken() {
    let fake = FakeRedis::start().await;
    let busy = Step::Error("LOADING Redis is loading the dataset in memory".to_owned());
    fake.script([Step::Normal, busy, Step::Normal, Step::Normal]);
    let rows = batch(vec![("value", strings(&[Some("a"), Some("b"), Some("c")]))]);
    write(&sink(&fake, &[]), &[rows]).await.unwrap();
    let found = values(&fake, "out");
    // Entries after the refused one may be there twice, but none is missing and the last copies are in order.
    assert_eq!(found[0], "a");
    assert_eq!(found[found.len() - 2..], ["b", "c"]);
}

#[tokio::test]
async fn an_entry_whose_answer_was_lost_is_written_again() {
    let fake = FakeRedis::start().await;
    fake.script([Step::LoseReply]);
    write(
        &sink(&fake, &[]),
        &[batch(vec![("value", strings(&[Some("a")]))])],
    )
    .await
    .unwrap();
    assert_eq!(values(&fake, "out"), ["a", "a"]);
}

#[tokio::test]
async fn an_error_that_stays_fails_the_epoch_and_the_writer() {
    let fake = FakeRedis::start().await;
    fake.script([Step::Error("WRONGTYPE hunter2".to_owned())]);
    let sink = sink(&fake, &[]);
    let rows = batch(vec![("value", strings(&[Some("a")]))]);
    let mut writer = sink.task_writer(0);
    writer.write(&rows).await.unwrap();
    let error = writer.prepare(EpochId(1)).await.unwrap_err().to_string();
    assert!(
        error.contains("WRONGTYPE") && !error.contains("hunter2"),
        "{error}"
    );
    let error = writer.write(&rows).await.unwrap_err().to_string();
    assert!(error.contains("used again"), "{error}");
}

#[tokio::test]
async fn retries_end_at_the_delivery_timeout() {
    let fake = FakeRedis::start().await;
    fake.script((0..100).map(|_| Step::Error("LOADING wait".to_owned())));
    let sink = sink(&fake, &[("deliveryTimeoutMs", "500")]);
    let rows = batch(vec![("value", strings(&[Some("a")]))]);
    let error = write(&sink, &[rows]).await.unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_REDIS_CLIENT_ERROR");
    assert!(fake.entries("out").is_empty());
}

#[tokio::test]
async fn rows_that_cannot_be_entries_are_refused() {
    let fake = FakeRedis::start().await;
    let sink = sink(&fake, &[]);
    let ok = || strings(&[Some("a")]);
    let cases = [
        (
            vec![("other", ok())],
            "there is no column `value` or `fields`",
        ),
        (
            vec![("value", ok()), ("stream", strings(&[Some("")]))],
            "`stream` is empty",
        ),
        (
            vec![("value", strings(&[None]))],
            "Redis takes no empty entry",
        ),
        (
            vec![("fields", fields(&[Some(&[("k", None)])]))],
            "holds a NULL",
        ),
        (
            vec![("Value", ok()), ("VALUE", ok())],
            "more than one column is named",
        ),
        (
            vec![("value", Arc::new(Int32Array::from(vec![1])) as ArrayRef)],
            "is not BINARY or STRING",
        ),
    ];
    for (columns, wanted) in cases {
        let error = write(&sink, &[batch(columns)]).await.unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_REDIS_CLIENT_ERROR");
        let error = error.to_string();
        assert!(error.contains(wanted), "{error}");
    }
    assert!(fake.commands("XADD").is_empty());
}
