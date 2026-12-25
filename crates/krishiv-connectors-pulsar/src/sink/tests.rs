// SPDX-License-Identifier: Apache-2.0
//! The sink against the in-memory broker of `crate::fake`; what it writes is read back.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::stream::SourceId;

use super::*;
use crate::PulsarSource;
use crate::fake::{Fake, METADATA_ERROR, full, scope};
use crate::proto::base_command::Type;

const TOPIC: (&str, &str) = ("topic", "orders");

fn writer(fake: &Fake, options: &[(&str, &str)]) -> PulsarWriter {
    let id = SinkId::parse("s").unwrap();
    PulsarSink::try_new(id, &fake.options(options), scope())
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

fn numbers(range: std::ops::Range<u32>) -> Vec<String> {
    range.map(|n| format!("{n:04}")).collect()
}

fn values(texts: &[String]) -> Batch {
    let texts: Vec<_> = texts.iter().map(|t| Some(t.as_str())).collect();
    batch(vec![("value", strings(&texts))])
}

/// Writes one epoch.
async fn write(writer: &mut PulsarWriter, batch: &Batch) -> Result<PreparedTxn> {
    writer.write(batch).await?;
    writer.prepare(EpochId(1)).await
}

/// All rows of `orders`, split by split.
async fn rows(fake: &Fake) -> Vec<Batch> {
    let options = fake.options(&[TOPIC, ("startingOffsets", "earliest")]);
    let source = PulsarSource::try_new(SourceId(1), "q", &options, scope()).unwrap();
    let mut start = std::collections::BTreeMap::new();
    for split in source.splits().await.unwrap() {
        let offset = source.initial_offset(split.clone(), true).await.unwrap();
        start.insert(split, offset);
    }
    let end = source.latest_offset(&start, &ReadLimit::All).await.unwrap();
    let mut found = Vec::new();
    for (split, from) in start {
        let to = end[&split].clone();
        for unit in source.read_units(split, from, Some(to)).await.unwrap() {
            let mut reader = source.reader(unit).await.unwrap();
            while let SplitEvent::Data(batch) = reader.next().await.unwrap() {
                found.push(batch);
            }
        }
    }
    found
}

/// The keys and values of all rows, in the order of each split.
async fn pairs(fake: &Fake) -> Vec<(Option<String>, Option<String>)> {
    let text = |v: Option<&[u8]>| v.map(|v| String::from_utf8(v.to_vec()).unwrap());
    let mut found = Vec::new();
    for batch in rows(fake).await {
        let (keys, values) = (batch.data().column(0), batch.data().column(1));
        let both = keys.as_binary_view().iter().zip(values.as_binary_view());
        found.extend(both.map(|(key, value)| (text(key), text(value))));
    }
    found
}

async fn read(fake: &Fake) -> Vec<String> {
    let pairs = pairs(fake).await.into_iter();
    pairs.map(|(_, value)| value.unwrap()).collect()
}

#[tokio::test]
async fn every_codec_can_be_read_back() {
    for codec in ["none", "lz4", "zlib", "zstd", "snappy"] {
        let fake = Fake::start().await;
        let mut writer = writer(&fake, &[TOPIC, ("compression", codec)]);
        let texts = numbers(0..2_500);
        let done = write(&mut writer, &values(&texts)).await.unwrap();
        assert_eq!(done.epoch, EpochId(1));
        assert!(matches!(done.payload, TxnPayload::None));
        // The messages travel together, at most 1,000 in one entry.
        assert_eq!(fake.broker().sent.len(), 3, "{codec}");
        assert_eq!(read(&fake).await, texts, "{codec}");
    }
}

#[tokio::test]
async fn all_columns_arrive() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[TOPIC]);
    let times = TimestampMicrosecondArray::from(vec![Some(1_600_000_000_123_000), None]);
    let keys = BinaryArray::from(vec![Some(&[0xff_u8, 0][..]), None]);
    let rows_in = batch(vec![
        ("key", Arc::new(keys)),
        ("value", strings(&[Some("a"), None])),
        ("eventTimestamp", Arc::new(times)),
    ]);
    write(&mut writer, &rows_in).await.unwrap();
    let found = rows(&fake).await;
    let mut seen = 0;
    for batch in &found {
        let data = batch.data();
        for row in 0..data.num_rows() {
            seen += 1;
            let times = data
                .column(6)
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>();
            if data.column(1).is_null(row) {
                assert!(data.column(0).is_null(row) && data.column(6).is_null(row));
            } else {
                assert_eq!(data.column(0).as_binary_view().value(row), [0xff, 0]);
                assert_eq!(times.value(row), 1_600_000_000_123_000);
            }
        }
    }
    assert_eq!(seen, 2);
}

#[tokio::test]
async fn a_key_always_goes_to_the_same_partition() {
    let fake = Fake::start().await;
    fake.broker().partitioned("orders", 4);
    let mut writer = writer(&fake, &[TOPIC]);
    let keys = ["a", "b", "c", "d", "a", "b", "c", "d"].map(Some);
    let texts = ["1", "2", "3", "4", "5", "6", "7", "8"].map(Some);
    let rows = batch(vec![("key", strings(&keys)), ("value", strings(&texts))]);
    write(&mut writer, &rows).await.unwrap();
    // `a` is 97 in Java's hash, and 97 % 4 = 1.
    let sent: std::collections::BTreeSet<_> =
        fake.broker().sent.iter().map(|(t, _)| t.clone()).collect();
    assert_eq!(sent.len(), 4);
    let found = pairs(&fake).await;
    let expected = [("d", "4"), ("d", "8"), ("a", "1"), ("a", "5")];
    let expected = expected.map(|(k, v)| (Some(k.to_owned()), Some(v.to_owned())));
    assert_eq!(found[..4], expected);
}

#[test]
fn the_hash_is_the_one_of_java() {
    assert_eq!(java_hash(""), 0);
    assert_eq!(java_hash("a"), 97);
    assert_eq!(java_hash("hello"), 99_162_322);
    // Integer.MIN_VALUE in Java; the sign is dropped.
    assert_eq!(java_hash("polygenelubricants"), 0);
}

#[tokio::test]
async fn messages_without_a_key_are_spread() {
    let fake = Fake::start().await;
    fake.broker().partitioned("orders", 3);
    let mut writer = writer(&fake, &[TOPIC]);
    write(&mut writer, &values(&numbers(0..9))).await.unwrap();
    assert_eq!(fake.broker().sent.len(), 3);
    let mut found = read(&fake).await;
    found.sort();
    assert_eq!(found, numbers(0..9));
}

#[tokio::test]
async fn a_column_can_name_the_topic() {
    let fake = Fake::start().await;
    let mut writer = writer(&fake, &[]);
    let topics = strings(&[Some("orders"), Some("users")]);
    let rows = batch(vec![
        ("topic", topics),
        ("value", strings(&[Some("o"), Some("u")])),
    ]);
    write(&mut writer, &rows).await.unwrap();
    let topics: Vec<_> = fake.broker().sent.iter().map(|(t, _)| t.clone()).collect();
    assert!(topics.contains(&full("orders")) && topics.contains(&full("users")));

    let missing = writer.write(&values(&numbers(0..1))).await.unwrap_err();
    assert!(missing.to_string().contains("topic"), "{missing}");
}

#[tokio::test]
async fn a_large_message_is_split_only_if_that_is_allowed() {
    let fake = Fake::start().await;
    // More than the 5 MiB of one entry, and a compressor does not help.
    let large: String = (0..700_000_u64)
        .map(|n| format!("{:016x}", n.wrapping_mul(0x9e37_79b9_7f4a_7c15)))
        .collect();
    let texts = ["before".to_owned(), large, "after".to_owned()];
    let refused = write(&mut writer(&fake, &[TOPIC]), &values(&texts)).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("chunking"), "{error}");
    assert!(fake.broker().sent.is_empty());

    let mut writer = writer(&fake, &[TOPIC, ("chunking", "true")]);
    write(&mut writer, &values(&texts)).await.unwrap();
    assert!(fake.broker().sent.len() >= 5);
    let found = read(&fake).await;
    assert_eq!(found.len(), 3);
    assert!(found == texts);
}

#[tokio::test]
async fn messages_without_a_receipt_are_sent_again() {
    let fake = Fake::start().await;
    fake.broker().lose_receipts = 1;
    let mut writer = writer(&fake, &[TOPIC]);
    let texts = numbers(0..3_000);
    write(&mut writer, &values(&texts)).await.unwrap();
    let mut found = read(&fake).await;
    // At least once: the entry whose receipt was lost is there twice.
    assert!(found.len() > texts.len());
    found.sort();
    found.dedup();
    assert_eq!(found, texts);
}

#[tokio::test]
async fn a_passing_error_is_tried_again_and_another_is_not() {
    let fake = Fake::start().await;
    fake.broker()
        .refuse
        .push_back((Type::Producer, METADATA_ERROR));
    let mut first = writer(&fake, &[TOPIC]);
    write(&mut first, &values(&numbers(0..1))).await.unwrap();
    assert_eq!(read(&fake).await, numbers(0..1));

    // 22 is `NotAllowedError`.
    fake.broker().refuse.push_back((Type::Send, 22));
    let error = write(&mut first, &values(&numbers(1..2)))
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivPulsarClientError);
    assert!(!error.to_string().contains("server's own words"), "{error}");
    // The rows of the failed call are gone from the writer, so it takes no more.
    assert!(first.write(&values(&numbers(2..3))).await.is_err());
}

#[tokio::test]
async fn a_schema_is_given_to_the_broker() {
    let fake = Fake::start().await;
    let options = [TOPIC, ("schemaType", "string")];
    write(&mut writer(&fake, &options), &values(&numbers(0..1)))
        .await
        .unwrap();
    let schemas = fake.broker().schemas.clone();
    assert!(matches!(&schemas[..], [Some(_)]));
}

#[tokio::test]
async fn rows_that_are_no_messages_are_refused() {
    let fake = Fake::start().await;
    let number: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1]));
    let early: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![-1]));
    let secret = || strings(&[Some("s3cret")]);
    for (columns, name) in [
        (vec![("other", secret())], "value"),
        (vec![("value", Arc::clone(&number))], "value"),
        (vec![("value", secret()), ("key", number)], "key"),
        (
            vec![("value", secret()), ("eventTimestamp", early)],
            "eventTimestamp",
        ),
    ] {
        let error = writer(&fake, &[TOPIC]).write(&batch(columns)).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains(name), "{error}");
        assert!(!error.contains("s3cret"), "{error}");
    }
    assert!(fake.broker().sent.is_empty());
}
