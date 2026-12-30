// SPDX-License-Identifier: Apache-2.0
//! The sink against the fake service: batching, retries, order and refused rows.
use arrow_array::types::Int32Type;
use arrow_array::{DictionaryArray, Int32Array, Int64Array, NullArray, StringArray};
use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use arrow_schema::{Field, Schema};
use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::*;
use crate::fake::{Fake, connector};

const THROTTLED: &str = "ProvisionedThroughputExceededException";

fn sink(fake: &Fake, options: &[(&str, &str)]) -> KinesisSink {
    let mut all = BTreeMap::from(
        [
            ("streamName", "orders"),
            ("region", "eu-west-1"),
            ("endpointUrl", fake.endpoint.as_str()),
            ("allowHttp", "true"),
            ("awsAccessKey", "AKID"),
            ("awsSecretKey", "hunter2"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned())),
    );
    all.extend(
        options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
    );
    KinesisSink::try_new(SinkId::parse("s").unwrap(), &all, &connector(), None).unwrap()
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

/// Rows of data and partition key.
fn rows(rows: &[(&str, &str)]) -> Batch {
    let (data, keys): (Vec<_>, Vec<_>) = rows.iter().map(|(d, k)| (Some(*d), Some(*k))).unzip();
    batch(vec![
        ("data", strings(&data)),
        ("partitionKey", strings(&keys)),
    ])
}

/// The data of each request so far.
fn sent(fake: &Fake) -> Vec<Vec<String>> {
    let data = |entry: &Value| {
        let bytes = BASE64_STANDARD
            .decode(entry["Data"].as_str().unwrap())
            .unwrap();
        String::from_utf8(bytes).unwrap()
    };
    let stream = fake.stream();
    stream
        .puts
        .iter()
        .map(|request| request.iter().map(data).collect())
        .collect()
}

fn record(key: &str, bytes: usize) -> PutRecord {
    PutRecord {
        data: vec![0; bytes].into(),
        partition_key: key.to_owned(),
        explicit_hash_key: None,
    }
}

#[tokio::test]
async fn an_epoch_is_prepared_once_its_rows_are_written() {
    let fake = Fake::start(Vec::new()).await;
    let sink = sink(&fake, &[]);
    assert_eq!(sink.delivery(), Delivery::AtLeastOnceRow);
    let mut writer = sink.task_writer(3);
    let hash = u128::MAX.to_string();
    writer
        .write(&batch(vec![
            ("DATA", strings(&[Some("a"), Some("b")])),
            ("partitionkey", strings(&[Some("k"), Some("l")])),
            ("explicitHashKey", strings(&[Some(&hash), None])),
            ("other", Arc::new(Int32Array::from(vec![1, 2]))),
        ]))
        .await
        .unwrap();
    assert!(sent(&fake).is_empty());
    let txn = writer.prepare(EpochId(7)).await.unwrap();
    assert_eq!((txn.epoch, txn.generation), (EpochId(7), 3));
    assert_eq!(sent(&fake), [["a", "b"]]);
    {
        let stream = fake.stream();
        assert_eq!(stream.puts[0][0]["PartitionKey"], "k");
        assert_eq!(stream.puts[0][0]["ExplicitHashKey"], hash.as_str());
        assert!(stream.puts[0][1].get("ExplicitHashKey").is_none());
    }
    // An epoch without rows calls nothing.
    fake.calls();
    writer.write(&rows(&[])).await.unwrap();
    writer.prepare(EpochId(8)).await.unwrap();
    assert!(fake.calls().is_empty());
}

#[tokio::test]
async fn only_refused_records_are_sent_again() {
    let fake = Fake::start(Vec::new()).await;
    fake.stream().refuse = [None, Some(THROTTLED), None, Some("InternalFailure")].into();
    let mut writer = sink(&fake, &[]).task_writer(0);
    let batch = rows(&[("a", "k"), ("b", "k"), ("c", "k"), ("d", "k")]);
    writer.write(&batch).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(sent(&fake), [vec!["a", "b", "c", "d"], vec!["b", "d"]]);
}

#[tokio::test]
async fn ordered_writes_a_key_one_record_after_the_other() {
    let fake = Fake::start(Vec::new()).await;
    fake.stream().refuse = [Some(THROTTLED)].into();
    let mut writer = sink(&fake, &[("ordered", "true")]).task_writer(0);
    let batch = rows(&[
        ("k1", "k"),
        ("l1", "l"),
        ("k2", "k"),
        ("k3", "k"),
        ("l2", "l"),
    ]);
    writer.write(&batch).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(
        sent(&fake),
        [vec!["k1", "l1"], vec!["k1"], vec!["k2", "l2"], vec!["k3"]]
    );
}

#[tokio::test]
async fn a_failed_write_fails_the_epoch_and_the_writer() {
    let fake = Fake::start(Vec::new()).await;
    fake.stream().refuse = [Some(THROTTLED), Some("KMSAccessDeniedException")].into();
    let mut writer = sink(&fake, &[]).task_writer(0);
    writer
        .write(&rows(&[("secret-a", "k"), ("b", "k")]))
        .await
        .unwrap();
    let error = writer.prepare(EpochId(1)).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivKinesisClientError);
    let text = error.to_string();
    assert!(text.contains("KMSAccessDeniedException"), "{text}");
    assert!(
        !text.contains("secret-a") && !text.contains("123456789012"),
        "{text}"
    );
    // The rows are gone from the writer, so it must not report the epoch as written now.
    assert!(writer.prepare(EpochId(1)).await.is_err());
    assert!(writer.write(&rows(&[("c", "k")])).await.is_err());
    assert_eq!(sent(&fake).len(), 1);

    fake.stream().refuse_requests = ["ResourceNotFoundException"].into();
    let mut writer = sink(&fake, &[]).task_writer(0);
    writer.write(&rows(&[("a", "k")])).await.unwrap();
    let error = writer.prepare(EpochId(1)).await.unwrap_err().to_string();
    assert!(error.contains("ResourceNotFoundException"), "{error}");
}

#[tokio::test]
async fn records_refused_until_the_time_is_up_are_an_error() {
    let fake = Fake::start(Vec::new()).await;
    // More refusals than the time allows, and time for a second try on a busy machine.
    fake.stream().refuse = vec![Some(THROTTLED); 10_000].into();
    let mut writer = sink(&fake, &[("deliveryTimeoutMs", "3000")]).task_writer(0);
    writer.write(&rows(&[("a", "k")])).await.unwrap();
    let error = writer.prepare(EpochId(1)).await.unwrap_err().to_string();
    assert!(error.contains(THROTTLED), "{error}");
    assert!(sent(&fake).len() > 1);
}

#[tokio::test]
async fn many_rows_are_written_before_the_epoch_ends() {
    let fake = Fake::start(Vec::new()).await;
    let mut writer = sink(&fake, &[]).task_writer(0);
    writer
        .write(&rows(&vec![("a", "k"); FLUSH_RECORDS + 1]))
        .await
        .unwrap();
    let lengths = |fake: &Fake| -> Vec<usize> { sent(fake).iter().map(Vec::len).collect() };
    assert_eq!(lengths(&fake), [500; 4]);
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(lengths(&fake), [500, 500, 500, 500, 1]);
}

#[tokio::test]
async fn the_streams_record_limit_counts_the_key() {
    let fake = Fake::start(Vec::new()).await;
    let most = "x".repeat(1024 * 1024 - 1);
    let more = "x".repeat(1024 * 1024);
    let limited = sink(&fake, &[]);
    let mut writer = limited.task_writer(0);
    writer.write(&rows(&[(&most, "k")])).await.unwrap();
    let error = writer.write(&rows(&[(&more, "k")])).await.unwrap_err();
    assert!(error.to_string().contains("1048577 bytes"), "{error}");
    // The limit is asked for once.
    assert_eq!(fake.calls(), ["describestreamsummary"]);

    fake.stream().max_record_kib = Some(2048);
    let mut writer = sink(&fake, &[]).task_writer(0);
    writer.write(&rows(&[(&more, "k")])).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(sent(&fake).last().unwrap(), &[more.as_str()]);
}

#[tokio::test]
async fn without_the_right_to_describe_the_stream_a_record_has_the_default_limit() {
    let fake = Fake::start(Vec::new()).await;
    fake.stream().refuse_describe = Some("AccessDeniedException");
    let mut writer = sink(&fake, &[]).task_writer(0);
    writer.write(&rows(&[("a", "k")])).await.unwrap();
    let more = "x".repeat(1024 * 1024);
    let error = writer.write(&rows(&[(&more, "k")])).await.unwrap_err();
    assert!(
        error.to_string().contains("kinesis:DescribeStreamSummary"),
        "{error}"
    );
    // It is asked for once.
    assert_eq!(fake.calls(), ["describestreamsummary"]);

    fake.stream().refuse_describe = Some("ResourceNotFoundException");
    let mut writer = sink(&fake, &[]).task_writer(0);
    let error = writer.write(&rows(&[("a", "k")])).await.unwrap_err();
    assert!(
        error.to_string().contains("ResourceNotFoundException"),
        "{error}"
    );
}

#[tokio::test]
async fn dictionary_columns_and_an_untyped_null_hash_key_are_written() {
    let fake = Fake::start(Vec::new()).await;
    let mut writer = sink(&fake, &[]).task_writer(0);
    let dictionary =
        |values: [&str; 2]| Arc::new(DictionaryArray::<Int32Type>::from_iter(values)) as ArrayRef;
    writer
        .write(&batch(vec![
            ("data", dictionary(["a", "a"])),
            ("partitionKey", dictionary(["k", "l"])),
            ("explicitHashKey", Arc::new(NullArray::new(2))),
        ]))
        .await
        .unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(sent(&fake), [["a", "a"]]);
    let stream = fake.stream();
    assert_eq!(stream.puts[0][1]["PartitionKey"], "l");
    assert!(stream.puts[0][0].get("ExplicitHashKey").is_none());
}

#[tokio::test]
async fn rows_that_cannot_be_records_name_the_column() {
    let fake = Fake::start(Vec::new()).await;
    let sink = sink(&fake, &[]);
    let data = || ("data", strings(&[Some("hidden")]));
    let key = || ("partitionKey", strings(&[Some("k")]));
    let numbers = || Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    let long = "é".repeat(257);
    for (columns, names) in [
        (vec![key()], "`data`"),
        (vec![data()], "`partitionKey`"),
        (vec![("data", numbers()), key()], "`data`"),
        (vec![data(), ("partitionKey", numbers())], "`partitionKey`"),
        (vec![("data", strings(&[None])), key()], "`data`"),
        (
            vec![data(), ("partitionKey", strings(&[None]))],
            "`partitionKey`",
        ),
        (
            vec![data(), ("partitionKey", strings(&[Some("")]))],
            "`partitionKey`",
        ),
        (
            vec![data(), ("partitionKey", strings(&[Some(&long)]))],
            "`partitionKey`",
        ),
        (
            vec![data(), key(), ("explicitHashKey", strings(&[Some("-1")]))],
            "`explicitHashKey`",
        ),
        (
            vec![
                ("Data", strings(&[Some("hidden")])),
                ("DATA", strings(&[Some("hidden")])),
                key(),
            ],
            "more than one column is named `data` when case is ignored",
        ),
    ] {
        let mut writer = sink.task_writer(0);
        let error = writer.write(&batch(columns)).await.unwrap_err().to_string();
        assert!(
            error.contains(names) && !error.contains("hidden"),
            "{error}"
        );
    }
    let mut writer = sink.task_writer(0);
    let longest = "é".repeat(256);
    writer.write(&rows(&[("a", &longest)])).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(fake.stream().puts[0][0]["PartitionKey"], longest.as_str());
    let weighted = Batch::with_weights(
        rows(&[("a", "k")]).data().clone(),
        Weights::Column(Int64Array::from(vec![-1])),
    );
    assert!(writer.write(&weighted.unwrap()).await.is_err());
}

#[test]
fn requests_keep_to_the_limits() {
    let sizes = |records: Vec<PutRecord>| -> Vec<usize> {
        requests(records).iter().map(Vec::len).collect()
    };
    assert_eq!(sizes(Vec::new()), [0; 0]);
    assert_eq!(sizes(vec![record("k", 1); 501]), [500, 1]);
    // The keys count: five records of 1 MiB with theirs are more than 5 MiB.
    assert_eq!(sizes(vec![record("k", 1 << 20); 5]), [4, 1]);
    let large = record("k", REQUEST_BYTES + 1);
    assert_eq!(
        sizes(vec![record("k", 1), large, record("k", 1)]),
        [1, 1, 1]
    );
}
