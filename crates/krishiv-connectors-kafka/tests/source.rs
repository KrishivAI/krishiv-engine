// SPDX-License-Identifier: Apache-2.0
//! The Kafka source against krafka's in-process `FakeBroker`: reads, offsets, rate limits, read
//! units, `read_committed`, group commits, data loss with `failOnDataLoss` on and off, and client
//! errors.

#![expect(
    clippy::expect_used,
    reason = "test helpers fail the test on a broker error"
)]

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use krafka::admin::{DeleteRecordsOptions, TopicPartition};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, Record};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_kafka::KafkaSource;
use krishiv_stream::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

fn offset(n: i64) -> SourceOffset {
    SourceOffset::new(1, &n.to_le_bytes())
}

fn decode(o: &SourceOffset) -> i64 {
    i64::from_le_bytes(o.bytes.as_ref().try_into().expect("an i64 offset"))
}

fn split(name: &str) -> SplitId {
    SplitId::new(name)
}

fn source(broker: &FakeBroker, extra: &[(&str, &str)]) -> KafkaSource {
    let mut options = BTreeMap::new();
    options.insert(
        "kafka.bootstrap.servers".to_owned(),
        broker.bootstrap_servers(),
    );
    for (k, v) in extra {
        options.insert((*k).to_owned(), (*v).to_owned());
    }
    KafkaSource::try_new(SourceId(7), &options).expect("valid options")
}

async fn kafka(broker: &FakeBroker) -> Kafka {
    Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .expect("connect")
}

async fn produce(broker: &FakeBroker, records: Vec<Record>) {
    let producer = kafka(broker)
        .await
        .producer()
        .linger(Duration::from_millis(5))
        .build()
        .await
        .expect("producer");
    for r in records {
        let _ = producer.send(r).await.expect("send");
    }
}

async fn fill(broker: &FakeBroker, topic: &str, partition: i32, n: usize) {
    let records = (0..n)
        .map(|i| Record::new(topic, format!("v{i}").into_bytes()).partition(partition))
        .collect();
    produce(broker, records).await;
}

/// Reads one unit of `split` in `[from, to)` to its end.
async fn read(
    source: &KafkaSource,
    split: &SplitId,
    from: i64,
    to: i64,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let units = source
        .read_units(split.clone(), offset(from), Some(offset(to)))
        .await?;
    let mut out = Vec::new();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        loop {
            match tokio::time::timeout(Duration::from_secs(20), reader.next())
                .await
                .expect("the reader reaches its end")?
            {
                SplitEvent::Data(batch) => out.push(batch.data().clone()),
                SplitEvent::End => break,
                SplitEvent::Idle | SplitEvent::Watermark(_) => {}
            }
        }
    }
    Ok(out)
}

fn offsets(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| b.column(4).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_records_with_spark_columns() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    produce(
        &broker,
        vec![
            Record::new("t", b"v0".to_vec())
                .key(b"k0".to_vec())
                .timestamp(1_700_000_000_123)
                .header("h", b"x".to_vec()),
            Record::new("t", b"v1".to_vec()).timestamp(1_700_000_000_456),
        ],
    )
    .await;
    let source = source(&broker, &[("subscribe", "t"), ("includeHeaders", "true")]);
    assert_eq!(source.schema().fields().len(), 8);
    let s = split("t-0");
    assert_eq!(source.splits().await.expect("splits"), vec![s.clone()]);
    let start = source.initial_offset(s.clone(), true).await.expect("start");
    assert_eq!(decode(&start), 2, "startingOffsets defaults to latest");

    let batches = read(&source, &s, 0, 2).await.expect("read");
    assert_eq!(offsets(&batches), vec![0, 1]);
    let b = &batches[0];
    assert_eq!(b.column(0).as_binary_view().value(0), b"k0");
    assert!(
        batches
            .iter()
            .any(|b| b.column(0).is_null(b.num_rows() - 1))
    );
    assert_eq!(b.column(1).as_binary_view().value(0), b"v0");
    assert_eq!(b.column(2).as_string_view().value(0), "t");
    assert_eq!(b.column(3).as_primitive::<Int32Type>().value(0), 0);
    assert_eq!(
        b.column(5)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_700_000_000_123_000
    );
    assert_eq!(
        b.column(6).as_primitive::<Int32Type>().value(0),
        0,
        "CreateTime"
    );
    let headers = b.column(7).as_list::<i32>();
    assert_eq!(headers.value(0).len(), 1);
    let last = batches.last().expect("a batch");
    assert_eq!(
        last.column(7)
            .as_list::<i32>()
            .value(last.num_rows() - 1)
            .len(),
        0
    );
    assert!(!source.data_lost());
}

#[tokio::test(flavor = "multi_thread")]
async fn starting_offsets_earliest_latest_and_specific() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    fill(&broker, "t", 0, 3).await;
    fill(&broker, "t", 1, 5).await;

    let earliest = source(
        &broker,
        &[("subscribe", "t"), ("startingOffsets", "earliest")],
    );
    assert_eq!(
        decode(
            &earliest
                .initial_offset(split("t-1"), true)
                .await
                .expect("o")
        ),
        0
    );
    let latest = source(&broker, &[("subscribe", "t")]);
    assert_eq!(
        decode(&latest.initial_offset(split("t-1"), true).await.expect("o")),
        5
    );
    let specific = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("startingOffsets", r#"{"t":{"0":1,"1":-2}}"#),
        ],
    );
    assert_eq!(
        decode(
            &specific
                .initial_offset(split("t-0"), true)
                .await
                .expect("o")
        ),
        1
    );
    assert_eq!(
        decode(
            &specific
                .initial_offset(split("t-1"), true)
                .await
                .expect("o")
        ),
        0
    );

    let partial = source(
        &broker,
        &[("subscribe", "t"), ("startingOffsets", r#"{"t":{"0":1}}"#)],
    );
    let e = partial
        .initial_offset(split("t-0"), true)
        .await
        .expect_err("every partition must be named");
    assert_eq!(class(&e), ErrorClass::KrishivInvalidFormatOptionValue);
    assert!(
        e.message().contains("you must specify all TopicPartitions"),
        "{}",
        e.message()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn latest_offset_honours_max_offsets_per_trigger() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    fill(&broker, "t", 0, 10).await;
    fill(&broker, "t", 1, 30).await;
    let start = BTreeMap::from([(split("t-0"), offset(0)), (split("t-1"), offset(0))]);

    let all = source(&broker, &[("subscribe", "t")]);
    let until = all
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("latest");
    assert_eq!(decode(&until[&split("t-0")]), 10);
    assert_eq!(decode(&until[&split("t-1")]), 30);

    let limited = source(
        &broker,
        &[("subscribe", "t"), ("maxOffsetsPerTrigger", "20")],
    );
    let until = limited
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("latest");
    let total: i64 = until.values().map(decode).sum();
    assert_eq!(total, 20);
    assert_eq!(
        decode(&until[&split("t-0")]),
        5,
        "split in proportion to what is available"
    );

    let until = all
        .latest_offset(&start, &ReadLimit::MaxRows(8))
        .await
        .expect("latest");
    assert_eq!(until.values().map(decode).sum::<i64>(), 8);
}

#[tokio::test(flavor = "multi_thread")]
async fn read_units_cut_by_max_records_per_partition() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 10).await;
    let source = source(
        &broker,
        &[("subscribe", "t"), ("maxRecordsPerPartition", "4")],
    );
    let units = source
        .read_units(split("t-0"), offset(0), Some(offset(10)))
        .await
        .expect("units");
    assert_eq!(units.len(), 3);
    assert!(units.iter().enumerate().all(|(i, u)| u.index as usize == i));
    let batches = read(&source, &split("t-0"), 0, 10).await.expect("read");
    assert_eq!(offsets(&batches), (0..10).collect::<Vec<_>>());
    let none = source
        .read_units(split("t-0"), offset(5), Some(offset(5)))
        .await
        .expect("units");
    assert!(none.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn read_committed_skips_an_aborted_transaction() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let producer = kafka(&broker)
        .await
        .producer()
        .build_transactional("txn")
        .await
        .expect("transactional producer");
    producer.begin().expect("begin");
    let _ = producer
        .send(Record::new("t", b"a".to_vec()).partition(0))
        .await
        .expect("send");
    producer.abort().await.expect("abort");
    producer.begin().expect("begin");
    let _ = producer
        .send(Record::new("t", b"c".to_vec()).partition(0))
        .await
        .expect("send");
    producer.commit().await.expect("commit");

    let committed = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("kafka.isolation.level", "read_committed"),
        ],
    );
    let end = committed
        .latest_offset(
            &BTreeMap::from([(split("t-0"), offset(0))]),
            &ReadLimit::All,
        )
        .await
        .expect("latest");
    let end = decode(&end[&split("t-0")]);
    let batches = read(&committed, &split("t-0"), 0, end).await.expect("read");
    let values: Vec<&[u8]> = batches
        .iter()
        .flat_map(|b| {
            let v = b.column(1).as_binary_view();
            (0..v.len()).map(|i| v.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(values, vec![b"c".as_slice()]);
    assert!(
        !committed.data_lost(),
        "aborted records and markers are not data loss"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_to_the_group_never_move_back() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 10).await;
    let source = source(&broker, &[("subscribe", "t"), ("kafka.group.id", "g")]);
    source
        .committed(&BTreeMap::from([(split("t-0"), offset(7))]))
        .await
        .expect("commit");
    assert_eq!(broker.committed_offset("g", "t", 0), Some(7));
    source
        .committed(&BTreeMap::from([(split("t-0"), offset(3))]))
        .await
        .expect("commit");
    assert_eq!(broker.committed_offset("g", "t", 0), Some(7));

    let no_group = self::source(&broker, &[("subscribe", "t")]);
    no_group
        .committed(&BTreeMap::from([(split("t-0"), offset(9))]))
        .await
        .expect("nothing to commit");
    assert!(!source.committed_is_destructive());
}

#[tokio::test(flavor = "multi_thread")]
async fn deleted_partitions_are_data_loss() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    broker.create_topic("u", 1);
    let start = BTreeMap::from([(split("t-1"), offset(0)), (split("u-0"), offset(0))]);
    assert!(broker.delete_topic("t"));
    broker.create_topic("t", 1);

    let failing = source(&broker, &[("subscribe", "t,u")]);
    let e = failing
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossPartitionsDeleted);

    let grouped = source(&broker, &[("subscribe", "t,u"), ("kafka.group.id", "g")]);
    let e = grouped
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect_err("data loss");
    assert_eq!(
        class(&e),
        ErrorClass::KafkaDataLossPartitionsDeletedAndGroupIdConfigPresent
    );

    let lenient = source(
        &broker,
        &[("subscribe", "t,u"), ("failOnDataLoss", "false")],
    );
    let until = lenient
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("moves on");
    assert!(lenient.data_lost(), "the loss found while planning counts");
    assert!(lenient.may_lose() && !failing.may_lose());
    // `t-0` is not in `start`: a new split enters through `splits` and `initial_offset`.
    assert_eq!(
        until.keys().cloned().collect::<Vec<_>>(),
        vec![split("u-0")]
    );

    // `assign` names the deleted partition itself: the same loss.
    let assigned = source(&broker, &[("assign", r#"{"t":[0,1],"u":[0]}"#)]);
    let e = assigned
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossPartitionsDeleted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncated_partition_is_data_loss() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 10).await;
    broker.truncate("t", 0, 4).expect("truncate");
    let start = BTreeMap::from([(split("t-0"), offset(8))]);

    let failing = source(&broker, &[("subscribe", "t")]);
    let e = failing
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossPartitionOffsetChanged);
    let params: BTreeMap<_, _> = e
        .message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    assert_eq!(params["prevOffset"], "8");
    assert_eq!(params["newOffset"], "4");

    let lenient = source(&broker, &[("subscribe", "t"), ("failOnDataLoss", "false")]);
    let until = lenient
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("moves on");
    assert_eq!(decode(&until[&split("t-0")]), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn deleted_records_are_data_loss_when_read() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 10).await;
    let deleted = kafka(&broker)
        .await
        .admin()
        .delete_records(
            [(TopicPartition::new("t", 0), 6)],
            DeleteRecordsOptions::default(),
        )
        .await
        .expect("delete records");
    assert!(deleted.values().all(Result::is_ok));

    let failing = source(&broker, &[("subscribe", "t")]);
    let e = read(&failing, &split("t-0"), 0, 10)
        .await
        .expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossCouldNotReadOffsetRange);

    let lenient = source(&broker, &[("subscribe", "t"), ("failOnDataLoss", "false")]);
    let batches = read(&lenient, &split("t-0"), 0, 10).await.expect("skips");
    assert_eq!(offsets(&batches), (6..10).collect::<Vec<_>>());
    assert!(lenient.data_lost());
    assert!(lenient.may_lose());
}

#[tokio::test(flavor = "multi_thread")]
async fn added_partitions_start_from_earliest() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    assert_eq!(broker.add_partitions("t", 2), 1);
    let source = source(&broker, &[("subscribe", "t")]);
    assert_eq!(
        source.splits().await.expect("splits"),
        vec![split("t-0"), split("t-1")]
    );
    fill(&broker, "t", 1, 3).await;
    assert_eq!(
        decode(&source.initial_offset(split("t-1"), false).await.expect("o")),
        0
    );

    let deleted = kafka(&broker)
        .await
        .admin()
        .delete_records(
            [(TopicPartition::new("t", 1), 2)],
            DeleteRecordsOptions::default(),
        )
        .await
        .expect("delete records");
    assert!(deleted.values().all(Result::is_ok));
    let e = source
        .initial_offset(split("t-1"), false)
        .await
        .expect_err("does not start from 0");
    assert_eq!(
        class(&e),
        ErrorClass::KafkaDataLossAddedPartitionDoesNotStartFromOffsetZero
    );
    let lenient = self::source(&broker, &[("subscribe", "t"), ("failOnDataLoss", "false")]);
    assert_eq!(
        decode(
            &lenient
                .initial_offset(split("t-1"), false)
                .await
                .expect("o")
        ),
        2
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_topic_is_an_error() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let retry = ("fetchOffset.retryIntervalMs", "10");
    for strategy in [
        ("subscribe", "missing"),
        ("subscribe", "t,missing"),
        ("assign", r#"{"t":[0],"missing":[0]}"#),
    ] {
        for fail in ["true", "false"] {
            let source = source(&broker, &[strategy, retry, ("failOnDataLoss", fail)]);
            let e = source.splits().await.expect_err("the topic is missing");
            assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError);
            assert!(e.to_string().contains("missing"), "{e}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_topic_deleted_during_a_read_is_data_loss() {
    for fail in ["true", "false"] {
        let broker = FakeBroker::start().await.expect("broker");
        broker.create_topic("t", 1);
        fill(&broker, "t", 0, 3).await;
        let source = source(
            &broker,
            &[
                ("subscribe", "t"),
                ("failOnDataLoss", fail),
                ("kafkaConsumer.pollTimeoutMs", "500"),
            ],
        );
        let units = source
            .read_units(split("t-0"), offset(0), Some(offset(6)))
            .await
            .expect("units");
        let mut reader = source.reader(units[0].clone()).await.expect("reader");
        while decode(&reader.position()) < 3 {
            reader.next().await.expect("the records before the delete");
        }
        assert!(broker.delete_topic("t"));
        let end = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match reader.next().await {
                    Ok(SplitEvent::End) => return Ok(()),
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        })
        .await
        .expect("the reader does not hang");
        if fail == "true" {
            assert_eq!(
                class(&end.expect_err("data loss")),
                ErrorClass::KafkaDataLossCouldNotReadOffsetRange
            );
        } else {
            end.expect("skips to the end");
            assert!(source.data_lost());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_source_does_not_move_the_group_back() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 10).await;
    let options = [("subscribe", "t"), ("kafka.group.id", "g")];
    for (commit, group) in [(7, 7), (3, 7), (9, 9)] {
        // A new source each time, as after a restart from an older checkpoint.
        source(&broker, &options)
            .committed(&BTreeMap::from([(split("t-0"), offset(commit))]))
            .await
            .expect("commit");
        assert_eq!(broker.committed_offset("g", "t", 0), Some(group));
    }
}

/// The log ends in an aborted transaction: the unit still ends at the log end, so committing its
/// end leaves the group no lag.
#[tokio::test(flavor = "multi_thread")]
async fn aborted_records_at_the_end_leave_no_lag() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let producer = kafka(&broker)
        .await
        .producer()
        .build_transactional("txn")
        .await
        .expect("transactional producer");
    for abort in [false, true] {
        producer.begin().expect("begin");
        let _ = producer
            .send(Record::new("t", b"a".to_vec()).partition(0))
            .await
            .expect("send");
        if abort {
            producer.abort().await.expect("abort");
        } else {
            producer.commit().await.expect("commit");
        }
    }
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("kafka.isolation.level", "read_committed"),
            ("kafka.group.id", "g"),
        ],
    );
    let start = BTreeMap::from([(split("t-0"), offset(0))]);
    let end = source
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("latest");
    assert_eq!(decode(&end[&split("t-0")]), 4, "two records, two markers");
    let units = source
        .read_units(split("t-0"), offset(0), Some(offset(4)))
        .await
        .expect("units");
    let mut reader = source.reader(units[0].clone()).await.expect("reader");
    let position = tokio::time::timeout(Duration::from_secs(20), async {
        while !matches!(reader.next().await.expect("next"), SplitEvent::End) {}
        reader.position()
    })
    .await
    .expect("the reader passes the aborted records");
    assert_eq!(decode(&position), 4);
    source
        .committed(&BTreeMap::from([(split("t-0"), position)]))
        .await
        .expect("commit");
    assert_eq!(broker.committed_offset("g", "t", 0), Some(4));
}

#[tokio::test(flavor = "multi_thread")]
async fn client_failures_are_krishiv_kafka_client_errors() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let _fault = broker.on(ApiKey::ListOffsets, |_| {
        Control::Error(ErrorCode::ClusterAuthorizationFailed)
    });
    let source = source(
        &broker,
        &[("subscribe", "t"), ("startingOffsets", "earliest")],
    );
    let e = source
        .initial_offset(split("t-0"), true)
        .await
        .expect_err("refused");
    assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError);

    let e = source
        .read_units(split("no-dash"), offset(0), Some(offset(1)))
        .await
        .expect_err("not a split of this source");
    assert_eq!(class(&e), ErrorClass::InternalError);
}
