// SPDX-License-Identifier: Apache-2.0
//! The Kafka source against krafka's in-process `FakeBroker`: reads, offsets, rate limits, read
//! units, `read_committed`, group commits, data loss with `failOnDataLoss` on and off, and client
//! errors.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on a broker error or an unexpected end"
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use krafka::admin::{DeleteRecordsOptions, TopicPartition};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault, FaultHandle};
use krafka::{Kafka, Record};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_kafka::KafkaSource;
use krishiv_stream::{ReadLimit, SplitEvent, SplitReader, StreamSource};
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
                SplitEvent::SplitEnd => panic!("a Kafka partition never ends"),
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

/// A producer may send any number of milliseconds; Spark's timestamp holds microseconds.
#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_past_microseconds_is_a_malformed_record() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let far = Record::new("t", b"v".to_vec()).timestamp(i64::MAX);
    produce(&broker, vec![far]).await;
    let source = source(&broker, &[("subscribe", "t")]);
    let e = read(&source, &split("t-0"), 0, 1)
        .await
        .expect_err("no such timestamp");
    assert_eq!(class(&e).name(), "KAFKA_MALFORMED_RECORD_TIMESTAMP", "{e}");
    assert!(e.to_string().contains(&i64::MAX.to_string()), "{e}");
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
        .latest_offset(&start, &ReadLimit::SourceDefault)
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

/// Two commits at once: the second waits for the first, so the lower offset is not sent after it.
#[tokio::test(flavor = "multi_thread")]
async fn commits_at_once_never_move_the_group_back() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let source = source(&broker, &[("subscribe", "t"), ("kafka.group.id", "g")]);
    let writes = broker.inject(Fault::new(ApiKey::OffsetCommit).then(Control::Pass));
    let (high, low) = (
        BTreeMap::from([(split("t-0"), offset(9))]),
        BTreeMap::from([(split("t-0"), offset(7))]),
    );
    let (first, second) = tokio::join!(source.committed(&high), source.committed(&low));
    first.expect("commit");
    second.expect("commit");
    assert_eq!(broker.committed_offset("g", "t", 0), Some(9));
    assert_eq!(writes.hits(), 1);
}

/// A commit that is dropped before its answer may have reached the broker.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_commit_is_not_taken_as_failed() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let source = source(&broker, &[("subscribe", "t"), ("kafka.group.id", "g")]);
    let at = |n: i64| BTreeMap::from([(split("t-0"), offset(n))]);
    source.committed(&at(2)).await.expect("commit");
    let writes = broker.inject(
        Fault::new(ApiKey::OffsetCommit)
            .times(1)
            .then(Control::Delay(Duration::from_millis(200))),
    );
    let high = at(9);
    tokio::select! {
        done = source.committed(&high) => panic!("answered before it was dropped: {done:?}"),
        () = hits(&writes, 1) => {}
    }
    source.committed(&at(5)).await.expect("commit");
    assert_eq!(broker.committed_offset("g", "t", 0), Some(9));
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

/// A continuous run asks about them when it starts again: it plans no batch that would find them.
#[tokio::test(flavor = "multi_thread")]
async fn deleted_partitions_are_data_loss_at_a_continuous_restart() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let lost = BTreeMap::from([(split("t-1"), offset(4))]);
    let failing = source(&broker, &[("subscribe", "t")]);
    let e = failing.splits_lost(&lost).expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossPartitionsDeleted);
    failing.splits_lost(&BTreeMap::new()).expect("none");

    let lenient = source(&broker, &[("subscribe", "t"), ("failOnDataLoss", "false")]);
    lenient.splits_lost(&lost).expect("goes on");
    assert!(lenient.data_lost());
}

#[tokio::test(flavor = "multi_thread")]
async fn available_now_reads_in_limited_batches_up_to_its_targets() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    fill(&broker, "t", 0, 10).await;
    fill(&broker, "t", 1, 30).await;
    let source = source(
        &broker,
        &[("subscribe", "t"), ("maxOffsetsPerTrigger", "20")],
    );
    assert!(source.supports_available_now());
    let mut at = BTreeMap::from([(split("t-0"), offset(0)), (split("t-1"), offset(0))]);
    let targets = source.prepare_available_now(&at).await.expect("targets");
    let ends = |o: &BTreeMap<SplitId, SourceOffset>| o.values().map(decode).collect::<Vec<_>>();
    assert_eq!(ends(&targets), [10, 30], "the targets are not limited");

    // Records that arrive after the start are not read.
    fill(&broker, "t", 0, 5).await;
    for expected in [[5, 15], [10, 30], [10, 30]] {
        at = source
            .latest_offset_until(&at, &ReadLimit::SourceDefault, &targets)
            .await
            .expect("next batch");
        assert_eq!(ends(&at), expected);
    }

    // A split without a target stays where it is.
    let start = BTreeMap::from([(split("t-0"), offset(2)), (split("t-1"), offset(3))]);
    let only = BTreeMap::from([(split("t-0"), offset(4))]);
    let until = source
        .latest_offset_until(&start, &ReadLimit::SourceDefault, &only)
        .await
        .expect("next batch");
    assert_eq!(ends(&until), [4, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn available_now_leaves_a_rest_below_the_minimum() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    fill(&broker, "t", 0, 10).await;
    fill(&broker, "t", 1, 30).await;
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("minOffsetsPerTrigger", "10"),
            ("maxOffsetsPerTrigger", "36"),
        ],
    );
    let mut at = BTreeMap::from([(split("t-0"), offset(0)), (split("t-1"), offset(0))]);
    let targets = source.prepare_available_now(&at).await.expect("targets");
    // The first batch never waits; the 4 records it leaves are too few for a second one.
    for _ in 0..2 {
        at = source
            .latest_offset_until(&at, &ReadLimit::SourceDefault, &targets)
            .await
            .expect("next batch");
        assert_eq!(at.values().map(decode).collect::<Vec<_>>(), [9, 27]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn available_now_fails_when_its_targets_are_lost() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    broker.create_topic("u", 1);
    fill(&broker, "t", 0, 10).await;
    // Spark fails here whatever `failOnDataLoss` says.
    let source = source(
        &broker,
        &[
            ("subscribe", "t,u"),
            ("failOnDataLoss", "false"),
            ("fetchOffset.numRetries", "1"),
        ],
    );
    let start = BTreeMap::from([(split("t-0"), offset(0)), (split("u-0"), offset(0))]);
    let targets = source.prepare_available_now(&start).await.expect("targets");

    broker.truncate("t", 0, 4).expect("truncate");
    let e = source
        .latest_offset_until(&start, &ReadLimit::All, &targets)
        .await
        .expect_err("shorter than the target");
    assert_eq!(class(&e), ErrorClass::KrishivKafkaAvailableNowOffsetsLost);
    assert!(
        e.message().contains(
            "latest offset: Map(t-0 -> 4, u-0 -> 0), end offset: Map(t-0 -> 10, u-0 -> 0)"
        ),
        "{}",
        e.message()
    );

    assert!(broker.delete_topic("t"));
    broker.create_topic("t", 1);
    let gone = BTreeMap::from([(split("t-1"), offset(0)), (split("u-0"), offset(0))]);
    let e = source
        .latest_offset_until(&gone, &ReadLimit::All, &gone)
        .await
        .expect_err("a partition is gone");
    // KRISHIV_KAFKA_AVAILABLE_NOW_OFFSETS_LOST
    assert_eq!(class(&e), ErrorClass::KrishivKafkaAvailableNowOffsetsLost);
    assert!(
        e.message().contains(
            "latest offset: Set(t-0, u-0), topic-partitions for end offset: Set(t-1, u-0)"
        ),
        "{}",
        e.message()
    );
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
    let t0 = split("t-0");
    assert!(lenient.cut_back(&t0, &start[&t0], &until[&t0]));

    // The same for a topic created again with fewer records than were read.
    assert!(broker.delete_topic("t"));
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 5).await;
    let lenient = source(&broker, &[("subscribe", "t"), ("failOnDataLoss", "false")]);
    let until = lenient
        .latest_offset(&start, &ReadLimit::All)
        .await
        .expect("moves on");
    assert_eq!(decode(&until[&t0]), 5);
    assert!(lenient.cut_back(&t0, &start[&t0], &until[&t0]));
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

/// A restart with another `subscribe`: a topic that joined is read from its start, one that left is data loss.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_with_other_topics_reads_new_ones_and_refuses_to_drop_one() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    broker.create_topic("u", 1);
    fill(&broker, "u", 0, 3).await;
    let stored = BTreeMap::from([(split("t-0"), offset(0))]);

    let more = source(&broker, &[("subscribe", "t,u")]);
    assert_eq!(
        more.splits().await.expect("splits"),
        vec![split("t-0"), split("u-0")]
    );
    let start = more.initial_offset(split("u-0"), false).await.expect("o");
    assert_eq!(decode(&start), 0);

    let other = source(&broker, &[("subscribe", "u")]);
    let e = other
        .latest_offset(&stored, &ReadLimit::All)
        .await
        .expect_err("data loss");
    assert_eq!(class(&e), ErrorClass::KafkaDataLossPartitionsDeleted);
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

/// Reads until `n` records arrived.
async fn read_records(reader: &mut Box<dyn SplitReader>, n: usize) -> Vec<i64> {
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        while out.len() < n {
            match reader.next().await.expect("next") {
                SplitEvent::Data(batch) => out.extend(offsets(&[batch.data().clone()])),
                SplitEvent::End => panic!("a split without an end ended"),
                SplitEvent::SplitEnd => panic!("a Kafka partition never ends"),
                SplitEvent::Idle | SplitEvent::Watermark(_) => {}
            }
        }
    })
    .await
    .expect("the records arrive");
    out
}

/// A reader of `t-0` from 0 without an end.
async fn open_ended(source: &KafkaSource) -> Box<dyn SplitReader> {
    let units = source
        .read_units(split("t-0"), offset(0), None)
        .await
        .expect("units");
    source.reader(units[0].clone()).await.expect("reader")
}

const LENIENT: [(&str, &str); 4] = [
    ("subscribe", "t"),
    ("failOnDataLoss", "false"),
    ("kafkaConsumer.pollTimeoutMs", "300"),
    ("fetchOffset.retryIntervalMs", "10"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_truncated_log_restarts_a_read_without_an_end() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 5).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
    broker.truncate("t", 0, 2).expect("truncated");
    assert_eq!(read_records(&mut reader, 2).await, vec![0, 1]);
    assert_eq!(decode(&reader.position()), 2);
    assert!(source.data_lost());
    // Told once, with the position it went back from.
    let gaps = reader.take_gaps();
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    assert_eq!(gaps[0].split.source, source.id());
    assert_eq!(gaps[0].split.split, split("t-0"));
    assert_eq!((decode(&gaps[0].from), gaps[0].missing), (5, None));
    assert!(reader.take_gaps().is_empty());
}

/// An idle reader counts its fetches, and never counts past an answer that it has not dealt with:
/// two more than before the cut, and it has told the gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_counts_its_requests_only_after_it_told_a_gap() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 5).await;
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("failOnDataLoss", "false"),
            ("kafkaConsumer.pollTimeoutMs", "60000"),
        ],
    );
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
    let wait = Duration::from_secs(30);
    let before = reader.requests().expect("counted");
    tokio::time::timeout(wait, async {
        while reader.requests() < Some(before + 2) {
            let _idle = reader.next().await.expect("idle");
        }
    })
    .await
    .expect("an idle reader goes on asking");
    assert!(reader.take_gaps().is_empty());
    // The log ends at 5 again, where the reader stands.
    cut_and_refill(&broker, &mut reader, 3).await;
    let before = reader.requests().expect("counted");
    tokio::time::timeout(wait, async {
        while reader.take_gaps().is_empty() {
            assert!(reader.requests() < Some(before + 2), "counted, not told");
            let _event = reader.next().await.expect("goes back");
        }
    })
    .await
    .expect("the gap is told");
}

/// The client goes back to the cut without an error, so the records written there since come with
/// offsets the reader has already passed.
#[tokio::test(flavor = "multi_thread")]
async fn records_written_after_a_truncation_are_not_skipped() {
    // Below and past the reader's position of 5.
    for written in [2, 6] {
        for strict in [false, true] {
            let broker = FakeBroker::start().await.expect("broker");
            broker.create_topic("t", 1);
            fill(&broker, "t", 0, 5).await;
            // The long timeout leaves only the fetch to find the truncation.
            let source = source(
                &broker,
                &[
                    ("subscribe", "t"),
                    ("failOnDataLoss", if strict { "true" } else { "false" }),
                    ("kafkaConsumer.pollTimeoutMs", "60000"),
                ],
            );
            let mut reader = open_ended(&source).await;
            assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
            cut_and_refill(&broker, &mut reader, written).await;
            if strict {
                // Asking again does not get past it.
                for _ in 0..2 {
                    let e = failure(&mut reader).await;
                    assert_eq!(
                        class(&e),
                        ErrorClass::KafkaDataLossCouldNotReadOffsetRange,
                        "{e}"
                    );
                }
                assert_eq!(decode(&reader.position()), 5);
            } else {
                let end = 2 + i64::try_from(written).expect("small");
                let all: Vec<i64> = (0..end).collect();
                assert_eq!(read_records(&mut reader, all.len()).await, all);
                assert!(source.data_lost());
            }
        }
    }
}

/// As above for a read up to 8: it goes on with what its offsets hold now, or ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_truncation_during_a_bounded_read_is_data_loss() {
    for (written, strict, rest) in [
        (8, false, vec![5, 6, 7]),
        (1, false, vec![]),
        (8, true, vec![]),
    ] {
        let broker = FakeBroker::start().await.expect("broker");
        broker.create_topic("t", 1);
        fill(&broker, "t", 0, 5).await;
        let source = source(
            &broker,
            &[
                ("subscribe", "t"),
                ("failOnDataLoss", if strict { "true" } else { "false" }),
                ("kafkaConsumer.pollTimeoutMs", "60000"),
            ],
        );
        let units = source
            .read_units(split("t-0"), offset(0), Some(offset(8)))
            .await
            .expect("units");
        let mut reader = source.reader(units[0].clone()).await.expect("reader");
        assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
        cut_and_refill(&broker, &mut reader, written).await;
        if strict {
            let e = failure(&mut reader).await;
            assert_eq!(
                class(&e),
                ErrorClass::KafkaDataLossCouldNotReadOffsetRange,
                "{e}"
            );
            continue;
        }
        assert_eq!(read_records(&mut reader, rest.len()).await, rest);
        let end = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match reader.next().await.expect("next") {
                    SplitEvent::End => return,
                    SplitEvent::Data(_) => panic!("records past the end"),
                    SplitEvent::SplitEnd => panic!("a Kafka partition never ends"),
                    SplitEvent::Idle | SplitEvent::Watermark(_) => {}
                }
            }
        });
        end.await.expect("the read ends");
        assert_eq!(decode(&reader.position()), 8);
        assert!(source.data_lost());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_topic_never_moves_a_read_without_an_end_to_its_end() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    assert!(broker.delete_topic("t"));
    let e = failure(&mut reader).await;
    assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError);
    assert_eq!(decode(&reader.position()), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_unknown_partition_answer_is_not_a_deletion() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    let fault = broker.inject(
        Fault::new(ApiKey::ListOffsets)
            .times(1)
            .then(Control::Error(ErrorCode::UnknownTopicOrPartition)),
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        while fault.hits() == 0 {
            reader.next().await.expect("waits for records");
        }
    })
    .await
    .expect("the reader asks for the offsets");
    fill(&broker, "t", 0, 2).await;
    assert_eq!(read_records(&mut reader, 2).await, vec![3, 4]);
    assert!(!source.data_lost());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partition_without_initial_offsets_is_data_loss() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let retry = ("fetchOffset.retryIntervalMs", "10");
    let earliest = ("startingOffsets", "earliest");
    for at_query_start in [true, false] {
        let failing = source(&broker, &[("subscribe", "t"), earliest, retry]);
        let e = failing
            .initial_offset(split("t-5"), at_query_start)
            .await
            .expect_err("no offsets");
        assert_eq!(
            class(&e),
            ErrorClass::KafkaDataLossInitialOffsetNotFoundForPartitions
        );
        let lenient = source(
            &broker,
            &[
                ("subscribe", "t"),
                earliest,
                retry,
                ("failOnDataLoss", "false"),
            ],
        );
        let start = lenient
            .initial_offset(split("t-5"), at_query_start)
            .await
            .expect("offset");
        assert_eq!(decode(&start), 0);
        assert!(lenient.data_lost());
    }
}

/// Truncates `t-0` to 2 and writes `written` records there. The client also fetches between polls,
/// so fetches fail meanwhile: none may see the log cut but not refilled.
///
/// A fetch answered `FencedLeaderEpoch` makes the client check its position against the epoch of
/// the records it read. A real broker also reports the cut on the fetch itself; the fake one does
/// not, and the client also fetches a position it has not checked yet, so a fetch passes only
/// after an accepted check. A check made with metadata from before the cut is refused, and one
/// made before the client asks for metadata again may or may not be. Checks are therefore refused
/// here until the client has asked for metadata after the refill: a refusal makes it ask.
async fn cut_and_refill(broker: &FakeBroker, reader: &mut Box<dyn SplitReader>, written: usize) {
    const CUTTING: u8 = 0;
    const REFILLED: u8 = 1;
    const REFRESHED: u8 = 2;
    const CHECKED: u8 = 3;
    let stage = Arc::new(AtomicU8::new(CUTTING));
    let metadata = Arc::clone(&stage);
    broker.inject(Fault::new(ApiKey::Metadata).then_with(move |_| {
        let _ = metadata.compare_exchange(REFILLED, REFRESHED, Ordering::SeqCst, Ordering::SeqCst);
        Control::Pass
    }));
    let checks = Arc::clone(&stage);
    broker.inject(
        Fault::new(ApiKey::OffsetForLeaderEpoch).then_with(move |_| {
            match checks.compare_exchange(REFRESHED, CHECKED, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) | Err(CHECKED) => Control::Pass,
                Err(_) => Control::Error(ErrorCode::FencedLeaderEpoch),
            }
        }),
    );
    let now = Arc::clone(&stage);
    let fetches = broker.inject(Fault::new(ApiKey::Fetch).then_with(move |_| {
        if now.load(Ordering::SeqCst) == CHECKED {
            Control::Pass
        } else {
            Control::Error(ErrorCode::FencedLeaderEpoch)
        }
    }));
    wait_for_hit(&fetches, reader).await;
    broker.truncate("t", 0, 2).expect("truncated");
    fill(broker, "t", 0, written).await;
    stage.store(REFILLED, Ordering::SeqCst);
}

/// Answers fetches with `error`, which the client retries, so the polls return nothing. Returns
/// once a fetch has reached the broker and matched.
async fn stop_fetches(
    broker: &FakeBroker,
    reader: &mut Box<dyn SplitReader>,
    error: ErrorCode,
) -> FaultHandle {
    let fetches = broker.inject(Fault::new(ApiKey::Fetch).then(Control::Error(error)));
    wait_for_hit(&fetches, reader).await;
    fetches
}

/// Returns once `fault` has matched `n` requests.
async fn hits(fault: &FaultHandle, n: u64) {
    while fault.hits() < n {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_hit(fetches: &FaultHandle, reader: &mut Box<dyn SplitReader>) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while fetches.hits() == 0 {
            reader.next().await.expect("waits for records");
        }
    })
    .await
    .expect("the reader fetches");
}

#[tokio::test(flavor = "multi_thread")]
async fn records_that_arrive_after_an_idle_wait_do_not_fail_the_read() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    // The client retries a failed fetch after 100 ms, then twice as long each time: about 0.1, 0.3,
    // 0.7, 1.5 and 3.1 s after the first failure. The second wait (2.5 to 5 s) has to hold a retry.
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("failOnDataLoss", "false"),
            ("kafkaConsumer.pollTimeoutMs", "2500"),
            ("fetchOffset.retryIntervalMs", "10"),
        ],
    );
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    // The records are in the log when the wait times out, but no poll has returned them.
    let fetches = stop_fetches(&broker, &mut reader, ErrorCode::UnknownTopicOrPartition).await;
    fill(&broker, "t", 0, 2).await;
    let listings = broker.inject(Fault::new(ApiKey::ListOffsets).then(Control::Pass));
    tokio::time::timeout(Duration::from_secs(20), async {
        while listings.hits() == 0 {
            reader.next().await.expect("the first timeout only waits");
        }
    })
    .await
    .expect("the wait times out");
    fetches.remove();
    assert_eq!(read_records(&mut reader, 2).await, vec![3, 4]);
    assert!(!source.data_lost());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_without_an_end_that_stays_behind_fails() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    let _fetches = stop_fetches(&broker, &mut reader, ErrorCode::UnknownTopicOrPartition).await;
    fill(&broker, "t", 0, 2).await;
    let e = failure(&mut reader).await;
    assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError);
    assert!(e.to_string().contains("offset 3 of"), "{e}");
    assert_eq!(decode(&reader.position()), 3);
}

/// Reads until the reader fails.
async fn failure(reader: &mut Box<dyn SplitReader>) -> KrishivError {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Err(e) = reader.next().await {
                return e;
            }
        }
    })
    .await
    .expect("the reader does not hang")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_position_fails_a_read_without_an_end_by_default() {
    for deleted in [false, true] {
        let broker = FakeBroker::start().await.expect("broker");
        broker.create_topic("t", 1);
        fill(&broker, "t", 0, 5).await;
        let source = source(
            &broker,
            &[
                ("subscribe", "t"),
                ("kafkaConsumer.pollTimeoutMs", "300"),
                ("fetchOffset.retryIntervalMs", "10"),
            ],
        );
        let mut reader = open_ended(&source).await;
        assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
        if deleted {
            assert!(broker.delete_topic("t"));
        } else {
            broker.truncate("t", 0, 2).expect("truncated");
        }
        let e = failure(&mut reader).await;
        assert_eq!(
            class(&e),
            ErrorClass::KafkaDataLossCouldNotReadOffsetRange,
            "{e}"
        );
        assert!(!e.to_string().contains(&i64::MAX.to_string()), "{e}");
        assert_eq!(decode(&reader.position()), 5);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_offset_survives_one_unknown_partition_answer() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 5).await;
    // The long timeout leaves only the truncation itself to ask for the offsets.
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("failOnDataLoss", "false"),
            ("kafkaConsumer.pollTimeoutMs", "60000"),
            ("fetchOffset.retryIntervalMs", "10"),
        ],
    );
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 5).await, vec![0, 1, 2, 3, 4]);
    let fault = broker.inject(
        Fault::new(ApiKey::ListOffsets)
            .times(1)
            .then(Control::Error(ErrorCode::UnknownTopicOrPartition)),
    );
    broker.truncate("t", 0, 2).expect("truncated");
    assert_eq!(read_records(&mut reader, 2).await, vec![0, 1]);
    assert_eq!(fault.hits(), 1);
    assert!(source.data_lost());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_offset_in_range_that_stays_refused_fails_the_read() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    let refused =
        broker.inject(Fault::new(ApiKey::Fetch).then(Control::Error(ErrorCode::OffsetOutOfRange)));
    tokio::time::timeout(Duration::from_secs(20), async {
        while refused.hits() == 0 {
            reader.next().await.expect("waits for records");
        }
    })
    .await
    .expect("the reader fetches");
    fill(&broker, "t", 0, 2).await;
    let e = failure(&mut reader).await;
    assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError, "{e}");
    assert!(e.to_string().contains("offset 3 of"), "{e}");
    assert_eq!(decode(&reader.position()), 3);
    assert!(!source.data_lost());
}

/// As above with nothing left to read: a refusal is not a wait for new records.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_that_stays_at_the_end_of_the_log_fails_the_read() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 3).await;
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 3).await, vec![0, 1, 2]);
    let _refused =
        broker.inject(Fault::new(ApiKey::Fetch).then(Control::Error(ErrorCode::OffsetOutOfRange)));
    let e = failure(&mut reader).await;
    assert_eq!(class(&e), ErrorClass::KrishivKafkaClientError, "{e}");
    assert_eq!(decode(&reader.position()), 3);
    assert!(!source.data_lost());
}

/// A poll whose records have a gap asks for the earliest offset before the batch is ready. The
/// stream drops `next` when a control message comes first.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_or_failed_next_loses_no_record() {
    for control in [
        // `next` is dropped as soon as the request is at the broker, long before the answer.
        Control::Delay(Duration::from_secs(3)),
        Control::Error(ErrorCode::ClusterAuthorizationFailed),
    ] {
        let broker = FakeBroker::start().await.expect("broker");
        broker.create_topic("t", 1);
        let producer = kafka(&broker)
            .await
            .producer()
            .build_transactional("txn")
            .await
            .expect("transactional producer");
        // Offsets 1 and 3 are the transaction markers.
        for _ in 0..2 {
            producer.begin().expect("begin");
            let _ = producer
                .send(Record::new("t", b"a".to_vec()).partition(0))
                .await
                .expect("send");
            producer.commit().await.expect("commit");
        }
        // The long timeout leaves only the gap to ask for the offsets.
        let source = source(
            &broker,
            &[("subscribe", "t"), ("kafkaConsumer.pollTimeoutMs", "60000")],
        );
        let mut reader = open_ended(&source).await;
        let fault = broker.inject(
            Fault::new(ApiKey::ListOffsets)
                .times(1)
                .then(control.clone()),
        );
        tokio::time::timeout(Duration::from_secs(20), async {
            while fault.hits() == 0 {
                let next = if matches!(control, Control::Delay(_)) {
                    tokio::select! {
                        next = reader.next() => next,
                        () = hits(&fault, 1) => break,
                    }
                } else {
                    reader.next().await
                };
                assert!(
                    !matches!(next, Ok(SplitEvent::Data(_))),
                    "{control:?}: a batch before the fault"
                );
            }
        })
        .await
        .expect("the reader asks for the earliest offset");
        assert_eq!(decode(&reader.position()), 0, "{control:?}");
        assert_eq!(
            read_records(&mut reader, 2).await,
            vec![0, 2],
            "{control:?}"
        );
    }
}

/// The log ends in a transaction marker, which no poll returns as a record.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_without_an_end_waits_behind_a_transaction_marker() {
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
    producer.commit().await.expect("commit");
    let source = source(&broker, &LENIENT);
    let mut reader = open_ended(&source).await;
    assert_eq!(read_records(&mut reader, 1).await, vec![0]);
    // Three poll timeouts: each asks for the earliest and the latest offset.
    let listings = broker.inject(Fault::new(ApiKey::ListOffsets).then(Control::Pass));
    tokio::time::timeout(Duration::from_secs(20), async {
        while listings.hits() < 6 {
            reader.next().await.expect("waits for records");
        }
    })
    .await
    .expect("the polls time out");
    assert_eq!(decode(&reader.position()), 2);
    fill(&broker, "t", 0, 1).await;
    assert_eq!(read_records(&mut reader, 1).await, vec![2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_reads_the_topics_it_matches_now() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("other", 1);
    let source = source(&broker, &[("subscribePattern", "log-.*")]);
    assert_eq!(source.splits().await.expect("splits"), Vec::new());
    broker.create_topic("log-a", 2);
    broker.create_topic("my-log-b", 1);
    assert_eq!(
        source.splits().await.expect("splits"),
        vec![split("log-a-0"), split("log-a-1"), split("my-log-b-0")]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn starting_timestamps_find_the_first_record_at_or_after_them() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    let record = |partition, ms| {
        Record::new("t", b"v".to_vec())
            .partition(partition)
            .timestamp(ms)
    };
    produce(
        &broker,
        vec![
            record(0, 1_000),
            record(0, 2_000),
            record(0, 3_000),
            record(1, 5_000),
        ],
    )
    .await;
    let start = |source: KafkaSource, name: &'static str| async move {
        source
            .initial_offset(split(name), true)
            .await
            .map(|o| decode(&o))
    };
    let global = |extra: &[(&str, &str)]| {
        let mut options = vec![("subscribe", "t")];
        options.extend(extra);
        source(&broker, &options)
    };

    let at = [("startingTimestamp", "1500")];
    assert_eq!(start(global(&at), "t-0").await.expect("o"), 1);
    assert_eq!(start(global(&at), "t-1").await.expect("o"), 0);

    let late = ("startingTimestamp", "4000");
    let e = start(global(&[late]), "t-0").await.expect_err("no match");
    assert_eq!(
        class(&e),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    let expected = "No offset matched from request of topic-partition t-0 and timestamp 4000.";
    assert!(e.message().contains(expected), "{e}");
    let latest = ("startingOffsetsByTimestampStrategy", "latest");
    assert_eq!(start(global(&[late, latest]), "t-0").await.expect("o"), 3);

    let each = [("startingOffsetsByTimestamp", r#"{"t":{"0":3000,"1":1}}"#)];
    assert_eq!(start(global(&each), "t-0").await.expect("o"), 2);
    assert_eq!(start(global(&each), "t-1").await.expect("o"), 0);
    let partial = [("startingOffsetsByTimestamp", r#"{"t":{"0":3000}}"#)];
    let e = start(global(&partial), "t-0").await.expect_err("mismatch");
    assert_eq!(class(&e), ErrorClass::KrishivInvalidFormatOptionValue);
    let expected = "Partitions specified for Kafka timestamp based start offsets don't match";
    assert!(e.message().contains(expected), "{e}");
}

/// The end of `t-0` in the batch planned from `from`.
async fn end_of(source: &KafkaSource, from: i64, limit: &ReadLimit) -> i64 {
    let start = BTreeMap::from([(split("t-0"), offset(from))]);
    let until = source.latest_offset(&start, limit).await.expect("latest");
    decode(&until[&split("t-0")])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_below_the_minimum_waits() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 2).await;
    let source = source(
        &broker,
        &[("subscribe", "t"), ("minOffsetsPerTrigger", "3")],
    );
    let all = ReadLimit::SourceDefault;
    assert_eq!(end_of(&source, 0, &all).await, 2, "the first never waits");
    fill(&broker, "t", 0, 2).await;
    assert_eq!(end_of(&source, 2, &all).await, 2, "2 new offsets wait");
    fill(&broker, "t", 0, 1).await;
    assert_eq!(end_of(&source, 2, &all).await, 5, "3 new offsets go");
}

/// `Trigger.Once` asks for everything available: neither `maxOffsetsPerTrigger` nor
/// `minOffsetsPerTrigger` holds (Spark's `KafkaMicroBatchStream.latestOffset`).
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_of_everything_available_ignores_the_limits() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 9).await;
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("minOffsetsPerTrigger", "5"),
            ("maxOffsetsPerTrigger", "6"),
        ],
    );
    let own = ReadLimit::SourceDefault;
    assert_eq!(end_of(&source, 0, &own).await, 6, "the maximum holds");
    assert_eq!(end_of(&source, 6, &own).await, 6, "3 new offsets wait");
    assert_eq!(end_of(&source, 6, &ReadLimit::All).await, 9, "no minimum");
    assert_eq!(end_of(&source, 0, &ReadLimit::All).await, 9, "no maximum");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_waits_no_longer_than_the_delay() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    fill(&broker, "t", 0, 1).await;
    let source = source(
        &broker,
        &[
            ("subscribe", "t"),
            ("minOffsetsPerTrigger", "100"),
            ("maxTriggerDelay", "1ms"),
        ],
    );
    assert_eq!(end_of(&source, 0, &ReadLimit::SourceDefault).await, 1);
    fill(&broker, "t", 0, 1).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(end_of(&source, 1, &ReadLimit::SourceDefault).await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn min_partitions_cuts_the_ranges_of_an_epoch() {
    let broker = FakeBroker::start().await.expect("broker");
    let epoch = BTreeMap::from([
        (split("t-0"), (offset(0), offset(1))),
        (split("t-1"), (offset(4), offset(4))),
        (split("t-2"), (offset(10), offset(110))),
    ]);
    let units = |extra: &'static [(&str, &str)]| {
        let mut options = vec![("subscribe", "t")];
        options.extend(extra);
        let (source, epoch) = (source(&broker, &options), epoch.clone());
        async move {
            source.read_epoch_units(&epoch).await.map(|units| {
                let unit = |bytes: &[u8]| i64::from_le_bytes(bytes.try_into().expect("an i64"));
                units
                    .iter()
                    .map(|u| {
                        let (from, to) = (unit(&u.descriptor[..8]), unit(&u.descriptor[8..]));
                        (u.split.clone(), u.index, from, to)
                    })
                    .collect::<Vec<_>>()
            })
        }
    };
    assert_eq!(
        units(&[]).await.expect("units"),
        [(split("t-0"), 0, 0, 1), (split("t-2"), 0, 10, 110)]
    );
    assert_eq!(
        units(&[("minPartitions", "3")]).await.expect("units"),
        [
            (split("t-0"), 0, 0, 1),
            (split("t-2"), 0, 10, 60),
            (split("t-2"), 1, 60, 110)
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_partitions_hide_new_ones_until_the_ttl() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let with = |ttl| {
        let options = [("subscribe", "t"), ("partition.metadata.cache.ttl.ms", ttl)];
        source(&broker, &options)
    };
    let (long, short, off) = (with("600000"), with("1"), with("-1"));
    for source in [&long, &short, &off] {
        assert_eq!(source.splits().await.expect("splits").len(), 1);
    }
    assert_eq!(broker.add_partitions("t", 2), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(long.splits().await.expect("splits").len(), 1);
    assert_eq!(short.splits().await.expect("splits").len(), 2);
    assert_eq!(off.splits().await.expect("splits").len(), 2);
    // Past the cache, which then knows the new one.
    assert_eq!(long.splits_now().await.expect("splits").len(), 2);
    assert_eq!(long.splits().await.expect("splits").len(), 2);
}
