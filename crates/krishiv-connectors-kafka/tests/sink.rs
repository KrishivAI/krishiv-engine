// SPDX-License-Identifier: Apache-2.0
//! The Kafka sink against krafka's in-process `FakeBroker`: at-least-once writes, transactions with their
//! progress marks, fencing, and what the sink refuses.
#![expect(
    clippy::expect_used,
    reason = "test helpers fail the test on a broker error or an unexpected end"
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use krafka::admin::{
    CreateTopicsOptions, ListOffsetsOptions, NewTopic, OffsetSpec, TopicPartition,
};
use krafka::consumer::{AutoOffsetReset, IsolationLevel};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_kafka::KafkaSink;
use krishiv_exec::{
    ExecConfig, Executor, ExecutorConfig, OperatorId, QueryContext, TaskContext, TokioExecutor,
    WorkloadClass,
};
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_stream::marked::{MarkRead, MarkedSink, MarkedWriter};
use krishiv_stream::txn_mark::{MarkKey, ProgressMark};
use krishiv_stream::{Delivery, StreamSink, StreamTaskContext, TxnPayload};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, RecordId, SinkId, TaskId};
use krishiv_types::{DataType, StructField, StructType};

const QUERY: QueryId = QueryId(7);
const PROGRESS: &str = "marks";

fn options(broker: &FakeBroker, more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut all = BTreeMap::from([
        (
            "kafka.bootstrap.servers".to_owned(),
            broker.bootstrap_servers(),
        ),
        ("topic".to_owned(), "t".to_owned()),
    ]);
    all.extend(more.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
    all
}

fn schema() -> StructType {
    StructType::new(vec![StructField::new("value", DataType::String, true)])
}

fn sink(broker: &FakeBroker, exactly_once: bool, more: &[(&str, &str)]) -> KafkaSink {
    KafkaSink::try_new(
        SinkId::default_single(),
        &options(broker, more),
        &schema(),
        exactly_once,
    )
    .expect("a sink")
}

/// A sink with exactly-once writes whose progress topic fits a broker of one node.
fn marked(broker: &FakeBroker, more: &[(&str, &str)]) -> KafkaSink {
    let mut all = vec![
        ("krishiv.progressTopic", PROGRESS),
        ("krishiv.progressTopic.replicationFactor", "1"),
    ];
    all.extend(more);
    sink(broker, true, &all)
}

fn rows(values: &[&str]) -> Batch {
    let column: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
    Batch::new(RecordBatch::try_from_iter([("value", column)]).expect("a batch"))
}

fn key(task: u32) -> MarkKey {
    MarkKey {
        query_id: QUERY,
        sink_id: SinkId::default_single(),
        task,
    }
}

fn mark(task: u32, epoch: u64) -> ProgressMark {
    ProgressMark {
        key: key(task),
        epoch: EpochId(epoch),
        record_id: RecordId(u128::from(epoch) + 100),
        generation: 1,
        parallelism: 2,
    }
}

async fn kafka(broker: &FakeBroker) -> Kafka {
    Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .expect("connect")
}

/// The committed values of partition 0 of `topic`.
async fn committed(broker: &FakeBroker, topic: &str) -> Vec<String> {
    let kafka = kafka(broker).await;
    let partition = TopicPartition::new(topic, 0);
    let ends = kafka
        .admin()
        .list_offsets(
            vec![(partition.clone(), OffsetSpec::Latest)],
            ListOffsetsOptions::default().read_committed(true),
        )
        .await
        .expect("offsets");
    let end = ends
        .into_iter()
        .find(|(p, _)| *p == partition)
        .expect("the partition")
        .1
        .expect("an offset")
        .offset;
    let consumer = kafka
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::None)
        .enable_auto_commit(false)
        .isolation_level(IsolationLevel::ReadCommitted)
        .build()
        .await
        .expect("a consumer");
    consumer.assign(topic, vec![0]).await.expect("assign");
    consumer.seek(topic, 0, 0).await.expect("seek");
    let mut values = Vec::new();
    while consumer.position(topic, 0).await.expect("a position") < end {
        for record in consumer
            .poll(Duration::from_millis(100))
            .await
            .expect("poll")
        {
            let value = record.value.expect("a value");
            values.push(String::from_utf8(value.to_vec()).expect("UTF-8"));
        }
    }
    values
}

fn marks_of(sink: &KafkaSink) -> &dyn MarkedSink {
    sink.marks().expect("an exactly-once sink")
}

async fn prepared(sink: &KafkaSink, tasks: u32) -> &dyn MarkedSink {
    let marks = marks_of(sink);
    marks
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect("a progress topic");
    marks
        .fence(&QUERY, &SinkId::default_single(), 1, 0..tasks)
        .await
        .expect("fenced");
    marks
}

async fn read(marks: &dyn MarkedSink) -> Result<Vec<ProgressMark>, KrishivError> {
    marks
        .read_marks(&QUERY, &SinkId::default_single(), MarkRead::End)
        .await
}

async fn write(writer: &mut dyn MarkedWriter, values: &[&str], mark: &ProgressMark) {
    writer.write(&rows(values)).await.expect("written");
    writer.flush().await.expect("flushed");
    writer.commit(mark).await.expect("committed");
}

fn context() -> StreamTaskContext {
    let query = QueryContext::new(
        krishiv_exec::QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        TreePool::new(&MemoryConfig {
            limit: Some(1 << 28),
            ..MemoryConfig::default()
        }),
    );
    let executor: Arc<dyn Executor> =
        TokioExecutor::new(&ExecutorConfig::default()).expect("an executor");
    StreamTaskContext {
        query: QUERY,
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 1,
        writer: krishiv_stream::WriterId([1; 16]),
        conf: Arc::new(BTreeMap::new()),
        key_groups: 0..128,
        released: krishiv_stream::ReleasedThrough::default(),
        first_epoch: krishiv_types::stream::EpochId(0),
        exec: Arc::new(TaskContext::for_stream(
            query,
            executor,
            OperatorId(1),
            "kafka_sink_test",
        )),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn at_least_once_rows_are_on_the_topic_after_prepare() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let sink = sink(&broker, false, &[]);
    assert_eq!(sink.delivery(), Delivery::AtLeastOnceRow);
    assert!(sink.marks().is_none());
    let mut writer = sink.writer(&context()).expect("a writer");
    writer.write(&rows(&["a", "b"])).await.expect("written");
    writer.write(&rows(&["c"])).await.expect("written");
    let txn = writer.prepare(EpochId(3)).await.expect("prepared");
    assert_eq!(txn.payload, TxnPayload::None);
    assert_eq!(committed(&broker, "t").await, ["a", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_the_broker_refuses_fails_the_epoch() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let sink = sink(&broker, false, &[]);
    let _refused = broker.inject(
        Fault::new(ApiKey::Produce)
            .topic("t")
            .then(Control::Error(ErrorCode::TopicAuthorizationFailed)),
    );
    let mut writer = sink.writer(&context()).expect("a writer");
    let written = writer.write(&rows(&["a"])).await;
    let e = match written {
        Ok(()) => writer
            .prepare(EpochId(0))
            .await
            .expect_err("the refused row fails prepare"),
        Err(e) => e,
    };
    assert_eq!(e.error_class(), ErrorClass::KrishivKafkaClientError);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_and_their_mark_appear_together_at_the_commit() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let sink = marked(&broker, &[]);
    assert_eq!(sink.delivery(), Delivery::ExactlyOnce);
    assert!(sink.writer(&context()).is_err());
    let marks = prepared(&sink, 2).await;
    assert_eq!(read(marks).await.expect("marks"), []);

    let mut writer = marks.task_writer(&key(0)).expect("a writer");
    writer.write(&rows(&["a", "b"])).await.expect("written");
    writer.flush().await.expect("flushed");
    assert_eq!(committed(&broker, "t").await, Vec::<String>::new());

    writer.commit(&mark(0, 4)).await.expect("committed");
    assert_eq!(committed(&broker, "t").await, ["a", "b"]);
    assert_eq!(read(marks).await.expect("marks"), [mark(0, 4)]);

    // The producer is taken once per fence.
    assert!(marks.task_writer(&key(0)).is_err());

    // The newest mark of each task counts.
    let mut other = marks.task_writer(&key(1)).expect("a writer");
    write(other.as_mut(), &["c"], &mark(1, 5)).await;
    write(writer.as_mut(), &["d"], &mark(0, 6)).await;
    assert_eq!(read(marks).await.expect("marks"), [mark(0, 6), mark(1, 5)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn fencing_aborts_what_an_earlier_run_left_open() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let old = marked(&broker, &[]);
    let old_marks = prepared(&old, 1).await;
    let mut stale = old_marks.task_writer(&key(0)).expect("a writer");
    write(stale.as_mut(), &["kept"], &mark(0, 1)).await;
    stale.write(&rows(&["dropped"])).await.expect("written");
    stale.flush().await.expect("flushed");

    let new = marked(&broker, &[]);
    let marks = prepared(&new, 1).await;
    assert_eq!(read(marks).await.expect("marks"), [mark(0, 1)]);
    let e = stale
        .commit(&mark(0, 2))
        .await
        .expect_err("a fenced producer commits nothing");
    assert_eq!(e.error_class(), ErrorClass::KrishivKafkaClientError);

    let mut writer = marks.task_writer(&key(0)).expect("a writer");
    write(writer.as_mut(), &["again"], &mark(0, 2)).await;
    assert_eq!(committed(&broker, "t").await, ["kept", "again"]);
    assert_eq!(read(marks).await.expect("marks"), [mark(0, 2)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_ran_out_of_time_is_named() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 1);
    let sink = marked(&broker, &[("kafka.transaction.timeout.ms", "200")]);
    let marks = prepared(&sink, 1).await;
    let mut writer = marks.task_writer(&key(0)).expect("a writer");
    writer.write(&rows(&["a"])).await.expect("written");
    writer.flush().await.expect("flushed");
    tokio::time::sleep(Duration::from_millis(250)).await;
    broker.abort_transaction(&key(0).transactional_id());
    let e = writer
        .commit(&mark(0, 9))
        .await
        .expect_err("the transaction is gone");
    assert_eq!(e.error_class(), ErrorClass::KrishivKafkaTransactionTimeout);
    let text = e.to_string();
    assert!(text.contains('9') && text.contains("200"), "{text}");
    assert_eq!(committed(&broker, "t").await, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_above_the_brokers_limit_is_a_wrong_option() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.with_state(|state| state.transaction_max_timeout_ms = 1_000);
    broker.create_topic("t", 1);
    let sink = marked(&broker, &[("kafka.transaction.timeout.ms", "5000")]);
    let marks = marks_of(&sink);
    marks
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect("a progress topic");
    let e = marks
        .fence(&QUERY, &SinkId::default_single(), 1, 0..1)
        .await
        .expect_err("the broker allows less");
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
    let text = e.to_string();
    assert!(text.contains("transaction.max.timeout.ms"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_progress_topic_that_loses_marks_is_refused() {
    let broker = FakeBroker::start().await.expect("broker");
    // The broker's default for a topic is `cleanup.policy=delete`.
    broker.create_topic(PROGRESS, 1);
    let sink = marked(&broker, &[]);
    let e = marks_of(&sink)
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect_err("not compacted");
    assert!(e.to_string().contains("cleanup.policy"), "{e}");

    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic(PROGRESS, 3);
    let sink = marked(&broker, &[]);
    let e = marks_of(&sink)
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect_err("several partitions");
    assert!(e.to_string().contains("3 partitions"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compacted_topic_made_before_is_used() {
    let broker = FakeBroker::start().await.expect("broker");
    let kafka = kafka(&broker).await;
    let mut topic = NewTopic::new(PROGRESS, 1, 1).expect("a topic");
    topic
        .configs
        .insert("cleanup.policy".to_owned(), "compact".to_owned());
    for (_, created) in kafka
        .admin()
        .create_topics([topic], CreateTopicsOptions::default())
        .await
        .expect("created")
    {
        created.expect("created");
    }
    let sink = marked(&broker, &[]);
    let target = marks_of(&sink)
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect("used");
    assert_eq!(&*target.topic, PROGRESS);
    assert!(!target.cluster.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_this_querys_marks_are_read_and_foreign_records_are_refused() {
    let broker = FakeBroker::start().await.expect("broker");
    let sink = marked(&broker, &[]);
    let marks = prepared(&sink, 1).await;
    let producer = kafka(&broker)
        .await
        .producer()
        .build()
        .await
        .expect("a producer");
    let mut other = mark(0, 8);
    other.key.query_id = QueryId(8);
    for m in [&other, &mark(1, 3)] {
        let value = m.encode().expect("a mark");
        let _ = producer
            .send(Record::new(PROGRESS, value).key(m.key.to_bytes()))
            .await
            .expect("sent");
    }
    assert_eq!(read(marks).await.expect("marks"), [mark(1, 3)]);

    let _ = producer
        .send(Record::new(PROGRESS, "x").key("someone else"))
        .await
        .expect("sent");
    let e = read(marks).await.expect_err("a foreign record");
    assert!(e.to_string().contains("no key of a sink task"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mark_read_waits_for_an_open_transaction_and_says_so() {
    let broker = FakeBroker::start().await.expect("broker");
    let sink = marked(&broker, &[("krishiv.progressReadTimeoutMs", "300")]);
    let marks = prepared(&sink, 1).await;
    let blocker = kafka(&broker)
        .await
        .producer()
        .build_transactional("someone-else")
        .await
        .expect("a producer");
    blocker.begin().expect("begun");
    let _ = blocker
        .send(Record::new(PROGRESS, mark(1, 1).encode().expect("a mark")).key(key(1).to_bytes()))
        .await
        .expect("sent");
    let e = read(marks).await.expect_err("the transaction is open");
    let text = e.to_string();
    assert!(text.contains("open transaction"), "{text}");
    assert!(text.contains("krishiv.progressReadTimeoutMs"), "{text}");
    blocker.commit().await.expect("committed");
    assert_eq!(read(marks).await.expect("marks"), [mark(1, 1)]);
}

#[test]
fn the_output_identity_names_the_topic_and_the_partitioning() {
    let identity = |options: &[(&str, &str)], fields: Vec<StructField>| {
        let options = options
            .iter()
            .chain(&[("kafka.bootstrap.servers", "localhost:1")])
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let sink = KafkaSink::try_new(
            SinkId::default_single(),
            &options,
            &StructType::new(fields),
            true,
        )
        .expect("a sink");
        marks_of(&sink).output_identity()
    };
    let column = |name: &str| StructField::new(name, DataType::String, true);
    assert_eq!(
        identity(&[("topic", "t")], vec![column("value")]),
        "kafka topic=\"t\""
    );
    assert_eq!(
        identity(&[], vec![column("value"), column("topic")]),
        "kafka topic column"
    );
}

/// The default name of the progress topic is known only with the query's id.
#[tokio::test(flavor = "multi_thread")]
async fn the_topic_of_the_rows_is_never_the_default_progress_topic() {
    let broker = FakeBroker::start().await.expect("a broker");
    let name = format!("krishiv-progress-{QUERY}");
    let more = [
        ("topic", name.as_str()),
        ("krishiv.progressTopic.replicationFactor", "1"),
    ];
    let sink = sink(&broker, true, &more);
    let refused = marks_of(&sink)
        .target(&QUERY, &SinkId::default_single())
        .await
        .expect_err("one topic for both")
        .to_string();
    assert!(refused.contains("need two topics"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_names_the_progress_topic_is_refused() {
    let broker = FakeBroker::start().await.expect("a broker");
    broker.create_topic("t", 1);
    let mut options = options(
        &broker,
        &[
            ("krishiv.progressTopic", PROGRESS),
            ("krishiv.progressTopic.replicationFactor", "1"),
        ],
    );
    options.remove("topic");
    let schema = StructType::new(vec![
        StructField::new("topic", DataType::String, true),
        StructField::new("value", DataType::String, true),
    ]);
    let sink =
        KafkaSink::try_new(SinkId::default_single(), &options, &schema, true).expect("a sink");
    let marks = prepared(&sink, 1).await;
    let batch = |topic: &str| {
        let text = |value: &str| Arc::new(StringArray::from(vec![value])) as ArrayRef;
        let columns = [("topic", text(topic)), ("value", text("a"))];
        Batch::new(RecordBatch::try_from_iter(columns).expect("a batch"))
    };
    let mut writer = marks.task_writer(&key(0)).expect("a writer");
    writer.write(&batch("t")).await.expect("another topic");
    let refused = writer
        .write(&batch(PROGRESS))
        .await
        .expect_err("the progress topic")
        .to_string();
    assert!(refused.contains("need two topics"), "{refused}");
    drop(writer);
    // The query can start again: nothing but marks is in the progress topic.
    assert_eq!(read(marks).await.expect("marks"), []);
}
