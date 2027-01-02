// SPDX-License-Identifier: Apache-2.0
//! `readStream` and `writeStream` with `format("kafka")` through a session, against krafka's in-process `FakeBroker`.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on a broker error or a query that does not get on"
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use krafka::admin::{ListOffsetsOptions, OffsetSpec, TopicPartition};
use krafka::consumer::{AutoOffsetReset, IsolationLevel};
use krafka::testing::FakeBroker;
use krafka::{Kafka, Record};
use krishiv_common::error::KrishivError;
use krishiv_connectors_kafka::{KafkaSinkFactory, KafkaSourceFactory};
use krishiv_session::{DataFrame, DataStreamWriter, EngineRuntime, Session, Trigger};
use krishiv_stream::log_entry::{EntryKind, LOG_DIR, decode_entry, entry_slot};

const WAIT: Duration = Duration::from_secs(60);

fn session(config: &[(&str, &str)]) -> Session {
    let runtime = config
        .iter()
        .fold(EngineRuntime::builder(), |b, (k, v)| b.config(*k, *v))
        .stream_source(Arc::new(KafkaSourceFactory))
        .stream_sink(Arc::new(KafkaSinkFactory))
        .build()
        .expect("runtime");
    Session::builder()
        .runtime(runtime)
        .build()
        .expect("session")
}

/// Sends `n` records with the values `from..from + n` to partition 0 or 1 of `t`, by turns.
async fn send(broker: &FakeBroker, from: i32, n: i32) {
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .expect("connect");
    let producer = kafka.producer().build().await.expect("producer");
    for i in from..from + n {
        let record = Record::new("t", i.to_string().into_bytes()).partition(i % 2);
        let _ = producer.send(record).await.expect("send");
    }
    let _ = producer.close().await;
}

fn read(s: &Session, broker: &FakeBroker, extra: &[(&str, &str)]) -> DataFrame {
    s.read_stream()
        .format("kafka")
        .option("kafka.bootstrap.servers", &broker.bootstrap_servers())
        .option("subscribe", "t")
        .option("startingOffsets", "earliest")
        .options(extra.iter().copied())
        .load()
        .and_then(|df| df.select_expr(["CAST(CAST(value AS STRING) AS INT) AS n", "partition"]))
        .expect("load")
}

/// Waits until the table `name` holds `rows` rows.
async fn filled(s: &Session, name: &str, rows: u64) {
    let query = format!("SELECT * FROM {name}");
    let wait = async {
        loop {
            let frame = s.sql(&query).await.expect("sql");
            if frame.count().await.expect("count") >= rows {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    if tokio::time::timeout(WAIT, wait).await.is_err() {
        panic!("{name} never had {rows} rows");
    }
}

/// Every value in `0..rows` is in the table `name` once, from the partition it was sent to.
async fn holds_each_once(s: &Session, name: &str, rows: u64) {
    let good = format!(
        "SELECT * FROM (SELECT count(*) = {rows} AND count(DISTINCT n) = {rows} AND min(n) = 0 \
         AND max(n) = {rows} - 1 AND bool_and(partition = n % 2) AS good FROM {name}) WHERE good"
    );
    let found = s.sql(&good).await.expect("sql").count().await;
    assert_eq!(found.expect("count"), 1, "{name}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_reads_what_is_there_and_what_comes() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    send(&broker, 0, 10).await;
    let s = session(&[]);
    let writer = read(&s, &broker, &[]).write_stream().format("memory");
    let query = writer.query_name("live").start().await.expect("start");
    filled(&s, "live", 10).await;
    send(&broker, 10, 10).await;
    filled(&s, "live", 20).await;
    query.stop().await.expect("stop");
    assert!(query.exception().is_none());
    holds_each_once(&s, "live", 20).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn available_now_reads_in_limited_batches_and_ends() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    send(&broker, 0, 10).await;
    let s = session(&[]);
    let query = read(&s, &broker, &[("maxOffsetsPerTrigger", "4")])
        .write_stream()
        .format("memory")
        .query_name("now")
        .trigger(Trigger::AvailableNow)
        .start()
        .await
        .expect("start");
    tokio::time::timeout(WAIT, query.await_termination())
        .await
        .expect("the query ends")
        .expect("without an error");
    holds_each_once(&s, "now", 10).await;
    let batches = query.recent_progress();
    assert!(batches.len() >= 3, "{} batches", batches.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn min_partitions_splits_a_batch_and_keeps_each_row_once() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    send(&broker, 0, 20).await;
    let s = session(&[]);
    let query = read(&s, &broker, &[("minPartitions", "7")])
        .write_stream()
        .format("memory")
        .query_name("cut")
        .trigger(Trigger::AvailableNow)
        .start()
        .await
        .expect("start");
    tokio::time::timeout(WAIT, query.await_termination())
        .await
        .expect("the query ends")
        .expect("without an error");
    holds_each_once(&s, "cut", 20).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_topic_fails_the_query_and_not_load() {
    let broker = FakeBroker::start().await.expect("broker");
    let s = session(&[]);
    let retries = [("fetchOffset.numRetries", "1")];
    let writer = read(&s, &broker, &retries).write_stream().format("memory");
    let failed: Result<(), KrishivError> = match writer.query_name("none").start().await {
        Ok(query) => tokio::time::timeout(WAIT, query.await_termination())
            .await
            .expect("the query ends")
            .map(drop),
        Err(e) => Err(e),
    };
    assert!(failed.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_enforced_egress_policy_refuses_the_start_and_not_load() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    let s = session(&[("krishiv.io.egress.privateAddresses", "deny")]);
    let writer = read(&s, &broker, &[]).write_stream().format("memory");
    let e = writer
        .query_name("none")
        .start()
        .await
        .expect_err("refused");
    assert_eq!(e.error_class().name(), "KRISHIV_CONNECTOR_UNAVAILABLE");
    assert!(s.streams().active().is_empty());
}

const EXACTLY_ONCE: (&str, &str) = ("krishiv.stream.delivery", "exactly_once");

/// Copies the values of `t` to `out`, at most four records in a batch.
fn copy(s: &Session, broker: &FakeBroker, checkpoint: &Path) -> DataStreamWriter {
    read(s, broker, &[("maxOffsetsPerTrigger", "4")])
        .select_expr(["CAST(n AS STRING) AS value"])
        .expect("select")
        .write_stream()
        .format("kafka")
        .option("kafka.bootstrap.servers", &broker.bootstrap_servers())
        .option("topic", "out")
        .option("checkpointLocation", &checkpoint.display().to_string())
        .trigger(Trigger::AvailableNow)
}

async fn run(writer: DataStreamWriter) {
    let query = writer.start().await.expect("start");
    tokio::time::timeout(WAIT, query.await_termination())
        .await
        .expect("the query ends")
        .expect("without an error");
}

/// The committed values of `out`, which has one partition, in order of their numbers.
async fn written(broker: &FakeBroker) -> Vec<i32> {
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .expect("connect");
    let partition = TopicPartition::new("out", 0);
    let ends = kafka
        .admin()
        .list_offsets(
            vec![(partition.clone(), OffsetSpec::Latest)],
            ListOffsetsOptions::default().read_committed(true),
        )
        .await
        .expect("offsets");
    let (_, end) = ends
        .into_iter()
        .find(|(p, _)| *p == partition)
        .expect("the partition");
    let end = end.expect("an offset").offset;
    let consumer = kafka
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::None)
        .enable_auto_commit(false)
        .isolation_level(IsolationLevel::ReadCommitted)
        .build()
        .await
        .expect("a consumer");
    consumer.assign("out", vec![0]).await.expect("assign");
    consumer.seek("out", 0, 0).await.expect("seek");
    let mut values = Vec::new();
    while consumer.position("out", 0).await.expect("a position") < end {
        for record in consumer
            .poll(Duration::from_millis(100))
            .await
            .expect("poll")
        {
            let value = record.value.expect("a value");
            let text = std::str::from_utf8(&value).expect("UTF-8");
            values.push(text.parse().expect("a number"));
        }
    }
    values.sort_unstable();
    values
}

/// The files of the checkpoint folder `name`.
fn files(checkpoint: &Path, name: &str) -> Vec<(String, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(checkpoint.join(name)) else {
        return Vec::new();
    };
    entries
        .map(|entry| {
            let entry = entry.expect("an entry");
            let name = entry.file_name().into_string().expect("UTF-8");
            (name, entry.path())
        })
        .collect()
}

/// Takes the last checkpoint and all written after it out of the folder: what a crash leaves
/// between the sink's write of an epoch and the epoch's checkpoint.
fn forget_the_last_epoch(checkpoint: &Path) {
    let remove = |path: &Path| std::fs::remove_file(path).expect("remove");
    let log: Vec<_> = files(checkpoint, LOG_DIR)
        .into_iter()
        .filter_map(|(name, path)| Some((entry_slot(&name)?, path)))
        .collect();
    let (last, epoch) = log
        .iter()
        .filter_map(|(slot, path)| {
            let entry = decode_entry(&std::fs::read(path).expect("read")).expect("an entry");
            (entry.kind == EntryKind::Checkpoint).then_some((*slot, entry.header.epoch?))
        })
        .max()
        .expect("a checkpoint");
    for (_, path) in log.iter().filter(|(slot, _)| *slot >= last) {
        remove(path);
    }
    for (name, path) in files(checkpoint, "log-hints") {
        if name.parse::<u64>().is_ok_and(|slot| slot >= last) {
            remove(&path);
        }
    }
    for (name, path) in files(checkpoint, "commits") {
        if name.parse() == Ok(epoch) {
            remove(&path);
        }
    }
    for (name, path) in files(checkpoint, "generations") {
        if name.ends_with(".end") {
            remove(&path);
        }
    }
}

/// Ten values are copied, the end of the last epoch is lost, and ten more come before the restart.
async fn copied_over_a_crash(config: &[(&str, &str)], options: &[(&str, &str)]) -> Vec<i32> {
    let copy = |s: &Session, broker: &FakeBroker, checkpoint: &Path| {
        options
            .iter()
            .fold(copy(s, broker, checkpoint), |w, (k, v)| w.option(k, v))
    };
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    broker.create_topic("out", 1);
    let folder = tempfile::tempdir().expect("a folder");
    let checkpoint = folder.path().join("c");
    send(&broker, 0, 10).await;
    run(copy(&session(config), &broker, &checkpoint)).await;
    assert_eq!(written(&broker).await, (0..10).collect::<Vec<_>>());
    forget_the_last_epoch(&checkpoint);
    send(&broker, 10, 10).await;
    run(copy(&session(config), &broker, &checkpoint)).await;
    written(&broker).await
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_writes_a_replayed_epoch_once() {
    let values = copied_over_a_crash(&[EXACTLY_ONCE], &[]).await;
    assert_eq!(values, (0..20).collect::<Vec<_>>());
    // The sink option wins over the session.
    let values = copied_over_a_crash(
        &[("krishiv.stream.delivery", "at_least_once")],
        &[("Krishiv.Delivery", "exactly_once")],
    )
    .await;
    assert_eq!(values, (0..20).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn at_least_once_is_the_default_and_writes_a_replayed_epoch_again() {
    let values = copied_over_a_crash(&[], &[]).await;
    // How the first ten values fall into epochs is up to timing, so how many are replayed is too.
    let count = |n| values.iter().filter(|v| **v == n).count();
    assert!((0..10).all(|n| (1..=2).contains(&count(n))), "{values:?}");
    assert!((10..20).all(|n| count(n) == 1), "{values:?}");
    assert!((21..=30).contains(&values.len()), "{values:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kafka_sink_needs_a_checkpoint_location() {
    let broker = FakeBroker::start().await.expect("broker");
    let s = session(&[]);
    let e = read(&s, &broker, &[])
        .select_expr(["CAST(n AS STRING) AS value"])
        .expect("select")
        .write_stream()
        .format("kafka")
        .option("kafka.bootstrap.servers", &broker.bootstrap_servers())
        .option("topic", "out")
        .start()
        .await
        .expect_err("refused");
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1298");
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_is_refused_where_it_cannot_hold() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    broker.create_topic("out", 1);
    let folder = tempfile::tempdir().expect("a folder");
    let s = session(&[EXACTLY_ONCE]);
    let random = read(&s, &broker, &[])
        .select_expr(["CAST(rand() AS STRING) AS value"])
        .expect("select")
        .write_stream()
        .format("kafka")
        .option("kafka.bootstrap.servers", &broker.bootstrap_servers())
        .option("topic", "out")
        .option(
            "checkpointLocation",
            &folder.path().join("random").display().to_string(),
        );
    let continuous = copy(&s, &broker, &folder.path().join("continuous"))
        .trigger(Trigger::Continuous { interval_ms: 1_000 });
    let console = read(&s, &broker, &[]).write_stream().format("console");
    for (what, writer) in [
        ("rand()", random),
        ("a continuous trigger", continuous),
        ("a console sink", console),
    ] {
        let e = writer.start().await.expect_err(what);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_STREAM_DELIVERY_UNSUPPORTED",
            "{what}: {e}"
        );
        assert!(
            e.to_string().contains("`krishiv.stream.delivery` asks"),
            "{e}"
        );
    }
    let e = read(&session(&[]), &broker, &[])
        .write_stream()
        .format("console")
        .option("krishiv.delivery", "exactly_once")
        .start()
        .await
        .expect_err("the option asks");
    assert!(e.to_string().contains("`krishiv.delivery` asks"), "{e}");
    assert!(s.streams().active().is_empty());
}

/// A replayed epoch in another output mode would leave out groups the first attempt wrote, or add some.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "an aggregate needs the feature krishiv-session/streaming-state"]
async fn an_epoch_without_a_checkpoint_is_not_replayed_in_another_output_mode() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    broker.create_topic("out", 1);
    let folder = tempfile::tempdir().expect("a folder");
    let checkpoint = folder.path().join("c").display().to_string();
    let count = |s: &Session, mode: &str| {
        read(s, &broker, &[("maxOffsetsPerTrigger", "4")])
            .select_expr(["n % 2 AS k"])
            .expect("select")
            .group_by(["k"])
            .count()
            .select_expr(["CAST(count AS STRING) AS value"])
            .expect("select")
            .write_stream()
            .format("kafka")
            .output_mode(mode)
            .option("kafka.bootstrap.servers", &broker.bootstrap_servers())
            .option("topic", "out")
            .option("checkpointLocation", &checkpoint)
            .trigger(Trigger::AvailableNow)
    };
    send(&broker, 0, 10).await;
    run(count(&session(&[EXACTLY_ONCE]), "complete")).await;
    let before = written(&broker).await;
    assert!(before.ends_with(&[5, 5]), "{before:?}");
    forget_the_last_epoch(Path::new(&checkpoint));

    let s = session(&[EXACTLY_ONCE]);
    let query = count(&s, "update").start().await;
    let end = match query {
        Ok(query) => tokio::time::timeout(WAIT, query.await_termination())
            .await
            .expect("the query ends"),
        Err(e) => Err(e),
    };
    let e = end.expect_err("another output mode").to_string();
    assert!(e.contains("in another output mode"), "{e}");
    assert_eq!(written(&broker).await, before);

    run(count(&session(&[EXACTLY_ONCE]), "complete")).await;
    assert_eq!(written(&broker).await, before);
}
