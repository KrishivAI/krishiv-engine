// SPDX-License-Identifier: Apache-2.0
//! `readStream.format("kafka")` through a session, against krafka's in-process `FakeBroker`.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on a broker error or a query that does not get on"
)]

use std::sync::Arc;
use std::time::Duration;

use krafka::testing::FakeBroker;
use krafka::{Kafka, Record};
use krishiv_common::error::KrishivError;
use krishiv_connectors_kafka::KafkaSourceFactory;
use krishiv_session::{DataFrame, EngineRuntime, Session, Trigger};

const WAIT: Duration = Duration::from_secs(60);

fn session(config: &[(&str, &str)]) -> Session {
    let runtime = config
        .iter()
        .fold(EngineRuntime::builder(), |b, (k, v)| b.config(*k, *v))
        .stream_source(Arc::new(KafkaSourceFactory))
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
async fn an_enforced_egress_policy_refuses_a_private_broker() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    let s = session(&[("krishiv.io.egress.privateAddresses", "deny")]);
    let retries = [("fetchOffset.numRetries", "1")];
    let writer = read(&s, &broker, &retries).write_stream().format("memory");
    let failed: Result<(), KrishivError> = match writer.query_name("none").start().await {
        Ok(query) => tokio::time::timeout(WAIT, query.await_termination())
            .await
            .expect("the query ends")
            .map(drop),
        Err(e) => Err(e),
    };
    let e = failed.expect_err("refused").to_string();
    assert!(e.contains("refused by the egress policy"), "{e}");
    assert!(!e.contains(&broker.bootstrap_servers()), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_allowed_private_broker_is_read_through_the_policy() {
    let broker = FakeBroker::start().await.expect("broker");
    broker.create_topic("t", 2);
    send(&broker, 0, 10).await;
    let s = session(&[
        ("krishiv.io.egress.privateAddresses", "deny"),
        ("krishiv.io.egress.allowedCidrs", "127.0.0.0/8,::1/128"),
    ]);
    let query = read(&s, &broker, &[])
        .write_stream()
        .format("memory")
        .query_name("allowed")
        .trigger(Trigger::AvailableNow)
        .start()
        .await
        .expect("start");
    tokio::time::timeout(WAIT, query.await_termination())
        .await
        .expect("the query ends")
        .expect("without an error");
    holds_each_once(&s, "allowed", 10).await;
}
