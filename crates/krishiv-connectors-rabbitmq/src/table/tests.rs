// SPDX-License-Identifier: Apache-2.0
//! The batch read against the in-memory broker of `crate::fake`, run by the executor.

use arrow_array::cast::AsArray;
use futures::StreamExt;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::fake::{Fake, record, scope};
use krishiv_common::error::ErrorClass;

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

fn add(fake: &Fake, stream: &str, time: i64, bodies: &[&str]) {
    let records: Vec<_> = bodies.iter().map(|body| record(body)).collect();
    fake.append(stream, time, &records);
}

async fn open(fake: &Fake, options: &[(&str, &str)]) -> Result<RabbitmqTable> {
    let mut all = fake.stream_options(options);
    if !all.contains_key("superStream") {
        all.insert("stream".to_owned(), "orders".to_owned());
    }
    RabbitmqTable::open(&all, scope()).await
}

/// The values of all rows, sorted: there is no order between streams.
async fn rows(table: &RabbitmqTable) -> Result<Vec<String>> {
    let source = table.scan()?.build(ScanPushdowns::default())?;
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    );
    let mut stream = runner
        .execute(Arc::new(Leaf(source)), Arc::clone(&query))
        .await?;
    let mut found = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?.into_parts().0;
        let values = batch["value"].as_binary_view().iter();
        found.extend(values.map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap()));
    }
    query.finished().await;
    found.sort();
    Ok(found)
}

async fn read(fake: &Fake, options: &[(&str, &str)]) -> Vec<String> {
    rows(&open(fake, options).await.unwrap()).await.unwrap()
}

#[tokio::test]
async fn a_table_has_the_messages_as_they_were_when_it_was_opened() {
    let fake = Fake::start().await;
    fake.stream("orders");
    add(&fake, "orders", 1, &["a", "b"]);
    fake.track("orders", 2);
    add(&fake, "orders", 3, &["c"]);
    fake.track("orders", 4);
    let table = open(&fake, &[]).await.unwrap();
    add(&fake, "orders", 5, &["later"]);
    assert_eq!(rows(&table).await.unwrap(), ["a", "b", "c"]);
    assert_eq!(rows(&table).await.unwrap(), ["a", "b", "c"]);
    assert!(!table.data_lost());
}

#[tokio::test]
async fn a_super_stream_is_read_whole() {
    let fake = Fake::start().await;
    fake.super_stream("orders", &["orders-0", "orders-1", "orders-2"]);
    add(&fake, "orders-0", 1, &["a", "b"]);
    add(&fake, "orders-2", 1, &["c"]);
    assert_eq!(
        read(&fake, &[("superStream", "orders")]).await,
        ["a", "b", "c"]
    );
}

#[tokio::test]
async fn an_empty_stream_has_no_rows() {
    let fake = Fake::start().await;
    fake.stream("orders");
    assert!(read(&fake, &[]).await.is_empty());
}

#[tokio::test]
async fn a_read_can_have_a_start_and_an_end() {
    let fake = Fake::start().await;
    fake.stream("orders");
    add(&fake, "orders", 1_000, &["a", "b"]);
    add(&fake, "orders", 2_000, &["c", "d"]);
    let offsets = [
        ("startingOffsets", r#"{"orders": 1}"#),
        ("endingOffsets", r#"{"orders": 3}"#),
    ];
    assert_eq!(read(&fake, &offsets).await, ["b", "c"]);
    assert_eq!(
        read(&fake, &[("startingTimestamp", "1500")]).await,
        ["c", "d"]
    );
    assert_eq!(
        read(&fake, &[("endingTimestamp", "1500")]).await,
        ["a", "b"]
    );
    let backwards = [offsets[1], ("startingOffsets", r#"{"orders": 4}"#)];
    assert!(read(&fake, &backwards).await.is_empty());
    // The broker's clock may be ahead of this machine's: its times are not compared with the clock here.
    add(&fake, "orders", i64::MAX - 1, &["e"]);
    let ahead = (i64::MAX - 1).to_string();
    assert_eq!(
        read(&fake, &[("startingTimestamp", ahead.as_str())]).await,
        ["e"]
    );
}

#[tokio::test]
async fn messages_removed_after_the_table_was_opened_are_lost_data() {
    let fake = Fake::start().await;
    fake.stream("orders");
    add(&fake, "orders", 1, &["a"]);
    add(&fake, "orders", 2, &["b"]);
    let strict = open(&fake, &[]).await.unwrap();
    let tolerant = open(&fake, &[("failOnDataLoss", "false")]).await.unwrap();
    fake.trim("orders", 1);
    let error = rows(&strict).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    assert_eq!(rows(&tolerant).await.unwrap(), ["b"]);
    assert!(tolerant.data_lost());
}
