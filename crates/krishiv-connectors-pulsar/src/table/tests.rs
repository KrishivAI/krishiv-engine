// SPDX-License-Identifier: Apache-2.0
//! The batch read against the in-memory broker of `crate::fake`, run by the executor.

use arrow_array::cast::AsArray;
use futures::StreamExt;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::fake::{Fake, full, scope, single};

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

async fn open(fake: &Fake, options: &[(&str, &str)]) -> Result<PulsarTable> {
    let mut all = fake.options(options);
    all.insert("topic".to_owned(), "orders".to_owned());
    PulsarTable::open(&all, scope()).await
}

/// The values of all rows, sorted: there is no order between partitions.
async fn rows(table: &PulsarTable) -> Result<Vec<String>> {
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
        let values = batch.column(1).as_binary_view().iter();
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
async fn a_table_has_all_partitions_as_they_were_when_it_was_opened() {
    let fake = Fake::start().await;
    fake.broker().partitioned("orders", 3);
    fake.add("orders-partition-0", &["a", "b"]);
    fake.add("orders-partition-2", &["c"]);
    let table = open(&fake, &[]).await.unwrap();
    fake.add("orders-partition-0", &["later"]);
    assert_eq!(rows(&table).await.unwrap(), ["a", "b", "c"]);
    assert_eq!(rows(&table).await.unwrap(), ["a", "b", "c"]);
    let holds = fake
        .broker()
        .topics
        .values()
        .map(|t| t.holds.len())
        .sum::<usize>();
    assert_eq!(holds, 0);
}

#[tokio::test]
async fn a_table_can_have_bounds() {
    let fake = Fake::start().await;
    for (value, ms) in [("a", 1_000), ("b", 2_000), ("c", 3_000)] {
        fake.broker().topic("orders").push(single(value, ms));
    }
    let times = [("startingTimestamp", "2000"), ("endingTimestamp", "3000")];
    assert_eq!(read(&fake, &times).await, ["b"]);
    let end = format!(r#"{{"{}":"5:1"}}"#, full("orders"));
    assert_eq!(read(&fake, &[("endingOffsets", &end)]).await, ["a"]);
    let nothing = [("startingTimestamp", "3000"), ("endingTimestamp", "2000")];
    assert!(read(&fake, &nothing).await.is_empty());
}

#[tokio::test]
async fn messages_deleted_before_the_scan_are_lost_data() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b"]);
    let start = format!(r#"{{"{}":"5:1"}}"#, full("orders"));
    for (fail, lost) in [("true", false), ("false", true)] {
        fake.broker().topics.clear();
        fake.add("orders", &["a", "b"]);
        let options = [
            ("startingOffsets", start.as_str()),
            ("failOnDataLoss", fail),
        ];
        let table = open(&fake, &options).await.unwrap();
        fake.broker().topic("orders").entries.clear();
        match rows(&table).await {
            Ok(rows) => assert!(lost && rows.is_empty() && table.data_lost()),
            Err(e) => {
                let error = e.to_string();
                assert!(!lost, "{error}");
                assert!(error.contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"), "{error}");
            }
        }
    }
}

#[tokio::test]
async fn an_empty_topic_has_no_rows() {
    let fake = Fake::start().await;
    fake.broker().topic("orders");
    assert!(read(&fake, &[]).await.is_empty());
}
