// SPDX-License-Identifier: Apache-2.0
//! The batch read against the fake server, run by the executor.
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use futures::StreamExt;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::fake::{FakeRedis, open_scope};

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

async fn filled(n: u64) -> FakeRedis {
    let fake = FakeRedis::start().await;
    add(&fake, 1..=n);
    fake
}

fn add(fake: &FakeRedis, numbers: std::ops::RangeInclusive<u64>) {
    for n in numbers {
        fake.add("s", n, &[("value", &format!("v{n}"))]);
    }
}

async fn open(fake: &FakeRedis, more: &[(&str, &str)]) -> Result<RedisTable> {
    RedisTable::open(&fake.options("s", more), open_scope()).await
}

async fn scan(table: &RedisTable, pushdowns: ScanPushdowns) -> Result<Vec<RecordBatch>> {
    let source = table.scan()?.build(pushdowns)?;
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
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        out.push(batch?.into_parts().0);
    }
    query.finished().await;
    Ok(out)
}

async fn rows(table: &RedisTable) -> Vec<String> {
    let batches = scan(table, ScanPushdowns::default()).await.unwrap();
    let values = batches
        .iter()
        .flat_map(|b| b.column(0).as_binary_view().iter());
    values
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect()
}

fn numbered(numbers: std::ops::RangeInclusive<u64>) -> Vec<String> {
    numbers.map(|n| format!("v{n}")).collect()
}

#[tokio::test]
async fn a_table_is_the_stream_as_it_was_when_opened() {
    let fake = filled(5).await;
    let table = open(&fake, &[("maxRecordsPerFetch", "2")]).await.unwrap();
    add(&fake, 6..=8);
    assert_eq!(rows(&table).await, numbered(1..=5));
    assert_eq!(rows(&table).await, numbered(1..=5));
    assert!(!table.data_lost());
}

#[tokio::test]
async fn a_table_can_be_between_two_positions() {
    let fake = filled(9).await;
    let by_id = [
        ("startingOffsets", r#"{"s":"3-0"}"#),
        ("endingOffsets", r#"{"s":"5-0"}"#),
    ];
    let ids = rows(&open(&fake, &by_id).await.unwrap()).await;
    let by_time = [("startingTimestamp", "3"), ("endingTimestamp", "5")];
    let times = rows(&open(&fake, &by_time).await.unwrap()).await;
    // Both ends are exclusive, as in Spark's Kafka source.
    assert_eq!((ids, times), (numbered(3..=4), numbered(3..=4)));
}

#[tokio::test]
async fn an_empty_range_and_a_missing_key_have_no_rows() {
    let fake = filled(3).await;
    let backwards = [("startingTimestamp", "3"), ("endingTimestamp", "1")];
    assert!(
        rows(&open(&fake, &backwards).await.unwrap())
            .await
            .is_empty()
    );
    let empty = FakeRedis::start().await;
    assert!(rows(&open(&empty, &[]).await.unwrap()).await.is_empty());
}

#[tokio::test]
async fn a_projection_reads_only_its_columns() {
    let fake = filled(2).await;
    let table = open(&fake, &[]).await.unwrap();
    let pushdowns = ScanPushdowns {
        projection: Some(vec![krishiv_io::ColumnPath::new("id")]),
        ..ScanPushdowns::default()
    };
    let batches = scan(&table, pushdowns).await.unwrap();
    let ids = batches
        .iter()
        .flat_map(|b| b.column(0).as_string_view().iter().flatten());
    assert_eq!(ids.collect::<Vec<_>>(), ["1-0", "2-0"]);
    assert!(batches.iter().all(|b| b.num_columns() == 1));
}

#[tokio::test]
async fn entries_trimmed_since_the_table_was_opened_are_an_error() {
    let fake = filled(4).await;
    let strict = open(&fake, &[]).await.unwrap();
    let lax = open(&fake, &[("failOnDataLoss", "false")]).await.unwrap();
    fake.trim("s", 1);
    let error = scan(&strict, ScanPushdowns::default()).await.unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_SOURCE_DATA_LOSS"
    );
    assert_eq!(rows(&lax).await, numbered(4..=4));
    assert!(lax.data_lost());
}
