// SPDX-License-Identifier: Apache-2.0
//! The batch read against the fake server, run by the executor.
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::StreamExt;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::fake::{DAY, FakeNats, STREAM, Step, open_scope};

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

async fn filled(n: u64) -> FakeNats {
    let fake = FakeNats::start().await;
    add(&fake, 1..=n);
    fake
}

fn add(fake: &FakeNats, numbers: std::ops::RangeInclusive<u64>) {
    for n in numbers {
        fake.add("orders.new", &format!("v{n}"), &[]);
    }
}

async fn open(fake: &FakeNats, more: &[(&str, &str)]) -> Result<NatsTable> {
    NatsTable::open(&fake.options(more), open_scope()).await
}

async fn scan(table: &NatsTable, pushdowns: ScanPushdowns) -> Result<Vec<RecordBatch>> {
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

async fn rows(table: &NatsTable) -> Vec<String> {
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
    fake.script("next", [Step::Normal, Step::Close]);
    assert_eq!(rows(&table).await, numbered(1..=5));
    assert!(!table.data_lost());
}

#[tokio::test]
async fn a_table_can_be_between_two_positions() {
    let fake = filled(9).await;
    let (from, to) = (
        format!(r#"{{"{STREAM}":3}}"#),
        format!(r#"{{"{STREAM}":5}}"#),
    );
    let by_sequence = [("startingOffsets", from.as_str()), ("endingOffsets", &to)];
    let sequences = rows(&open(&fake, &by_sequence).await.unwrap()).await;
    let (from, to) = ((DAY + 3) * 1000, (DAY + 5) * 1000);
    let (from, to) = (from.to_string(), to.to_string());
    let by_time = [
        ("startingTimestamp", from.as_str()),
        ("endingTimestamp", &to),
    ];
    let times = rows(&open(&fake, &by_time).await.unwrap()).await;
    // Both ends are exclusive, as in Spark's Kafka source.
    assert_eq!((sequences, times), (numbered(3..=4), numbered(3..=4)));
}

#[tokio::test]
async fn an_empty_range_and_an_empty_stream_have_no_rows() {
    let fake = filled(3).await;
    let (from, to) = ((DAY + 3) * 1000, (DAY + 1) * 1000);
    let (from, to) = (from.to_string(), to.to_string());
    let backwards = [
        ("startingTimestamp", from.as_str()),
        ("endingTimestamp", &to),
    ];
    let table = open(&fake, &backwards).await.unwrap();
    assert!(rows(&table).await.is_empty());
    let empty = FakeNats::start().await;
    assert!(rows(&open(&empty, &[]).await.unwrap()).await.is_empty());
}

#[tokio::test]
async fn a_projection_reads_only_its_columns() {
    let fake = filled(2).await;
    let table = open(&fake, &[]).await.unwrap();
    let pushdowns = ScanPushdowns {
        projection: Some(vec![krishiv_io::ColumnPath::new("sequence")]),
        ..ScanPushdowns::default()
    };
    let batches = scan(&table, pushdowns).await.unwrap();
    let sequences = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().iter().flatten());
    assert_eq!(sequences.collect::<Vec<_>>(), [1, 2]);
    assert!(batches.iter().all(|b| b.num_columns() == 1));
}

#[tokio::test]
async fn messages_deleted_since_the_table_was_opened_are_an_error() {
    let fake = filled(4).await;
    let strict = open(&fake, &[]).await.unwrap();
    let lax = open(&fake, &[("failOnDataLoss", "false")]).await.unwrap();
    fake.trim(4);
    let error = scan(&strict, ScanPushdowns::default()).await.unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_SOURCE_DATA_LOSS"
    );
    assert_eq!(rows(&lax).await, numbered(4..=4));
    assert!(lax.data_lost());
}
