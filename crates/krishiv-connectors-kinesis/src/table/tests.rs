// SPDX-License-Identifier: Apache-2.0
//! The batch read against the in-memory Kinesis of `crate::fake`, run by the executor.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use bytes::Bytes;
use futures::StreamExt;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::aggregation::tests::aggregate_of;
use crate::fake::{Fake, FakeShard, client_with, keys};

const HOUR: i64 = 3_600_000;

/// Records with their number, age in milliseconds and data.
fn shard(id: &'static str, records: &[(u64, i64, &'static str)]) -> FakeShard {
    let records = records
        .iter()
        .map(|(n, age, data)| (*n, now_ms() - age, Bytes::from_static(data.as_bytes())));
    FakeShard {
        id,
        records: records.collect(),
        ..FakeShard::default()
    }
}

async fn open(fake: &Fake, options: &[(&str, &str)]) -> Result<KinesisTable> {
    let options = [("streamName", "orders"), ("region", "eu-west-1")]
        .iter()
        .chain(options)
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let (options, ending) = KinesisOptions::parse_batch(&options)?;
    let client = client_with(fake.endpoint.clone(), Arc::new(keys("AKID")), |_| ());
    KinesisTable::with_client(client, options, &ending, Duration::ZERO).await
}

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

async fn scan(table: &KinesisTable, pushdowns: ScanPushdowns) -> Result<Vec<RecordBatch>> {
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

/// The data of all rows, sorted: there is no order between shards.
async fn rows(table: &KinesisTable) -> Vec<String> {
    let batches = scan(table, ScanPushdowns::default()).await.unwrap();
    let mut data: Vec<String> = batches
        .iter()
        .flat_map(|b| b.column(0).as_binary_view().iter())
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect();
    data.sort();
    data
}

async fn read(fake: &Fake, options: &[(&str, &str)]) -> Vec<String> {
    rows(&open(fake, options).await.unwrap()).await
}

#[tokio::test]
async fn by_default_everything_up_to_now_is_read_and_each_scan_reads_the_same() {
    let fake = Fake::start(vec![
        shard("s0", &[(1, HOUR, "a"), (2, 5_000, "b"), (3, 4_000, "c")]),
        FakeShard {
            closed: true,
            ..shard("s1", &[(4, HOUR, "d")])
        },
        shard("s2", &[]),
    ])
    .await;
    fake.stream().page = 2;
    let table = open(&fake, &[]).await.unwrap();
    assert_eq!(rows(&table).await, ["a", "b", "c", "d"]);
    fake.put(0, 5, "late");
    fake.put(2, 6, "late");
    assert_eq!(rows(&table).await, ["a", "b", "c", "d"]);
    assert!(!table.data_lost());
}

#[tokio::test]
async fn times_bound_the_read_with_the_end_excluded() {
    let fake = Fake::start(vec![shard(
        "s0",
        &[
            (1, 4 * HOUR, "a"),
            (2, 3 * HOUR, "b"),
            (3, 2 * HOUR, "c"),
            (4, HOUR, "d"),
        ],
    )])
    .await;
    let ago = |hours: i64| (now_ms() - hours * HOUR - HOUR / 2).to_string();
    let (from, to, future) = (ago(3), ago(1), (now_ms() + HOUR).to_string());
    let (start, end) = ("startingTimestamp", "endingTimestamp");
    assert_eq!(read(&fake, &[(start, &from), (end, &to)]).await, ["b", "c"]);
    assert_eq!(read(&fake, &[(end, &from)]).await, ["a"]);
    assert_eq!(read(&fake, &[(start, &to), (end, &future)]).await, ["d"]);
    assert!(read(&fake, &[(start, &to), (end, &from)]).await.is_empty());
    assert!(read(&fake, &[(start, &future)]).await.is_empty());
}

#[tokio::test]
async fn positions_bound_the_read_inside_an_aggregate_too() {
    let fake = Fake::start(vec![shard("s0", &[(1, 5_000, "a")])]).await;
    fake.put(0, 2, aggregate_of(&["b", "c", "d"]));
    fake.put(0, 3, "e");
    for (from, to, expected) in [
        ("1", "3", vec!["a", "b", "c", "d"]),
        ("2:1", "2:2", vec!["c"]),
        ("2:1", "3", vec!["c", "d"]),
        ("1", "2", vec!["a"]),
        ("2:2", "2:2", vec![]),
        ("3", "2:1", vec![]),
        // The stream has no record there yet.
        ("2:2", "9", vec!["d", "e"]),
    ] {
        let start = format!(r#"{{"s0": "{from}"}}"#);
        let end = format!(r#"{{"s0": "{to}"}}"#);
        let options = [("startingOffsets", &*start), ("endingOffsets", &*end)];
        assert_eq!(read(&fake, &options).await, expected, "{from} to {to}");
    }
}

#[tokio::test]
async fn a_start_the_stream_no_longer_has_is_data_loss() {
    let fake = Fake::start(vec![shard("s0", &[(5, 5_000, "a"), (6, 4_000, "b")])]).await;
    let start = ("startingOffsets", r#"{"s0": "2"}"#);
    let table = open(&fake, &[start]).await;
    let error = match table {
        Ok(table) => scan(&table, ScanPushdowns::default()).await.unwrap_err(),
        Err(e) => e,
    };
    assert!(
        error
            .to_string()
            .contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"),
        "{error}"
    );
    let table = open(&fake, &[start, ("failOnDataLoss", "false")])
        .await
        .unwrap();
    assert_eq!(rows(&table).await, ["a", "b"]);
    assert!(table.data_lost());
}

#[tokio::test]
async fn only_the_projected_columns_are_returned() {
    let fake = Fake::start(vec![shard("s0", &[(1, 5_000, "a")])]).await;
    let table = open(&fake, &[]).await.unwrap();
    let pushdowns = ScanPushdowns {
        projection: Some(vec![ColumnPath::new("shardId")]),
        ..ScanPushdowns::default()
    };
    let batches = scan(&table, pushdowns).await.unwrap();
    let schema = batches[0].schema();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "shardId");
    assert_eq!(batches[0].num_rows(), 1);
    let ids = batches[0].column(0);
    let ids = arrow_array::cast::AsArray::as_string_view(ids);
    assert_eq!(ids.value(0), "s0");
}

#[tokio::test]
async fn wrong_options_are_refused_by_name() {
    let fake = Fake::start(vec![shard("s0", &[]), shard("s1", &[])]).await;
    for (name, value) in [
        ("startingOffsets", "latest"),
        ("endingOffsets", "earliest"),
        ("startingOffsets", r#"{"s0": "latest", "s1": "1"}"#),
        ("endingOffsets", r#"{"s0": "earliest", "s1": "1"}"#),
        ("endingOffsets", r#"{"s0": "latest"}"#),
        ("endingOffsets", r#"{"s0": "1", "s1": "1", "s2": "1"}"#),
        ("endingTimestamp", "tomorrow"),
        ("maxOffsetsPerTrigger", "5"),
        ("consumerMode", "efo"),
        ("consumerName", "me"),
        ("endingOffset", "latest"),
    ] {
        let error = open(&fake, &[(name, value)]).await.unwrap_err().to_string();
        assert!(error.contains(name), "{name}={value}: {error}");
    }
    let both = [("endingOffsets", "latest"), ("endingTimestamp", "5")];
    assert!(open(&fake, &both).await.is_err());
}

#[tokio::test]
async fn the_tip_is_found_however_many_pages_the_shard_has() {
    let records: Vec<_> = (1..=8).map(|n| (n, 5_000, "r")).collect();
    let fake = Fake::start(vec![shard("s0", &records)]).await;
    fake.stream().page = 1;
    assert_eq!(read(&fake, &[]).await, ["r"; 8]);
}
