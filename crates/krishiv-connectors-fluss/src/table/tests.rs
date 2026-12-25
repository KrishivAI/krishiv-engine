// SPDX-License-Identifier: Apache-2.0
//! The batch read against the in-memory server of `crate::fake`, run by the executor.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::StreamExt;
use krishiv_common::error::ErrorClass;
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::fake::{Fake, scope};

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

async fn open(fake: &Fake, options: &[(&str, &str)]) -> Result<FlussTable> {
    FlussTable::open(&fake.options(options), scope()).await
}

/// The ids of the table's rows, sorted.
async fn ids(table: &FlussTable) -> Result<Vec<i64>> {
    let source = table.scan()?.build(ScanPushdowns::default())?;
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
    let config = ExecConfig::default();
    let query = QueryContext::new(QueryId(1), WorkloadClass::Interactive, config, pool);
    let mut stream = runner
        .execute(Arc::new(Leaf(source)), Arc::clone(&query))
        .await?;
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?.into_parts().0;
        ids.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
    }
    query.finished().await;
    ids.sort_unstable();
    Ok(ids)
}

/// Two buckets with two batches of one row each, at the times 10 and 20.
async fn four() -> Fake {
    let fake = Fake::with_table(2).await;
    for (time, id) in [(10, 0), (20, 1)] {
        fake.append("db.t", None, 0, time, &[(id, Some("a"))]);
        fake.append("db.t", None, 1, time, &[(id + 10, None)]);
    }
    fake
}

#[tokio::test]
async fn the_contents_are_fixed_when_the_table_is_opened() {
    let fake = four().await;
    let table = open(&fake, &[]).await.unwrap();
    fake.append("db.t", None, 0, 30, &[(99, None)]);
    assert_eq!(ids(&table).await.unwrap(), [0, 1, 10, 11]);
    assert_eq!(ids(&table).await.unwrap(), [0, 1, 10, 11]);
    assert!(!table.data_lost());
}

#[tokio::test]
async fn bounds_choose_the_rows() {
    let fake = four().await;
    for (options, expected) in [
        (vec![("startingTimestamp", "15")], vec![1, 11]),
        (vec![("endingTimestamp", "15")], vec![0, 10]),
        (
            vec![("startingOffsets", r#"{"0":"1","1":"earliest"}"#)],
            vec![1, 10, 11],
        ),
        (vec![("endingOffsets", r#"{"0":"1","1":"0"}"#)], vec![0]),
        (vec![("startingOffsets", r#"{"0":"2","1":"2"}"#)], vec![]),
    ] {
        let table = open(&fake, &options).await.unwrap();
        assert_eq!(ids(&table).await.unwrap(), expected, "{options:?}");
    }
    // A batch read that starts at the end would never have a row.
    assert!(open(&fake, &[("startingOffsets", "latest")]).await.is_err());
}

#[tokio::test]
async fn an_empty_table_has_no_rows() {
    let fake = Fake::with_table(3).await;
    let table = open(&fake, &[]).await.unwrap();
    assert!(ids(&table).await.unwrap().is_empty());
}

#[tokio::test]
async fn rows_deleted_before_the_scan_are_data_loss() {
    let fake = four().await;
    let strict = open(&fake, &[]).await.unwrap();
    let lenient = open(&fake, &[("failOnDataLoss", "false")]).await.unwrap();
    fake.state().log("db.t", None, 0).delete_before(1);
    let error = ids(&strict).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivStreamSourceDataLoss,
        "{error}"
    );
    assert_eq!(ids(&lenient).await.unwrap(), [1, 10, 11]);
    assert!(lenient.data_lost());
}
