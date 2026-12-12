// SPDX-License-Identifier: Apache-2.0
//! The ranges a distinct-value sample fetched while planning go to the
//! table's scan (`FileScan::offer_held`): its first run reads them from
//! memory, a later run fetches them again.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_exec::planner::{FileTable, SampleOptions, TableProvider};
use krishiv_exec::{
    ExecConfig, ExecNode, ExecutorConfig, PipelineBuilder, QueryContext, QueryId, QueryRunner,
    ScanPushdowns, Source, TokioExecutor, WorkloadClass,
};
use krishiv_io::io::{FaultStore, GetRecord};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::{GetRange, ObjectStore};

use super::partial_aggregate::write;

const ROWS: usize = 8_000;

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

fn data_reads(log: &[GetRecord]) -> Vec<Range<u64>> {
    log.iter()
        .filter(|r| !r.head)
        .filter_map(|r| match &r.range {
            Some(GetRange::Bounded(b)) => Some(b.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn the_first_scan_takes_what_the_sample_read() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let k = (0..ROWS).map(|i| Some(format!("k{}", i % 5)));
    // Bodies that do not compress, so the file is larger than the footer's tail read.
    let b = (0..ROWS).map(|i| {
        let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        Some(format!(
            "{h:x}{:x}{:x}",
            h.rotate_left(17),
            h.rotate_left(41)
        ))
    });
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(k)) as ArrayRef,
            Arc::new(StringArray::from_iter(b)),
        ],
    )
    .unwrap();
    write(dir.path(), "t.parquet", &batch);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let local =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let fault = FaultStore::new(Arc::clone(&local) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("file://");
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let meta = rt
        .block_on(object_store::ObjectStoreExt::head(
            local.as_ref(),
            &object_store::path::Path::from("t.parquet"),
        ))
        .unwrap();
    let file = FileRef::from_meta(id, &meta);
    assert!(
        file.size > 64 << 10,
        "the column chunks are outside the footer's tail read"
    );
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let options = FormatOptions::defaults(format.options());
    let io = sched.context();
    let table = Arc::new(
        rt.block_on(async {
            let config = krishiv_common::config::Config::new();
            FileTable::open(format, io, schema, vec![file], options, &config, 2).await
        })
        .unwrap(),
    );

    fault.take_get_log();
    let t = Arc::clone(&table);
    rt.block_on(async move {
        t.sample_distinct(
            &["k".to_owned()],
            SampleOptions {
                rows: 1_000,
                timeout: Duration::from_secs(60),
            },
        )
        .await
    })
    .unwrap();
    let sampled = data_reads(&fault.take_get_log());
    assert!(!sampled.is_empty(), "the sample read k's chunk");

    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let scan = |table: &FileTable| {
        let source = table
            .scan()
            .unwrap()
            .build(ScanPushdowns::default())
            .unwrap();
        let pool = Arc::clone(&pool);
        rt.block_on(async move {
            let runner = QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default()).unwrap());
            let query = QueryContext::new(
                QueryId(1),
                WorkloadClass::Batch,
                ExecConfig::default(),
                pool,
            );
            let mut stream = runner
                .execute(Arc::new(Leaf(source)), Arc::clone(&query))
                .await
                .unwrap();
            let mut rows = 0;
            while let Some(b) = futures::StreamExt::next(&mut stream).await {
                rows += b.unwrap().into_parts().0.num_rows();
            }
            query.finished().await;
            rows
        })
    };
    assert_eq!(scan(&table), ROWS);
    let first = data_reads(&fault.take_get_log());
    assert!(!first.is_empty(), "b's chunk is fetched");
    for a in &first {
        for s in &sampled {
            assert!(
                a.end <= s.start || s.end <= a.start,
                "{a:?} read again: {s:?}"
            );
        }
    }
    // The held bytes went with the first run: a second fetches k again.
    assert_eq!(scan(&table), ROWS);
    let second = data_reads(&fault.take_get_log());
    assert!(
        sampled
            .iter()
            .all(|s| second.iter().any(|a| a.start <= s.start && s.end <= a.end)),
        "{sampled:?} not read by the second run: {second:?}"
    );
    assert_eq!(pool.reserved(), 0);
}
