// SPDX-License-Identifier: Apache-2.0
//! The ranges a distinct-value sample fetched while planning go to the
//! table's scan (`FileScan::offer_held`): its first run reads them from
//! memory, a later run fetches them again.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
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

/// The ranges of the GETs in `log`; one without a bounded range fails the test, so no read is missed.
fn data_reads(log: &[GetRecord]) -> Vec<Range<u64>> {
    log.iter()
        .filter(|r| !r.head)
        .map(|r| match &r.range {
            Some(GetRange::Bounded(b)) => b.clone(),
            other => panic!("a GET without a bounded range: {other:?}: {log:?}"),
        })
        .collect()
}

/// Row `i`'s `k`.
fn key(i: usize) -> String {
    format!("k{}", i % 5)
}

/// Row `i`'s `b`: it does not compress, so the file is larger than the footer's tail read.
fn body(i: usize) -> String {
    let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    format!("{h:x}{:x}{:x}", h.rotate_left(17), h.rotate_left(41))
}

/// The values of string column `name`.
fn strings(batch: &RecordBatch, name: &str) -> Vec<String> {
    let column = batch.column_by_name(name).unwrap();
    let values: Vec<Option<&str>> = match column.as_string_view_opt() {
        Some(views) => views.iter().collect(),
        None => column.as_string::<i32>().iter().collect(),
    };
    values.into_iter().map(|v| v.unwrap().to_owned()).collect()
}

/// A table over one Parquet file whose `k` chunk a sample has read (with `hold`, kept for
/// the scan), and what the sample fetched.
struct Sampled {
    _dir: tempfile::TempDir,
    rt: tokio::runtime::Runtime,
    fault: Arc<FaultStore>,
    io: krishiv_io::IoContext,
    table: Arc<FileTable>,
    pool: Arc<dyn MemoryPool>,
    sampled: Vec<Range<u64>>,
}

fn sampled(hold: bool) -> Sampled {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let k = (0..ROWS).map(|i| Some(key(i)));
    let b = (0..ROWS).map(|i| Some(body(i)));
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
    // The sample's held bytes are charged to the context's pool; without one none are kept.
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let io = sched.context().with_memory(Arc::clone(&pool));
    let opened = io.clone();
    let table = Arc::new(
        rt.block_on(async {
            let config = krishiv_common::config::Config::new();
            FileTable::open(format, opened, schema, vec![file], options, &config, 2).await
        })
        .unwrap(),
    );

    fault.take_get_log();
    let t = Arc::clone(&table);
    let held = rt
        .block_on(async move {
            t.sample_distinct(
                &["k".to_owned()],
                SampleOptions {
                    rows: 1_000,
                    timeout: Duration::from_secs(60),
                    hold,
                },
            )
            .await
        })
        .unwrap();
    assert_eq!(held.is_some(), hold);
    if let Some(held) = held {
        table.hold_for_scan(held);
    }
    let sampled = data_reads(&fault.take_get_log());
    assert!(!sampled.is_empty(), "the sample read k's chunk");
    Sampled {
        _dir: dir,
        rt,
        fault,
        io,
        table,
        pool,
        sampled,
    }
}

impl Sampled {
    /// A source of the table's scan, as a plan builds one.
    fn source(&self) -> Arc<dyn Source> {
        self.table
            .scan()
            .unwrap()
            .build(ScanPushdowns::default())
            .unwrap()
    }

    /// Runs `source` to its end and checks that it returned exactly the file's rows.
    fn run(&self, source: Arc<dyn Source>) {
        let pool = Arc::clone(&self.pool);
        let mut rows = self.rt.block_on(async move {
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
            let mut rows = Vec::new();
            while let Some(b) = futures::StreamExt::next(&mut stream).await {
                let batch = b.unwrap().into_parts().0;
                let k = strings(&batch, "k");
                rows.extend(k.into_iter().zip(strings(&batch, "b")));
            }
            query.finished().await;
            rows
        });
        rows.sort_unstable();
        let mut expected: Vec<_> = (0..ROWS).map(|i| (key(i), body(i))).collect();
        expected.sort_unstable();
        assert!(
            rows == expected,
            "{} rows, not the file's {ROWS}",
            rows.len()
        );
    }

    /// The data reads since the last call.
    fn reads(&self) -> Vec<Range<u64>> {
        data_reads(&self.fault.take_get_log())
    }

    /// Whether `reads` fetched every range the sample read.
    fn fetched_all(&self, reads: &[Range<u64>]) -> bool {
        self.sampled
            .iter()
            .all(|s| reads.iter().any(|a| a.start <= s.start && s.end <= a.end))
    }

    /// Whether `reads` fetched none of the sample's bytes.
    fn fetched_none(&self, reads: &[Range<u64>]) -> bool {
        reads.iter().all(|a| {
            self.sampled
                .iter()
                .all(|s| a.end <= s.start || s.end <= a.start)
        })
    }
}

#[test]
fn the_first_scan_takes_what_the_sample_read() {
    let t = sampled(true);
    assert!(t.pool.reserved() > 0, "the sample's ranges are held");
    t.run(t.source());
    let first = t.reads();
    assert!(!first.is_empty(), "b's chunk is fetched");
    assert!(
        t.fetched_none(&first),
        "{first:?} read again: {:?}",
        t.sampled
    );
    // The held bytes went with the first run: a second fetches k again.
    t.run(t.source());
    let second = t.reads();
    assert!(
        t.fetched_all(&second),
        "{:?} not read by the second run: {second:?}",
        t.sampled
    );
    assert_eq!(t.pool.reserved(), 0);
}

/// A sample for a plan that is only inspected keeps nothing.
#[test]
fn a_sample_not_held_keeps_nothing() {
    let t = sampled(false);
    assert_eq!(t.pool.reserved(), 0);
    t.run(t.source());
    let first = t.reads();
    assert!(t.fetched_all(&first), "{:?} not read: {first:?}", t.sampled);
}

/// Two sources of one table in one plan (a self-join): the first built is served, the
/// other fetches everything from the store.
#[test]
fn only_the_first_source_built_is_served() {
    let t = sampled(true);
    let first = t.source();
    let second = t.source();
    t.run(second);
    let reads = t.reads();
    assert!(t.fetched_all(&reads), "{:?} not read: {reads:?}", t.sampled);
    t.run(first);
    let reads = t.reads();
    assert!(
        t.fetched_none(&reads),
        "{reads:?} read again: {:?}",
        t.sampled
    );
    assert_eq!(t.pool.reserved(), 0);
}

/// The query a plan runs as clears the held ranges when it ends, even when no source took
/// them (its scan was optimized away); a later source fetches them.
#[test]
fn the_query_end_clears_what_no_source_took() {
    let t = sampled(true);
    let query: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let bound = t.io.bind_query_memory(query);
    assert!(t.pool.reserved() > 0);
    drop(bound);
    assert_eq!(
        t.pool.reserved(),
        0,
        "the query's end returned the held bytes"
    );
    t.run(t.source());
    let reads = t.reads();
    assert!(t.fetched_all(&reads), "{:?} not read: {reads:?}", t.sampled);
}
