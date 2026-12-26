// SPDX-License-Identifier: Apache-2.0
//! `PartitionedScan`: partitions read a batch at a time, in parallel, without holding the source in memory.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::stream::BoxStream;
use krishiv_common::error::InternalError;
use krishiv_exec::{PartitionedRead, PartitionedScan, ScanPushdown, Source};

use super::*;

type OpenFn = dyn Fn(usize) -> Result<BoxStream<'static, Result<Batch>>> + Send + Sync;

/// A source of `partitions` partitions whose streams come from a closure.
struct Reads {
    partitions: usize,
    opened: AtomicUsize,
    open: Box<OpenFn>,
}

impl PartitionedRead for Reads {
    fn partitions(&self) -> usize {
        self.partitions
    }

    fn open(&self, partition: usize) -> Result<BoxStream<'static, Result<Batch>>> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        (self.open)(partition)
    }
}

fn reads(
    partitions: usize,
    open: impl Fn(usize) -> Result<BoxStream<'static, Result<Batch>>> + Send + Sync + 'static,
) -> Arc<Reads> {
    Arc::new(Reads {
        partitions,
        opened: AtomicUsize::new(0),
        open: Box::new(open),
    })
}

/// Partition `p` holds batch `p` of [`table`].
fn table_reads(partitions: usize, rows: usize) -> Arc<Reads> {
    reads(partitions, move |p| {
        let batch = table(partitions, rows).swap_remove(p);
        Ok(futures::stream::iter([Ok(batch)]).boxed())
    })
}

fn scan(read: &Arc<Reads>) -> PartitionedScan {
    PartitionedScan::new(
        schema(),
        Arc::clone(read) as Arc<dyn PartitionedRead>,
        "TestScan",
    )
}

fn node(source: Arc<dyn Source>) -> Arc<dyn ExecNode> {
    Arc::new(Scan(source))
}

fn small_root(limit: usize) -> Arc<TreePool> {
    TreePool::with_clock(
        &MemoryConfig {
            limit: Some(limit),
            quantum: 4 << 10,
            spill_wait_timeout: Duration::from_millis(50),
            abort_release_timeout: Duration::from_secs(1),
            spill_scratch_reserve: 0,
            resident_guard: false,
        },
        Arc::new(TokioClock),
    )
}

fn threads(n: usize) -> QueryRunner {
    QueryRunner::new(
        TokioExecutor::new(&krishiv_exec::ExecutorConfig {
            compute_threads: n,
            io_threads: 1,
            blocking_threads: 2,
            io_blocking_threads: 2,
            release_when_idle: true,
        })
        .unwrap(),
    )
}

#[tokio::test(start_paused = true)]
async fn partitions_come_in_order_in_pieces_tagged_with_their_index() {
    let read = table_reads(3, 100);
    let root = root();
    let config = ExecConfig {
        batch_size: 40,
        ..ExecConfig::default()
    };
    let out = run(
        &deterministic(),
        node(Arc::new(scan(&read))),
        &query(&root, config),
    )
    .await
    .unwrap();
    assert_eq!(a_values(&out), (0..300).collect::<Vec<_>>());
    let pieces: Vec<_> = out.iter().map(|b| (b.split(), b.num_rows())).collect();
    let expected: Vec<_> = (0..3)
        .flat_map(|p| [40, 40, 20].map(|n| (Some(p), n)))
        .collect();
    assert_eq!(pieces, expected);
    assert_eq!(root.reserved(), 0);
}

#[tokio::test(start_paused = true)]
async fn pushed_filters_run_before_the_projection() {
    let read = table_reads(4, 50);
    let pushed = ScanPushdowns {
        projection: Some(vec![ColumnPath::new("s")]),
        filters: vec![
            PushedFilter::opaque(mod_pred(2, 0)),
            PushedFilter::opaque(mod_pred(3, 0)),
        ],
        // Counts rows after the filters, so the scan cannot stop on it.
        limit: Some(1),
        ..ScanPushdowns::default()
    };
    let base = scan(&read);
    assert_eq!(base.output_schema(&pushed).unwrap().fields().len(), 1);
    let source = base.build(pushed).unwrap();
    let root = root();
    let out = run(
        &deterministic(),
        node(source),
        &query(&root, ExecConfig::default()),
    )
    .await
    .unwrap();
    let got: Vec<String> = out
        .iter()
        .flat_map(|b| {
            let s = b.data().column(0).as_string::<i32>();
            s.iter().flatten().map(str::to_owned).collect::<Vec<_>>()
        })
        .collect();
    let expected: Vec<String> = (0..200)
        .filter(|v| v % 6 == 0)
        .map(|v| format!("r{v}"))
        .collect();
    assert_eq!(got, expected);
}

/// The source is 16 times the memory the query may use.
#[tokio::test]
async fn a_source_larger_than_memory_streams() {
    let limit = 1 << 20;
    let read = reads(4, |_| {
        Ok(futures::stream::iter((0..64).map(|_| {
            let a = Int64Array::from_iter_values(0..4_096);
            let s = StringArray::from_iter_values((0..4_096).map(|_| "12345678"));
            Ok(Batch::new(
                RecordBatch::try_new(schema(), vec![Arc::new(a), Arc::new(s)]).unwrap(),
            ))
        }))
        .boxed())
    });
    let root = small_root(limit);
    let q = query(&root, ExecConfig::default());
    let mut stream = threads(2)
        .execute(node(Arc::new(scan(&read))), Arc::clone(&q))
        .await
        .unwrap();
    let (mut rows, mut bytes) = (0, 0);
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        rows += batch.num_rows();
        bytes += batch.data().get_array_memory_size();
    }
    drop(stream);
    q.finished().await;
    assert_eq!(rows, 4 * 64 * 4_096);
    assert!(bytes > 16 * limit, "{bytes}");
    assert_eq!(root.reserved(), 0);
}

#[tokio::test]
async fn a_batch_larger_than_memory_fails_with_the_memory_error() {
    let read = table_reads(1, 100_000);
    let root = small_root(64 << 10);
    let error = run(
        &deterministic(),
        node(Arc::new(scan(&read))),
        &query(&root, ExecConfig::default()),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::UnableToAcquireMemory,
        "{error}"
    );
    assert_eq!(root.reserved(), 0);
}

/// Each partition waits for the others, so the read only ends when all are open at once.
#[tokio::test]
async fn partitions_are_read_at_the_same_time() {
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let read = reads(4, move |p| {
        let barrier = Arc::clone(&barrier);
        Ok(futures::stream::once(async move {
            barrier.wait().await;
            Ok(table(4, 10).swap_remove(p))
        })
        .boxed())
    });
    let root = root();
    let q = query(&root, ExecConfig::default());
    let runner = threads(4);
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        run(&runner, node(Arc::new(scan(&read))), &q),
    )
    .await
    .expect("the partitions were read one after the other")
    .unwrap();
    let mut got = a_values(&out);
    got.sort_unstable();
    assert_eq!(got, (0..40).collect::<Vec<_>>());
}

/// Spark reads partition 0 first and stops an endless reader once it has the rows.
#[tokio::test]
async fn a_limit_ends_an_endless_partition_and_opens_no_other() {
    let read = reads(8, |p| {
        Ok(futures::stream::repeat_with(move || Ok(table(8, 10).swap_remove(p))).boxed())
    });
    let source = scan(&read)
        .build(ScanPushdowns {
            limit: Some(25),
            ..ScanPushdowns::default()
        })
        .unwrap();
    let root = root();
    let q = query(&root, ExecConfig::default());
    let out = run(&threads(4), node(source), &q).await.unwrap();
    assert_eq!(rows(&out), 30, "whole batches; the limit above cuts them");
    assert!(out.iter().all(|b| b.split() == Some(0)));
    assert_eq!(read.opened.load(Ordering::SeqCst), 1);
    assert_eq!(root.reserved(), 0);
}

#[tokio::test(start_paused = true)]
async fn read_errors_and_wrong_columns_fail_the_query() {
    let failing = reads(1, |_| {
        Ok(futures::stream::iter([
            Ok(table(1, 5).remove(0)),
            Err(InternalError {
                message: "reader broke".to_owned(),
            }
            .into()),
        ])
        .boxed())
    });
    let wrong = reads(1, |_| {
        let batch = table(1, 5).remove(0).data().project(&[0]).unwrap();
        Ok(futures::stream::iter([Ok(Batch::new(batch))]).boxed())
    });
    for (read, message) in [(failing, "reader broke"), (wrong, "scan batch has fields")] {
        let root = root();
        let q = query(&root, ExecConfig::default());
        let error = run(&deterministic(), node(Arc::new(scan(&read))), &q)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        assert_eq!(root.reserved(), 0);
    }
}

/// A row selection that keeps every row: a scan without files refuses even that.
#[derive(Debug)]
struct EveryRow;

impl krishiv_exec::FileSelections for EveryRow {
    fn selection(&self, _file: &krishiv_io::FileRef) -> Option<krishiv_io::RowSelection> {
        None
    }
}

#[test]
fn a_scan_refuses_what_it_cannot_honour() {
    let read = table_reads(1, 1);
    let base = scan(&read);
    let metadata = ScanPushdowns {
        metadata: krishiv_io::MetadataCols {
            file_name: true,
            ..Default::default()
        },
        ..ScanPushdowns::default()
    };
    assert!(base.build(metadata).is_err());
    let selection = ScanPushdowns {
        selection: Some(Arc::new(EveryRow)),
        ..ScanPushdowns::default()
    };
    let error = base.output_schema(&selection).unwrap_err();
    assert!(error.to_string().contains("row selection"), "{error}");
    assert!(base.build(selection).is_err());
    let unknown = ScanPushdowns {
        projection: Some(vec![ColumnPath::new("nope")]),
        ..ScanPushdowns::default()
    };
    assert!(base.build(unknown).is_err());
    assert!(format!("{base:?}").contains("TestScan"));
}

#[test]
fn every_filter_is_taken_whole() {
    let base = scan(&table_reads(1, 1));
    assert_eq!(base.table_schema(), schema());
    assert_eq!(
        base.filter_pushdown(&PushedFilter::opaque(mod_pred(2, 0))),
        krishiv_exec::FilterPushdown::Exact
    );
}

/// The second filter is not asked about a piece the first one emptied.
#[tokio::test(start_paused = true)]
async fn a_piece_without_rows_ends_its_filters() {
    let read = table_reads(2, 10);
    let pushed = ScanPushdowns {
        filters: vec![
            PushedFilter::opaque(mod_pred(1000, 15)),
            PushedFilter::opaque(Arc::new(FnPredicate(|b: &RecordBatch| {
                assert!(b.num_rows() > 0, "a filter ran over no rows");
                Ok(BooleanArray::from(vec![true; b.num_rows()]))
            }))),
        ],
        ..ScanPushdowns::default()
    };
    let root = root();
    let out = run(
        &deterministic(),
        node(scan(&read).build(pushed).unwrap()),
        &query(&root, ExecConfig::default()),
    )
    .await
    .unwrap();
    assert_eq!(a_values(&out), [15]);
}

#[tokio::test(start_paused = true)]
async fn no_partitions_is_no_rows() {
    let read = table_reads(0, 0);
    let root = root();
    let q = query(&root, ExecConfig::default());
    let out = run(&deterministic(), node(Arc::new(scan(&read))), &q)
        .await
        .unwrap();
    assert_eq!(rows(&out), 0);
}
