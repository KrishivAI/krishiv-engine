// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the `binaryFile` format: what a decoder asks to read.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use bytes::Bytes;
use krishiv_common::config::Config;
use object_store::path::Path;
use object_store::{ObjectStoreExt, memory::InMemory};

use super::*;
use crate::format::Step;
use crate::request::{CmpOp, ColumnPath, PushdownExpr, ScalarValue};
use crate::{IoConfig, IoScheduler, StoreId};

async fn file(size: u64) -> FileRef {
    let store = Arc::new(InMemory::new());
    let path = Path::from("d/a.bin");
    store
        .put(
            &path,
            Bytes::from(vec![7u8; usize::try_from(size).unwrap_or_default()]).into(),
        )
        .await
        .unwrap();
    let meta = store.head(&path).await.unwrap();
    FileRef::from_meta(StoreId::new("mem"), &meta)
}

async fn open(
    size: u64,
    projection: &[&str],
    predicate: Option<PushdownExpr>,
    max_length: Option<&str>,
) -> Box<dyn Decoder> {
    open_with(
        size,
        data_schema(),
        projection,
        predicate,
        max_length.map(|v| ("spark.sql.sources.binaryFile.maxLength", v)),
    )
    .await
}

async fn open_with(
    size: u64,
    schema: SchemaRef,
    projection: &[&str],
    predicate: Option<PushdownExpr>,
    max_length: Option<(&str, &str)>,
) -> Box<dyn Decoder> {
    let f = BinaryFileFormat;
    let file = file(size).await;
    let io = IoScheduler::new(IoConfig::default()).context();
    let mut session = Config::new();
    if let Some((key, v)) = max_length {
        session.set(key, v).unwrap();
    }
    let (o, _) = OPTIONS.parse(&BTreeMap::new(), &session).unwrap();
    let mut req = ScanRequest::new(
        schema,
        projection.iter().map(|c| ColumnPath::new(*c)).collect(),
    );
    req.predicate = predicate;
    let m = f
        .read_metadata(&io, &file, MetadataNeeds::default(), &o)
        .await
        .unwrap();
    let units = f
        .plan_units(m.as_ref(), &ByteRange::whole(size), &req)
        .unwrap();
    f.open(&io, m, units, &req, &o).await.unwrap()
}

#[tokio::test]
async fn a_scan_without_content_asks_for_no_bytes() {
    for projection in [&["path", "length", "modificationTime"][..], &[]] {
        let mut d = open(5, projection, None, None).await;
        let Step::Batch(b) = d.step().unwrap() else {
            panic!("expected the row without a read")
        };
        assert_eq!(b.num_rows(), 1);
        assert!(matches!(d.step().unwrap(), Step::Done));
        assert_eq!(d.metrics().bytes_pushed, 0);
    }
}

#[tokio::test]
async fn content_is_one_read_of_the_whole_file_and_is_held_until_its_batch() {
    let mut d = open(5, &["content"], None, None).await;
    let Step::NeedData(ranges) = d.step().unwrap() else {
        panic!("expected a read")
    };
    assert_eq!(ranges, vec![0..5]);
    d.push(vec![(0..5, Bytes::from_static(b"hello"))]).unwrap();
    assert_eq!(d.buffered_bytes(), 5);
    let Step::Batch(b) = d.step().unwrap() else {
        panic!("expected the row")
    };
    assert_eq!(b.column(0).as_binary_view().value(0), b"hello");
    assert_eq!(b.column(0).len(), 1);
    assert_eq!(d.buffered_bytes(), 0);
    assert!(matches!(d.step().unwrap(), Step::Done));
}

#[tokio::test]
async fn a_file_over_max_length_fails_before_any_read() {
    let mut d = open(11, &["content"], None, Some("10")).await;
    let FormatError::Failed(e) = d.step().unwrap_err() else {
        panic!("expected a classified read failure")
    };
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_2076");
    let mut d = open(10, &["content"], None, Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::NeedData(_)));
    let mut d = open(11, &["length"], None, Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::Batch(_)));
}

#[tokio::test]
async fn the_krishiv_key_sets_max_length() {
    let mut d = open_with(
        11,
        data_schema(),
        &["content"],
        None,
        Some(("krishiv.io.binaryFile.maxLength", "10")),
    )
    .await;
    let FormatError::Failed(e) = d.step().unwrap_err() else {
        panic!("expected a classified read failure")
    };
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_2076");
}

#[tokio::test]
async fn a_column_the_decoder_does_not_know_is_a_classified_failure() {
    let mut fields = data_schema().fields().to_vec();
    fields.push(Arc::new(Field::new(
        "extra",
        DataType::Long.to_arrow(),
        true,
    )));
    let mut d = open_with(4, Arc::new(Schema::new(fields)), &["extra"], None, None).await;
    let FormatError::Failed(e) = d.step().unwrap_err() else {
        panic!("expected a classified failure")
    };
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_2077");
}

#[tokio::test]
async fn length_comparisons_drop_the_file_before_the_length_check() {
    let le = PushdownExpr::cmp(
        ColumnPath::new("length"),
        CmpOp::LtEq,
        ScalarValue::Int64(10),
    );
    let mut d = open(11, &["content"], Some(le), Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::Done));
}

#[test]
fn only_sparks_file_filters_drop_a_file() {
    let cmp = |c: &str, op, v| PushdownExpr::cmp(ColumnPath::new(c), op, v);
    let len = |op, v| cmp("length", op, ScalarValue::Int64(v));
    let path = cmp("path", CmpOp::Eq, ScalarValue::Utf8("x".to_owned()));
    let keeps = |p: PushdownExpr| filter::keeps(Some(&p), 20, Some(999));
    assert!(!keeps(len(CmpOp::Lt, 11)));
    assert!(!keeps(PushdownExpr::Not(Box::new(len(CmpOp::Gt, 10)))));
    assert!(!keeps(PushdownExpr::And(vec![
        len(CmpOp::Lt, 11),
        path.clone()
    ])));
    assert!(!keeps(PushdownExpr::Or(vec![
        len(CmpOp::Eq, 3),
        len(CmpOp::Eq, 10)
    ])));
    assert!(keeps(PushdownExpr::Or(vec![
        len(CmpOp::Eq, 3),
        path.clone()
    ])));
    assert!(keeps(path.clone()));
    assert!(keeps(PushdownExpr::Not(Box::new(PushdownExpr::And(vec![
        len(CmpOp::Gt, 3),
        path,
    ])))));
    assert!(keeps(PushdownExpr::In {
        column: ColumnPath::new("length"),
        values: vec![ScalarValue::Int64(3), ScalarValue::Int64(10)],
        collation: crate::request::Collation::Utf8Binary,
    }));
}

#[test]
fn a_timestamp_literal_is_compared_in_milliseconds() {
    let at = |op, micros| {
        let p = PushdownExpr::cmp(
            ColumnPath::new("modificationTime"),
            op,
            ScalarValue::TimestampMicros(micros),
        );
        filter::keeps(Some(&p), 1, Some(0))
    };
    // Spark drops this file although its time is before the literal.
    assert!(!at(CmpOp::Lt, 500));
    assert!(at(CmpOp::LtEq, 500));
    assert!(at(CmpOp::Eq, 500));
    assert!(at(CmpOp::Lt, 1000));
}

#[test]
fn writes_are_refused() {
    let (o, _) = OPTIONS.parse(&BTreeMap::new(), &Config::new()).unwrap();
    let e = BinaryFileFormat
        .check_write(&data_schema(), &o)
        .unwrap_err()
        .into_error("out");
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE"
    );
}

/// Whole-file reads and the query's memory limit: a file is reserved before it is fetched and
/// stays charged until its stream is asked for the next batch.
mod memory {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::RecordBatch;
    use bytes::Bytes;
    use krishiv_common::config::Config;
    use krishiv_common::error::ErrorClass;
    use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};

    use super::super::{BinaryFileFormat, OPTIONS, data_schema};
    use crate::request::{ColumnPath, ScanRequest};
    use crate::{
        ByteRange, FileRef, IoConfig, IoContext, IoScheduler, ScanGate, ScanOptions, ScanStream,
        StoreId,
    };

    const STORE: &str = "memory://binary";
    const FILE: usize = 64 << 10;

    async fn files(n: usize, size: usize) -> (IoContext, Vec<FileRef>) {
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let mut out = Vec::new();
        for i in 0..n {
            let path = Path::from(format!("d/{i}.bin"));
            store
                .put(&path, Bytes::from(vec![7u8; size]).into())
                .await
                .unwrap();
            let meta = store.head(&path).await.unwrap();
            out.push(FileRef::from_meta(StoreId::new(STORE), &meta));
        }
        (sched.context(), out)
    }

    fn query_pool(limit: usize) -> (Arc<TreePool>, Arc<dyn MemoryPool>) {
        let root = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let query = root.child("query", None);
        (root, query)
    }

    async fn stream(
        io: &IoContext,
        file: &FileRef,
        pool: &Arc<dyn MemoryPool>,
        gate: Option<&Arc<ScanGate>>,
    ) -> ScanStream {
        let (o, _) = OPTIONS
            .parse(&std::collections::BTreeMap::new(), &Config::new())
            .unwrap();
        let req = ScanRequest::new(data_schema(), vec![ColumnPath::new("content")]);
        let id = pool.register("FileScan", None);
        let s = ScanStream::open(
            io,
            &BinaryFileFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &req,
            &o,
            Reservation::new(Arc::clone(pool), id),
            ScanOptions {
                prefetch_bytes: 0,
                ..ScanOptions::default()
            },
        )
        .await
        .unwrap();
        match gate {
            Some(gate) => s.with_gate(Arc::clone(gate)),
            None => s,
        }
    }

    fn assert_refused(got: crate::error::Result<Option<RecordBatch>>) {
        let e = got.expect_err("a file that does not fit must not be read");
        assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    }

    #[tokio::test]
    async fn a_file_larger_than_the_limit_is_refused() {
        let (io, files) = files(1, FILE).await;
        let (_root, pool) = query_pool(FILE / 2);
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = stream(&io, &files[0], &pool, Some(&gate)).await;
        assert_refused(s.next_batch().await);
        assert_eq!(s.read_stats().reads, 0, "refused before the fetch");
        assert_eq!(gate.overcommitted(), 0);
    }

    #[tokio::test]
    async fn a_file_larger_than_the_limit_is_refused_without_a_gate() {
        let (io, files) = files(1, FILE).await;
        let (_root, pool) = query_pool(FILE / 2);
        let mut s = stream(&io, &files[0], &pool, None).await;
        assert_refused(s.next_batch().await);
        assert_eq!(s.read_stats().reads, 0, "refused before the fetch");
    }

    #[tokio::test]
    async fn content_is_charged_until_the_next_batch_is_asked_for() {
        let (io, files) = files(1, FILE).await;
        let (_root, pool) = query_pool(4 * FILE);
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = stream(&io, &files[0], &pool, Some(&gate)).await;
        let batch = s.next_batch().await.unwrap().unwrap();
        assert_eq!(gate.reserved(), FILE);
        assert_eq!(pool.reserved(), FILE);
        drop(batch);
        assert!(s.next_batch().await.unwrap().is_none());
        assert_eq!((gate.bytes(), pool.reserved()), (0, 0));
    }

    #[tokio::test]
    async fn content_is_charged_until_the_next_batch_without_a_gate() {
        let (io, files) = files(1, FILE).await;
        let (_root, pool) = query_pool(4 * FILE);
        let mut s = stream(&io, &files[0], &pool, None).await;
        s.next_batch().await.unwrap().unwrap();
        assert_eq!(pool.reserved(), FILE);
        assert!(s.next_batch().await.unwrap().is_none());
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn held_content_is_not_revoked() {
        let (io, files) = files(1, FILE).await;
        let (_root, pool) = query_pool(FILE + FILE / 2);
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = stream(&io, &files[0], &pool, Some(&gate)).await;
        s.next_batch().await.unwrap().unwrap();
        let id = pool.register("other", None);
        let mut other = Reservation::new(Arc::clone(&pool), id);
        assert!(other.grow_without_abort(FILE).await.is_err());
        assert_eq!((gate.reserved(), gate.revoked()), (FILE, 0));
    }

    #[tokio::test]
    async fn many_files_under_a_small_limit_are_read_within_it() {
        let (io, files) = files(16, FILE).await;
        let (_root, pool) = query_pool(3 * FILE);
        let gate = Arc::new(ScanGate::new(&pool, 2 * FILE));
        let held = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for file in files {
            let mut s = stream(&io, &file, &pool, Some(&gate)).await;
            let (held, peak) = (Arc::clone(&held), Arc::clone(&peak));
            tasks.push(tokio::spawn(async move {
                let batch = s.next_batch().await.unwrap().unwrap();
                let now = held.fetch_add(FILE, Ordering::SeqCst) + FILE;
                peak.fetch_max(now, Ordering::SeqCst);
                // The operators above use the batch for a while.
                for _ in 0..50 {
                    tokio::task::yield_now().await;
                }
                drop(batch);
                held.fetch_sub(FILE, Ordering::SeqCst);
                assert!(s.next_batch().await.unwrap().is_none());
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= 3 * FILE, "{peak:?}");
        assert_eq!(gate.overcommitted(), 0);
        assert_eq!(pool.reserved(), 0);
    }

    /// Twelve scans whose consumers keep the first batch until every scan has asked for its
    /// first (a result channel releasing partitions in order): returns each scan's outcome.
    async fn all_hold_their_first_batch(limit: usize, budget: usize) -> Vec<bool> {
        let (io, files) = files(12, FILE).await;
        let (_root, pool) = query_pool(limit);
        let gate = Arc::new(ScanGate::new(&pool, budget));
        let barrier = Arc::new(tokio::sync::Barrier::new(files.len()));
        let mut tasks = Vec::new();
        for file in files {
            let mut s = stream(&io, &file, &pool, Some(&gate)).await;
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let got = s.next_batch().await;
                let ok = got.is_ok();
                if let Err(e) = &got {
                    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
                }
                // The consumer is blocked on the others, holding its batch.
                barrier.wait().await;
                drop(got);
                ok
            }));
        }
        let mut out = Vec::new();
        for t in tasks {
            out.push(t.await.unwrap());
        }
        out
    }

    #[tokio::test(start_paused = true)]
    async fn scans_whose_consumers_wait_on_each_other_finish_when_the_pool_has_room() {
        let ok = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            all_hold_their_first_batch(12 * FILE, 2 * FILE),
        )
        .await
        .expect("the scans must not hang");
        assert!(ok.iter().all(|ok| *ok), "{ok:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn scans_whose_consumers_wait_on_each_other_fail_instead_of_hanging() {
        let ok = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            all_hold_their_first_batch(3 * FILE, FILE),
        )
        .await
        .expect("the scans must not hang");
        assert_eq!(ok.iter().filter(|ok| **ok).count(), 3, "{ok:?}");
    }
}
