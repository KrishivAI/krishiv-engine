// SPDX-License-Identifier: Apache-2.0
//! Tests of the runs held back on disk, with the executor and spill files.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, Int32Array};
use krishiv_exec::{
    ExecConfig, Executor, ExecutorConfig, QueryContext, QueryId, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, TreePool};

use super::*;

struct Env {
    runs: SpillRuns,
    pool: Arc<dyn MemoryPool>,
    dir: tempfile::TempDir,
    _manager: SpillManager,
}

fn env() -> Env {
    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.path().to_path_buf(),
        ..SpillConfig::default()
    })
    .unwrap();
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        Arc::clone(&pool),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let runs = SpillRuns::new(
        Blocking::new(query, executor),
        manager.scope().unwrap(),
        ConsumerHandle::register(Arc::clone(&pool), "iceberg-dynamic", None),
    );
    Env {
        runs,
        pool,
        dir,
        _manager: manager,
    }
}

fn batch(values: &[i32]) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    RecordBatch::try_from_iter([("v", column)]).unwrap()
}

fn values(rows: &RecordBatch) -> Vec<i32> {
    rows.column(0).as_primitive::<Int32Type>().values().to_vec()
}

/// Files with content below `dir` (the manager's own lock and marker files are there from the
/// start, so tests compare two counts).
fn files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|p| if p.is_dir() { files(&p) } else { 1 })
        .sum()
}

#[tokio::test]
async fn a_run_reads_back_in_order_and_batch_by_batch() {
    let e = env();
    let mut w = e.runs.create(batch(&[]).schema()).await.unwrap();
    e.runs.put(&mut w, &batch(&[3, 1])).await.unwrap();
    e.runs.put(&mut w, &batch(&[2])).await.unwrap();
    let run = e.runs.close(w).await.unwrap();
    let mut r = e.runs.read(run).await.unwrap();
    let mut got = Vec::new();
    while let Some(rows) = e.runs.next(&mut r).await.unwrap() {
        got.push(values(&rows));
    }
    assert_eq!(got, [vec![3, 1], vec![2]]);
    // The end is stable.
    assert!(e.runs.next(&mut r).await.unwrap().is_none());
}

#[tokio::test]
async fn a_released_batch_is_not_charged_and_reading_goes_on() {
    let e = env();
    // 4 MB, far more than the pool's rounding.
    let rows = batch(&vec![7; 1 << 20]);
    let mut w = e.runs.create(rows.schema()).await.unwrap();
    for _ in 0..2 {
        e.runs.put(&mut w, &rows).await.unwrap();
    }
    let run = e.runs.close(w).await.unwrap();
    let mut r = e.runs.read(run).await.unwrap();
    for _ in 0..2 {
        assert_eq!(e.runs.next(&mut r).await.unwrap().unwrap(), rows);
        assert!(e.pool.reserved() >= 4 << 20);
        e.runs.release(&mut r);
        e.runs.release(&mut r);
        assert!(e.pool.reserved() < 1 << 20, "{}", e.pool.reserved());
    }
    assert!(e.runs.next(&mut r).await.unwrap().is_none());
}

#[tokio::test]
async fn a_run_is_deleted_with_its_reader() {
    let e = env();
    let before = files(e.dir.path());
    let mut w = e.runs.create(batch(&[]).schema()).await.unwrap();
    e.runs.put(&mut w, &batch(&[1])).await.unwrap();
    let run = e.runs.close(w).await.unwrap();
    assert_eq!(files(e.dir.path()), before + 1);
    let mut r = e.runs.read(run).await.unwrap();
    assert!(e.runs.next(&mut r).await.unwrap().is_some());
    drop(r);
    assert_eq!(files(e.dir.path()), before);
}

#[tokio::test]
async fn a_run_that_is_not_read_is_deleted_too() {
    let e = env();
    let before = files(e.dir.path());
    let mut w = e.runs.create(batch(&[]).schema()).await.unwrap();
    e.runs.put(&mut w, &batch(&[1])).await.unwrap();
    drop(e.runs.close(w).await.unwrap());
    assert_eq!(files(e.dir.path()), before);
}

#[tokio::test]
async fn a_writer_is_not_used_after_a_failed_write() {
    let e = env();
    let mut w = e.runs.create(batch(&[]).schema()).await.unwrap();
    let column: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1]));
    let other = RecordBatch::try_from_iter([("w", column)]).unwrap();
    assert!(e.runs.put(&mut w, &other).await.is_err());
    // A batch of the right schema is refused as well: the file's content is unknown.
    let again = e.runs.put(&mut w, &batch(&[1])).await.unwrap_err();
    assert!(
        again.to_string().contains("after a call on it failed"),
        "{again}"
    );
    assert!(e.runs.close(w).await.is_err());
}
