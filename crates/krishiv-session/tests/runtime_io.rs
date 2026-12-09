// SPDX-License-Identifier: Apache-2.0
//! I/O under one engine runtime (design P2-E1, unit R3): one scheduler for
//! every session, and a query's `system.queries.bytes_read` counts its own
//! reads, never another session's running at the same time.
#![cfg(test)]

use crate::literal_path;
use literal_path::sql_path;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use futures::StreamExt;
use futures::executor::block_on;
use krishiv_session::{EngineRuntime, Session};

fn run(s: &Session, sql: &str) -> Vec<RecordBatch> {
    block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap()
}

/// The `bytes_read` of the row whose text is `text`.
fn bytes_read(s: &Session, text: &str) -> i64 {
    let got = run(
        s,
        &format!(
            "SELECT bytes_read FROM system.queries WHERE query_text = '{}'",
            text.replace('\'', "''")
        ),
    );
    let c = got[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(c.len(), 1);
    c.value(0)
}

#[test]
fn the_bytes_of_a_query_are_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let big = dir.path().join("big");
    let small = dir.path().join("small");
    let rt = EngineRuntime::builder().build().unwrap();
    let a = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let b = a.new_session();
    let write = |rows: u64, path: &std::path::Path| {
        let df = block_on(a.sql(&format!("SELECT id, id * 7 AS v FROM range(0, {rows})"))).unwrap();
        block_on(df.write().format("parquet").save(path.to_str().unwrap())).unwrap();
    };
    write(1_000_000, &big);
    write(1_000, &small);
    let size = |p: &std::path::Path| -> u64 {
        std::fs::read_dir(p)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.metadata().unwrap().len())
            .sum()
    };
    let (big_bytes, small_bytes) = (size(&big), size(&small));
    assert!(big_bytes > 20 * small_bytes);
    // Session B scans the big files while session A reads the small ones.
    let big_sql = format!("SELECT * FROM parquet.`{}`", sql_path(&big));
    let mut scan = block_on(block_on(b.sql(&big_sql)).unwrap().execute_stream()).unwrap();
    assert!(block_on(scan.next()).unwrap().is_ok());
    let small_sql = format!("SELECT * FROM parquet.`{}`", sql_path(&small));
    assert_eq!(
        run(&a, &small_sql)
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        1_000
    );
    while let Some(batch) = block_on(scan.next()) {
        batch.unwrap();
    }
    let own = u64::try_from(bytes_read(&a, &small_sql)).unwrap();
    assert!(own > 0, "the read was counted");
    assert!(
        own <= 2 * small_bytes,
        "{own} bytes counted for a {small_bytes}-byte read while another session read {big_bytes}"
    );
    let theirs = u64::try_from(bytes_read(&b, &big_sql)).unwrap();
    assert!(theirs >= big_bytes / 2, "{theirs} of {big_bytes}");
}

/// A write query counts the bytes it wrote (its own I/O context).
#[test]
fn a_write_counts_its_bytes_written() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT id FROM range(0, 100000)")).unwrap();
    block_on(df.write().format("parquet").save(out.to_str().unwrap())).unwrap();
    let written: u64 = std::fs::read_dir(&out)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.metadata().unwrap().len())
        .sum();
    let got = run(
        &s,
        "SELECT bytes_written FROM system.queries WHERE query_text = 'SELECT id FROM range(0, 100000)'",
    );
    let c = got[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let counted = u64::try_from(c.value(0)).unwrap();
    assert!(
        counted > 0 && counted <= written + 4096,
        "{counted} of {written}"
    );
}

/// With `krishiv.io.localReadBufferPoolBytes` set, a Parquet scan takes the buffers of its
/// range reads from the query's pool and reuses them; the answer is the one without the
/// pool, and every buffer has ended (back in its pool, or dropped after it) once the query is
/// over.
#[test]
fn a_scan_reuses_its_read_buffers_when_the_pool_is_on() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t");
    let off = EngineRuntime::builder().build().unwrap();
    let on = EngineRuntime::builder()
        .config("krishiv.io.localReadBufferPoolBytes", "64m")
        .config("krishiv.io.localReadBufferPoolFloorBytes", "1k")
        .build()
        .unwrap();
    let plain = Session::builder()
        .runtime(Arc::clone(&off))
        .build()
        .unwrap();
    let pooled = Session::builder().runtime(Arc::clone(&on)).build().unwrap();
    let df = block_on(
        plain.sql("SELECT id, id * 7 AS v, CAST(id AS STRING) AS s FROM range(0, 2000000, 1, 1)"),
    )
    .unwrap();
    // One file of many small row groups: a driver reads them one after another, so a later
    // read finds the buffer of an earlier one.
    block_on(
        df.write()
            .format("parquet")
            .option("parquet.block.size", "262144")
            .save(path.to_str().unwrap()),
    )
    .unwrap();
    let sql = format!(
        "SELECT count(*), sum(v), max(s), min(id) FROM parquet.`{}`",
        sql_path(&path)
    );
    let want = run(&plain, &sql);
    let pool = |rt: &EngineRuntime| {
        let c = &rt.io_totals().read_pool;
        [
            &c.reads,
            &c.reused,
            &c.reused_bytes,
            &c.returned,
            &c.failed,
            &c.outlived,
        ]
        .map(|n| n.load(Ordering::Relaxed))
    };
    assert_eq!(pool(&off)[0], 0);
    // Twice: the second query starts with an empty pool of its own.
    for _ in 0..2 {
        assert_eq!(run(&pooled, &sql), want);
    }
    // A scan task may still be dropping its reader when the result is complete, so the last
    // buffers end a moment after the query: wait for them, then every read has ended. One
    // dropped after its query's pool is `outlived`, not `returned`; either order is right.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while on.io_totals().read_pool.in_use() > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let [reads, reused, reused_bytes, returned, failed, outlived] = pool(&on);
    assert!(reads > 0, "the scan's reads went through the pool");
    assert!(reused > 0, "{reused} of {reads} reads reused a buffer");
    assert_eq!(
        returned + outlived,
        reads,
        "every buffer ended: {returned} returned, {outlived} outlived their pool"
    );
    assert_eq!(failed, 0, "no read failed");
    assert!(returned >= reused, "a reused buffer had come back first");
    assert!(reused_bytes >= reused);
}
