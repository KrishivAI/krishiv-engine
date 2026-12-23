// SPDX-License-Identifier: Apache-2.0
//! Memory and spill under one engine runtime (design P2-E1, unit R2): each
//! session's queries share a pool of its own under the process root
//! (`krishiv.session.memoryLimit`), and every session spills into one
//! directory under one `krishiv.spill.maxBytes`.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::StreamExt;
use futures::executor::block_on;
use krishiv_session::{EngineRuntime, Session};

const FACT_ROWS: i64 = 300_000;
const KEYS: i64 = 60_000;
const MIB: usize = 1 << 20;

/// A sort of 300,000 joined rows that spills under a few MiB and streams its
/// result from its spill files.
const SORTED: &str = "SELECT f.k, f.v, d.k AS dk FROM f JOIN d ON f.k = d.k ORDER BY f.v, f.k";

/// A join, an aggregate and a sort that spill under a few MiB.
const QUERY: &str = "SELECT f.k, sum(f.v) AS s, count(*) AS n \
                     FROM f JOIN d ON f.k = d.k \
                     GROUP BY f.k ORDER BY s DESC, f.k";

fn runtime(spill: &std::path::Path, root: &str, spill_cap: Option<&str>) -> Arc<EngineRuntime> {
    let mut b = EngineRuntime::builder()
        .config("krishiv.spill.dir", spill.to_str().unwrap())
        .config("krishiv.memory.limit", root);
    if let Some(cap) = spill_cap {
        b = b.config("krishiv.spill.maxBytes", cap);
    }
    b.build().unwrap()
}

fn session(rt: &Arc<EngineRuntime>, limit: Option<&str>) -> Session {
    let mut b = Session::builder().runtime(Arc::clone(rt));
    if let Some(limit) = limit {
        b = b.config("krishiv.session.memoryLimit", limit);
    }
    let s = b.build().unwrap();
    let fact = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let rows: Vec<i64> = (0..FACT_ROWS).collect();
    let batches: Vec<RecordBatch> = rows
        .chunks(8192)
        .map(|c| {
            RecordBatch::try_new(
                Arc::clone(&fact),
                vec![
                    Arc::new(Int64Array::from_iter_values(c.iter().map(|i| i % KEYS))),
                    Arc::new(Int64Array::from_iter_values(c.iter().map(|i| i % 1000))),
                ],
            )
            .unwrap()
        })
        .collect();
    s.register_batches("f", fact, batches).unwrap();
    let dim = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys = RecordBatch::try_new(
        Arc::clone(&dim),
        vec![Arc::new(Int64Array::from_iter_values(0..KEYS))],
    )
    .unwrap();
    s.register_batches("d", dim, vec![keys]).unwrap();
    s
}

fn row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// Spill bytes on disk now (the runtime's gauge).
fn spill_used(rt: &EngineRuntime) -> f64 {
    rt.metrics()
        .gauges
        .iter()
        .find(|g| g.name == "krishiv.spill.disk.used")
        .map_or(0.0, |g| g.value)
}

#[test]
fn a_session_pool_is_a_child_of_the_runtime_root() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(&dir.path().join("spill"), "100m", None);
    let limited = session(&rt, Some("48m"));
    let unlimited = session(&rt, None);
    // A pool of its own, bounded by its limit and the root.
    let rows = |s: &Session| {
        let df = block_on(s.sql(
            "SELECT path, parent, limit_bytes FROM system.memory \
             WHERE kind = 'pool' AND (parent IS NULL OR parent = 'process') ORDER BY path",
        ))
        .unwrap();
        block_on(df.collect()).unwrap()
    };
    let got = rows(&limited);
    assert_eq!(
        row_count(&got),
        1,
        "the session pool, the only child of the root it sees"
    );
    let paths = got[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert!(
        paths.value(0).starts_with("process/session:"),
        "{}",
        paths.value(0)
    );
    let limits = got[0]
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(limits.value(0), 48 << 20);
    // Without a limit the session level is skipped: queries hang off the
    // root, as in a session built alone.
    let got = rows(&unlimited);
    let paths = got[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(paths.value(0), "process");
    // The limit is fixed when the session is built.
    let e = limited
        .conf()
        .set("krishiv.session.memoryLimit", "1g")
        .unwrap_err();
    assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
}

/// Two sessions with 6 MiB each under a 13 MiB root run spilling queries at
/// once: neither session ever holds more than its limit, the root never
/// more than its own, and both queries finish with the full result.
/// The limits are enforced by the pool tree (unit tests in `krishiv-memory`);
/// the peaks here are sampled, as evidence that the session level is wired.
#[test]
fn two_limited_sessions_spill_side_by_side_within_their_limits() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(&dir.path().join("spill"), "13m", None);
    let a = session(&rt, Some("6m"));
    let b = session(&rt, Some("6m"));
    let done = Arc::new(AtomicBool::new(false));
    let peaks: Vec<Arc<AtomicUsize>> = (0..3).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let sampler = {
        let (a, b, rt) = (a.clone(), b.clone(), Arc::clone(&rt));
        let (done, peaks) = (Arc::clone(&done), peaks.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Acquire) {
                peaks[0].fetch_max(a.memory_reserved(), Ordering::Relaxed);
                peaks[1].fetch_max(b.memory_reserved(), Ordering::Relaxed);
                peaks[2].fetch_max(rt.memory().reserved(), Ordering::Relaxed);
                std::thread::yield_now();
            }
        })
    };
    let run = |s: Session| {
        std::thread::spawn(move || {
            let df = block_on(s.sql(QUERY)).unwrap();
            let (got, profile) = block_on(df.collect_with_profile()).unwrap();
            let spilled: u64 = profile
                .metrics
                .operators
                .values()
                .map(|e| e.metrics.spill_files)
                .sum();
            (row_count(&got), spilled)
        })
    };
    let (ta, tb) = (run(a), run(b));
    let (ra, rb) = (ta.join().unwrap(), tb.join().unwrap());
    done.store(true, Ordering::Release);
    sampler.join().unwrap();
    let keys = usize::try_from(KEYS).unwrap();
    assert_eq!(ra.0, keys);
    assert_eq!(rb.0, keys);
    assert!(ra.1 > 0 && rb.1 > 0, "both queries spilled: {ra:?} {rb:?}");
    assert!(peaks[0].load(Ordering::Relaxed) <= 6 * MIB);
    assert!(peaks[1].load(Ordering::Relaxed) <= 6 * MIB);
    assert!(peaks[2].load(Ordering::Relaxed) <= 13 * MIB);
}

/// One spill directory and one byte cap for the whole runtime: with one
/// session's spill files on disk (its sort is mid-stream), a cap sized for
/// a bit more than one session's spill fails the other session's query,
/// which alone fits under it.
#[test]
fn every_session_spills_under_one_cap() {
    // How much one query keeps on disk while its result streams.
    let probe = tempfile::tempdir().unwrap();
    let rt = runtime(&probe.path().join("spill"), "64m", None);
    let a = session(&rt, Some("16m"));
    let mut stream = block_on(block_on(a.sql(SORTED)).unwrap().execute_stream()).unwrap();
    if let Err(e) = block_on(stream.next()).unwrap() {
        panic!("{e}");
    }
    let one = spill_used(&rt);
    assert!(one > 0.0, "the query keeps spill files while it streams");
    drop(stream);

    let dir = tempfile::tempdir().unwrap();
    // Truncation is intended: a byte count well above one query's spill.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a positive byte count"
    )]
    let cap = (one * 1.5) as u64;
    let rt = runtime(&dir.path().join("spill"), "64m", Some(&cap.to_string()));
    let a = session(&rt, Some("16m"));
    let b = session(&rt, Some("16m"));
    // Alone, the second session's query fits.
    let alone = block_on(block_on(b.sql(SORTED)).unwrap().collect()).unwrap();
    assert_eq!(row_count(&alone), usize::try_from(FACT_ROWS).unwrap());
    // With the first one's files on disk, it does not.
    let mut held = block_on(block_on(a.sql(SORTED)).unwrap().execute_stream()).unwrap();
    assert!(block_on(held.next()).unwrap().is_ok());
    let e = block_on(block_on(b.sql(SORTED)).unwrap().collect()).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_SPILL_CAP_EXCEEDED");
    drop(held);
}

/// A Parquet file of three rows whose footer carries `bytes` of key-value metadata.
fn wide_footer_file(path: &std::path::Path, bytes: usize) {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
            "padding".to_owned(),
            "x".repeat(bytes),
        )]))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(file, schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// Footer and metadata reads are charged to the statement (the session's pool while it is
/// planned, the query's while it runs), so `krishiv.session.memoryLimit` bounds them: a
/// 16 MiB footer is refused under an 8 MiB session and read under a 64 MiB one.
#[test]
fn a_session_limit_bounds_the_footer_reads() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("wide.parquet");
    wide_footer_file(&file, 16 * MIB);
    let rt = runtime(&dir.path().join("spill"), "1g", None);
    let query = format!("SELECT sum(k) FROM parquet.`{}`", file.display());
    let run = |s: &Session| block_on(async { s.sql(&query).await?.collect().await });

    let small = session(&rt, Some("8m"));
    let e = run(&small).unwrap_err();
    assert_eq!(e.error_class().name(), "UNABLE_TO_ACQUIRE_MEMORY", "{e}");

    let large = session(&rt, Some("64m"));
    let got = run(&large).unwrap();
    let sums = got[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(sums.value(0), 6);
}

/// Checks every collected value against the fixture, in any order: a row
/// is `repeat(cast(id AS STRING), 200)` as bytes, and each id below `rows`
/// comes back exactly once. Returns the row count, or the first wrong value,
/// duplicate or missing id.
fn ids_seen_once(batches: &[RecordBatch], rows: usize) -> Result<usize, String> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    let mut seen = vec![false; rows];
    let mut n = 0_usize;
    for b in batches {
        let col = b.column(0);
        let value = |i: usize| -> &[u8] {
            match col.data_type() {
                DataType::Binary => col.as_binary::<i32>().value(i),
                DataType::LargeBinary => col.as_binary::<i64>().value(i),
                DataType::BinaryView => col.as_binary_view().value(i),
                other => panic!("unexpected column type {other}"),
            }
        };
        for i in 0..col.len() {
            if col.is_null(i) {
                return Err(format!("row {n} is null"));
            }
            let v = value(i);
            let id_len = v.len() / 200;
            let id_bytes = &v[..id_len];
            if id_len == 0 || v.len() % 200 != 0 || v != id_bytes.repeat(200).as_slice() {
                return Err(format!(
                    "row {n}: {} bytes, not an id repeated 200 times",
                    v.len()
                ));
            }
            let id: usize = std::str::from_utf8(id_bytes)
                .ok()
                .and_then(|t| t.parse().ok())
                .ok_or_else(|| format!("row {n}: {id_bytes:?} is not an id"))?;
            match seen.get_mut(id) {
                Some(s) if !*s => *s = true,
                Some(_) => return Err(format!("id {id} came back twice")),
                None => return Err(format!("id {id} is outside 0..{rows}")),
            }
            n += 1;
        }
    }
    match seen.iter().position(|s| !s) {
        Some(id) => Err(format!("id {id} is missing")),
        None => Ok(n),
    }
}

/// A collected result larger than the query's memory limit comes back
/// whole instead of hanging (MEM-HANG, 2026-12-18): a driver ahead of the
/// result's order waits for its turn while its scan holds a decode share,
/// and the driver whose turn it is waits in the scan gate for that share.
/// The waiting driver's share is parked and the turn holder passes it, so
/// the wait ends; no other driver passes it, so the gate's bytes stay
/// bounded (reviews of 99b75f33b and 1f31ca8de: a turn kept past its
/// morsel, or held before a driver's first claim, let each driver pass
/// once, 65.9 MB unreserved at 12 drivers and 147.4 MB at 24). The whole
/// table, about 480 MB of rows under a 32 MB limit, read by 12 and by 24
/// ordered drivers: the scans' over-commit stays under a quarter of the
/// limit and the reserved peak within the limit. Bounded: a hang fails
/// within two minutes.
fn collect_the_whole_table(drivers: usize) {
    let top = tempfile::tempdir().unwrap();
    let dir = top.path().join("p").display().to_string();
    let rows = 400_000_usize;
    {
        let s = Session::builder().build().unwrap();
        let create = format!(
            "CREATE TABLE t USING parquet LOCATION '{dir}' AS \
             SELECT id, repeat(cast(id AS STRING), 200) s FROM range(0, 400000)"
        );
        block_on(async { s.sql(&create).await?.collect().await }).unwrap();
    }
    // The drivers whatever the host has.
    let executor = krishiv_exec::TokioExecutor::new(&krishiv_exec::ExecutorConfig {
        compute_threads: drivers,
        io_threads: 2,
        blocking_threads: 4,
        io_blocking_threads: 2,
        release_when_idle: true,
    })
    .unwrap();
    let limit = 32_u64 << 20;
    let rt = EngineRuntime::builder()
        .executor(executor)
        .config("krishiv.memory.limit", "32MB")
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    let q = format!("SELECT cast(s AS BINARY) c FROM parquet.`{dir}` WHERE id < {rows}");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let r = block_on(async { s.sql(&q).await?.collect_with_profile().await });
        let _ = tx.send(
            r.map(|(b, p)| (ids_seen_once(&b, rows), p.metrics.memory))
                .map_err(|e| e.to_string()),
        );
    });
    let (got, memory) = rx
        .recv_timeout(std::time::Duration::from_secs(120))
        .expect("the query hung")
        .unwrap();
    assert_eq!(got, Ok(rows));
    assert!(memory.peak_reserved <= limit, "{memory:?}");
    assert!(memory.scan_unreserved_peak <= limit / 4, "{memory:?}");
}

#[test]
fn a_collected_result_larger_than_the_limit_does_not_hang() {
    collect_the_whole_table(12);
}

#[test]
fn a_collected_result_read_by_24_drivers_stays_bounded() {
    collect_the_whole_table(24);
}
