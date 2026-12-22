// SPDX-License-Identifier: Apache-2.0
//! The relation cache: `df.cache` / `persist` / `unpersist`, the byte cap,
//! invalidation, and the SQL forms that touch it.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::functions::{col, lit};
use krishiv_session::{Session, StorageLevel};

/// A session with the memory table `t(id)` holding `values`.
fn int_session(values: Vec<i32>) -> Session {
    let session = Session::new().unwrap();
    register(&session, "t", values);
    session
}

fn register(session: &Session, name: &str, values: Vec<i32>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", ArrowType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(values))],
    )
    .unwrap();
    session.register_batches(name, schema, vec![batch]).unwrap();
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", ArrowType::Int32, false)]))
}

/// The `id` column of `batches`, unordered.
fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut out: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    out.sort_unstable();
    out
}

/// The schema and the sorted rows of `batches`, each row rendered from its
/// columns' values: the oracle for "the cache returned what the query returns".
fn rendered(batches: &[RecordBatch]) -> (Vec<String>, Vec<String>) {
    let fields = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| format!("{}:{:?}:{}", f.name(), f.data_type(), f.is_nullable()))
                .collect()
        })
        .unwrap_or_default();
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |i| {
                b.columns()
                    .iter()
                    .map(|c| format!("{:?}", c.slice(i, 1)))
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    rows.sort();
    (fields, rows)
}

/// A query-clock column is the proof that later actions read the
/// snapshot: recomputing from the source would read a new query clock.
#[test]
fn later_actions_return_the_values_of_the_first_run() {
    let s = int_session(vec![1, 2, 3]);
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    let df = block_on(s.sql("SELECT id, current_timestamp() AS ts FROM t"))
        .unwrap()
        .cache();
    let first = rendered(&block_on(df.collect()).unwrap());
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(rendered(&block_on(df.collect()).unwrap()), first);
    // Without the entry the query runs again and reads a new clock.
    block_on(df.unpersist()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_ne!(rendered(&block_on(df.collect()).unwrap()), first);
}

#[test]
fn cached_collect_serves_the_snapshot_not_the_source() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    assert!(block_on(df.is_cached()).unwrap());
    // Replacing the table drops what was cached from the old one, as
    // replacing a temporary view does in Spark: a new frame reads the new
    // rows, and the cached frame refills on its next action.
    register(&s, "t", vec![99, 100, 101]);
    assert_eq!(block_on(s.table("t").count()).unwrap(), 3);
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![99, 100, 101]);
    // The registration went with the old table: nothing refills.
    assert!(!block_on(df.is_cached()).unwrap());
}

#[test]
fn uncached_frames_do_not_fill_and_derived_frames_read_entries() {
    let s = int_session(vec![1, 2]);
    // No `cache()`: no entry, however often the frame runs.
    let df = s.table("t");
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    // A frame derived from a cached frame is not itself cached, but its
    // actions read the matching entry.
    let cached = s.table("t").cache();
    assert_eq!(block_on(cached.count()).unwrap(), 2);
    let filtered = cached.filter(col("id").gt(lit(0)));
    assert!(!block_on(filtered.is_cached()).unwrap());
    // Both frames read the snapshot until something drops it.
    assert_eq!(ids(&block_on(filtered.collect()).unwrap()), vec![1, 2]);
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    // Replacing the table drops the entry and its registration: all read the
    // new table, and nothing refills.
    register(&s, "t", vec![99]);
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![99]);
    assert_eq!(ids(&block_on(filtered.collect()).unwrap()), vec![99]);
    assert!(!block_on(cached.is_cached()).unwrap());
    assert_eq!(ids(&block_on(cached.collect()).unwrap()), vec![99]);
    assert!(!block_on(cached.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn principals_never_share_an_entry() {
    use krishiv_plan::analyzer::{Principal, PrincipalKind};
    let data = || {
        let schema = schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .unwrap();
        (schema, batch)
    };
    let (schema, batch) = data();
    let a = Session::builder()
        .principal(Principal::new("a", PrincipalKind::User))
        .build()
        .unwrap();
    a.register_batches("t", schema, vec![batch]).unwrap();
    let (schema, batch) = data();
    let b = Session::builder()
        .principal(Principal::new("b", PrincipalKind::User))
        .build()
        .unwrap();
    b.register_batches("t", schema, vec![batch]).unwrap();
    assert_eq!(block_on(a.table("t").cache().collect()).unwrap().len(), 1);
    assert!(block_on(a.table("t").is_cached()).unwrap());
    assert!(a.cache_reserved() > 0);
    // B runs the same query but holds no entry: per-session caches never
    // cross principals (the pool counters confirm it).
    assert!(!block_on(b.table("t").is_cached()).unwrap());
    assert_eq!(b.cache_reserved(), 0);
    assert_eq!(block_on(b.table("t").count()).unwrap(), 2);
}

#[test]
fn unpersist_returns_the_pool_to_baseline() {
    let s = int_session(vec![1, 2, 3]);
    let baseline = s.cache_reserved();
    let df = s.table("t").cache();
    assert_eq!(block_on(df.collect()).unwrap().len(), 1);
    assert!(s.cache_reserved() > baseline);
    let df = block_on(df.unpersist()).unwrap();
    assert_eq!(s.cache_reserved(), baseline);
    assert!(!block_on(df.is_cached()).unwrap());
    // Unpersisting again is a no-op.
    let df = block_on(df.unpersist()).unwrap();
    assert_eq!(s.cache_reserved(), baseline);
    assert!(!block_on(df.is_cached()).unwrap());
}

#[test]
fn persist_accepts_every_storage_level() {
    let s = int_session(vec![1]);
    for level in [
        StorageLevel::MEMORY_ONLY,
        StorageLevel::MEMORY_ONLY_2,
        StorageLevel::MEMORY_AND_DISK,
        StorageLevel::MEMORY_AND_DISK_2,
        StorageLevel::DISK_ONLY,
        StorageLevel::DISK_ONLY_2,
        StorageLevel::OFF_HEAP,
    ] {
        let df = s.table("t").persist(level);
        assert_eq!(block_on(df.count()).unwrap(), 1);
        assert!(block_on(df.is_cached()).unwrap());
        block_on(df.unpersist()).unwrap();
    }
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn the_cap_runs_uncached_not_failed() {
    let s = Session::builder()
        .config("krishiv.cache.maxBytes", "1b")
        .build()
        .unwrap();
    register(&s, "t", vec![1, 2]);
    let baseline = s.cache_reserved();
    // A memory-only level: over the cap it is not stored at all.
    let df = s.table("t").persist(StorageLevel::MEMORY_ONLY);
    // One byte cannot hold the snapshot: the query still succeeds.
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    // Registered, but no data was stored.
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), baseline);
}

/// A running fill holds its batches in the `relation_cache` pool, so they
/// count against the memory limit while the query streams; a cancelled fill
/// gives them back and caches nothing.
#[test]
fn a_running_fill_is_charged_to_the_pool_and_released_on_cancel() {
    use futures::StreamExt as _;
    let s = int_session((0..4096).collect());
    let baseline = s.cache_reserved();
    let df = s.table("t").cache();
    let mut stream = block_on(df.execute_stream()).unwrap();
    let first = block_on(stream.next()).unwrap().unwrap();
    assert!(first.num_rows() > 0);
    assert!(
        s.cache_reserved() > baseline,
        "the buffered batch is not charged: {} <= {baseline}",
        s.cache_reserved()
    );
    // Dropped before the end: nothing stored, the bytes given back.
    drop(stream);
    assert_eq!(s.cache_reserved(), baseline);
    // Registered, with no data.
    assert!(block_on(df.is_cached()).unwrap());
    // Run to the end, the same bytes become the stored snapshot.
    assert_eq!(block_on(df.count()).unwrap(), 4096);
    assert!(block_on(df.is_cached()).unwrap());
    assert!(s.cache_reserved() > baseline);
    block_on(df.unpersist()).unwrap();
    assert_eq!(s.cache_reserved(), baseline);
}

/// A pool that refuses the fill's bytes (`krishiv.memory.limit`) leaves the
/// query uncached, never failed.
#[test]
fn a_refused_reservation_runs_uncached_not_failed() {
    let s = Session::builder()
        .config("krishiv.memory.limit", "1b")
        .build()
        .unwrap();
    register(&s, "t", (0..4096).collect());
    let df = s.table("t").cache();
    // Drained, not counted: `count()` is an aggregate (as `SELECT count(*)`),
    // whose own memory a one-byte pool refuses.
    let rows = block_on(async {
        let mut stream = df.execute_stream().await.unwrap();
        let mut rows = 0;
        while let Some(batch) = futures::StreamExt::next(&mut stream).await {
            rows += batch.unwrap().num_rows();
        }
        rows
    });
    assert_eq!(rows, 4096);
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn refresh_table_drops_only_that_tables_entries() {
    let s = int_session(vec![1]);
    register(&s, "u", vec![7]);
    let t = s.table("t").cache();
    let u = s.table("u").cache();
    assert_eq!(block_on(t.count()).unwrap(), 1);
    assert_eq!(block_on(u.count()).unwrap(), 1);
    // Replacing `t` drops its entries and keeps `u`'s.
    register(&s, "t", vec![2, 3]);
    assert!(!block_on(t.is_cached()).unwrap());
    assert!(block_on(u.is_cached()).unwrap());
    assert_eq!(ids(&block_on(t.collect()).unwrap()), vec![2, 3]);
    // REFRESH TABLE drops only that table's entries.
    let u_bytes = s.cache_reserved();
    assert!(u_bytes > 0);
    let t = s.table("t").cache();
    assert_eq!(ids(&block_on(t.collect()).unwrap()), vec![2, 3]);
    block_on(s.sql("REFRESH TABLE t")).unwrap();
    // The data goes, the registration stays (it refills on use), `u` is untouched.
    assert_eq!(s.cache_reserved(), u_bytes);
    assert!(block_on(t.is_cached()).unwrap());
    assert!(block_on(u.is_cached()).unwrap());
    assert_eq!(ids(&block_on(t.collect()).unwrap()), vec![2, 3]);
    assert_eq!(ids(&block_on(u.collect()).unwrap()), vec![7]);
    // A missing table fails as in Spark, quoting the whole name.
    for sql in [
        "REFRESH TABLE nosuch",
        "REFRESH TABLE nosuchdb.t",
        "UNCACHE TABLE nosuchdb.t",
    ] {
        let e = block_on(s.sql(sql)).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{sql}");
    }
    block_on(s.sql("UNCACHE TABLE IF EXISTS nosuchdb.t")).unwrap();
}

#[test]
fn clear_cache_and_uncache_table() {
    let s = int_session(vec![1]);
    let df = s.table("t").cache();
    assert_eq!(block_on(df.count()).unwrap(), 1);
    assert!(block_on(df.is_cached()).unwrap());
    block_on(s.sql("CLEAR CACHE")).unwrap();
    // `CLEAR CACHE` drops the registrations too: nothing refills.
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    assert_eq!(block_on(df.count()).unwrap(), 1);
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    let df = s.table("t").cache();
    assert_eq!(block_on(df.count()).unwrap(), 1);
    assert!(block_on(df.is_cached()).unwrap());
    block_on(s.sql("UNCACHE TABLE t")).unwrap();
    assert!(!block_on(df.is_cached()).unwrap());
    // `IF EXISTS` tolerates a missing table; without it, the table must exist.
    block_on(s.sql("UNCACHE TABLE IF EXISTS missing")).unwrap();
    let e = block_on(s.sql("UNCACHE TABLE missing")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
}

/// Every plan and expression form the cache key encodes: each query is
/// cached, run twice (the second action reads the entry) and must return
/// what the uncached query returns.
#[test]
fn every_plan_shape_caches_and_reads_back_the_same_rows() {
    let s = int_session(vec![1, 2, 3, 4]);
    register(&s, "u", vec![3, 4, 5]);
    for sql in [
        "SELECT id, id + 1 AS next, CAST(id AS BIGINT) AS wide FROM t",
        "SELECT * FROM t WHERE id > 1 AND id NOT IN (SELECT id FROM u)",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
        "SELECT t.id, (SELECT max(id) FROM u) AS top FROM t",
        "SELECT t.id AS a, u.id AS b FROM t JOIN u ON t.id = u.id",
        "SELECT t.id FROM t LEFT JOIN u USING (id)",
        "SELECT t.id FROM t CROSS JOIN u",
        "SELECT id % 2 AS parity, count(*) AS n, count(DISTINCT id) AS d FROM t GROUP BY id % 2 HAVING count(*) > 1",
        "SELECT id, count(*) FILTER (WHERE id > 2) FROM t GROUP BY ROLLUP (id)",
        "SELECT id, count(*) FROM t GROUP BY CUBE (id)",
        "SELECT id, count(*) FROM t GROUP BY GROUPING SETS ((id), ())",
        "SELECT id, sum(id) OVER (PARTITION BY id % 2 ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        "SELECT id, rank() OVER w FROM t WINDOW w AS (ORDER BY id DESC NULLS LAST)",
        "SELECT id FROM t ORDER BY id DESC LIMIT 2",
        "SELECT id FROM t UNION ALL SELECT id FROM u",
        "SELECT id FROM t INTERSECT SELECT id FROM u",
        "SELECT id FROM t EXCEPT SELECT id FROM u",
        "WITH c AS (SELECT id FROM t) SELECT c.id FROM c JOIN c AS d ON c.id = d.id",
        "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS v(n, s)",
        "SELECT CASE WHEN id > 2 THEN 'big' ELSE 'small' END AS size FROM t",
        "SELECT transform(array(id, id + 1), x -> x * 2) AS doubled FROM t",
        "SELECT named_struct('a', id, 'b', id + 1).a AS a FROM t",
        "SELECT * FROM t PIVOT (count(id) FOR id IN (1, 2))",
        "SELECT * FROM (SELECT 1 AS a, 2 AS b) UNPIVOT (v FOR k IN (a, b))",
        "SELECT * FROM range(3)",
        "SELECT * EXCEPT (id) , 1 AS one FROM t",
        "SELECT DATE '2024-01-02' AS d, TIMESTAMP '2024-01-02 03:04:05' AS ts, t.id FROM t",
        "SELECT builtin.abs(id) FROM t",
    ] {
        let uncached = block_on(
            block_on(s.sql(sql))
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
                .collect(),
        )
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let df = block_on(s.sql(sql)).unwrap().cache();
        for _ in 0..2 {
            let got = block_on(df.collect()).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(rendered(&got), rendered(&uncached), "{sql}");
        }
        assert!(block_on(df.is_cached()).unwrap(), "{sql}");
        block_on(df.unpersist()).unwrap();
    }
    assert_eq!(s.cache_reserved(), 0);
}

/// A result with two columns of one name is not cached (a scan finds its
/// columns by name), and runs uncached with the right values.
#[test]
fn results_with_duplicate_column_names_run_uncached() {
    let s = int_session(vec![1, 2, 3]);
    register(&s, "u", vec![2, 3, 4]);
    let df = block_on(s.sql("SELECT t.id, u.id FROM t JOIN u ON t.id = u.id"))
        .unwrap()
        .cache();
    for _ in 0..2 {
        let rows = block_on(df.collect()).unwrap();
        let (left, right): (Vec<_>, Vec<_>) = rows
            .iter()
            .map(|b| {
                (
                    b.column(0).as_primitive::<Int32Type>().values().to_vec(),
                    b.column(1).as_primitive::<Int32Type>().values().to_vec(),
                )
            })
            .unzip();
        assert_eq!(left.concat(), right.concat());
        assert_eq!(left.concat().len(), 2);
    }
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn cache_table_sql_reads_the_relation_into_the_cache() {
    let s = int_session(vec![1, 2]);
    assert_eq!(s.cache_reserved(), 0);
    block_on(s.sql("CACHE TABLE t")).unwrap();
    assert!(s.cache_reserved() > 0);
    block_on(s.sql("UNCACHE TABLE t")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
    // `LAZY` only registers; `AS query` caches, and the query makes the temporary view first.
    block_on(s.sql("CACHE LAZY TABLE t")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
    assert!(block_on(s.table("t").is_cached()).unwrap());
    block_on(s.sql("CACHE TABLE doubled AS SELECT id * 2 AS d FROM t")).unwrap();
    assert!(s.cache_reserved() > 0);
    block_on(s.sql("CLEAR CACHE")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
    // Refreshing a path drops file entries.
    block_on(s.sql("REFRESH '/tmp/path'")).unwrap();
    // `IDENTIFIER(...)` names are evaluated first, so they match entries like any other spelling.
    block_on(s.sql("CACHE TABLE IDENTIFIER('t')")).unwrap();
    block_on(s.sql("REFRESH TABLE IDENTIFIER('t')")).unwrap();
    block_on(s.sql("UNCACHE TABLE IDENTIFIER('t')")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn hidden_cache_names_are_reserved() {
    let s = Session::new().unwrap();
    let e = s
        .register_batches("__krishiv_cache_0", schema(), vec![])
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivReservedTempViewName);
    // Reads of one behave exactly as missing tables.
    let missing = block_on(s.sql("SELECT * FROM nope")).unwrap_err();
    let e = block_on(s.sql("SELECT * FROM `__krishiv_cache_0`")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
    assert_eq!(e.sql_state(), missing.sql_state());
}

fn part_file(dir: &tempfile::TempDir, sub: &str) -> std::path::PathBuf {
    let root = dir.path().join(sub);
    let mut files: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 1, "one part file per write: {files:?}");
    files.pop().unwrap()
}

#[test]
fn engine_writes_invalidate_but_external_ones_stay_invisible() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let data = data.to_str().unwrap().to_owned();
    let other = dir.path().join("other");
    let other = other.to_str().unwrap().to_owned();
    let s = Session::new().unwrap();
    register(&s, "t", vec![1, 2]);
    block_on(
        s.table("t")
            .write()
            .mode("overwrite")
            .format("parquet")
            .save(&data),
    )
    .unwrap();
    let df = s.read().parquet([data.clone()]).cache();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    assert!(block_on(df.is_cached()).unwrap());
    // The engine's own overwrite of the cached path invalidates: the next
    // action lists the files again.
    register(&s, "t", vec![3]);
    block_on(
        s.table("t")
            .write()
            .mode("overwrite")
            .format("parquet")
            .save(&data),
    )
    .unwrap();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![3]);
    assert!(block_on(df.is_cached()).unwrap());
    // An external overwrite of the cached path stays invisible, as in
    // Spark: no listing, no version, no invalidation. The bytes are
    // replaced behind the engine's back (a copy of another valid part
    // file), so only the cache decides what the next action reads.
    register(&s, "t", vec![4, 5, 6]);
    block_on(
        s.table("t")
            .write()
            .mode("overwrite")
            .format("parquet")
            .save(&other),
    )
    .unwrap();
    // The write above dropped the entry, so the fresh rows cache again first.
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![3]);
    let src = part_file(&dir, "other");
    let dst = part_file(&dir, "data");
    std::fs::copy(src, dst).unwrap();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![3]);
}

#[test]
fn refresh_path_drops_file_entries() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let data = data.to_str().unwrap().to_owned();
    let s = Session::new().unwrap();
    register(&s, "t", vec![1]);
    block_on(
        s.table("t")
            .write()
            .mode("overwrite")
            .format("parquet")
            .save(&data),
    )
    .unwrap();
    let df = s.read().parquet([data.clone()]).cache();
    assert_eq!(block_on(df.count()).unwrap(), 1);
    assert!(block_on(df.is_cached()).unwrap());
    assert!(s.cache_reserved() > 0);
    block_on(s.sql(&format!("REFRESH '{data}'"))).unwrap();
    // The data is dropped; the registration stays and refills on use.
    assert_eq!(s.cache_reserved(), 0);
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(block_on(df.count()).unwrap(), 1);
    assert!(s.cache_reserved() > 0);
}

#[test]
fn views_and_dropped_tables_drop_their_entries() {
    let s = int_session(vec![1, 2]);
    block_on(s.sql("CREATE TEMPORARY VIEW v AS SELECT id FROM t")).unwrap();
    let df = s.table("v").cache();
    assert_eq!(block_on(df.count()).unwrap(), 2);
    assert!(block_on(df.is_cached()).unwrap());
    block_on(s.sql("CREATE OR REPLACE TEMPORARY VIEW v AS SELECT id FROM t WHERE id > 1")).unwrap();
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    assert_eq!(block_on(s.table("v").count()).unwrap(), 1);
    let again = s.table("v").cache();
    assert_eq!(block_on(again.count()).unwrap(), 1);
    block_on(s.sql("DROP VIEW v")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
    let again = s.table("t").cache();
    assert_eq!(block_on(again.count()).unwrap(), 2);
    assert!(s.drop_temp_view("t"));
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn a_zero_cap_disables_caching_even_for_an_empty_result() {
    let s = int_session(vec![1, 2]);
    block_on(s.sql("SET krishiv.cache.maxBytes = 0")).unwrap();
    let df = s.table("t").cache();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    let empty = s.table("t").filter(col("id").gt(lit(100))).cache();
    assert_eq!(block_on(empty.count()).unwrap(), 0);
    assert!(block_on(df.is_cached()).unwrap());
    assert!(block_on(empty.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn a_fill_that_started_before_an_invalidation_is_not_stored() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    let mut stream = block_on(df.execute_stream()).unwrap();
    // The fill is under way when the table is refreshed.
    block_on(s.sql("REFRESH TABLE t")).unwrap();
    while block_on(futures::StreamExt::next(&mut stream)).is_some() {}
    drop(stream);
    // Registered, but the stale fill was not stored.
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
}

#[test]
fn a_cached_frame_can_be_written_from_its_snapshot() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    assert_eq!(block_on(df.count()).unwrap(), 2);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out");
    block_on(df.write().format("csv").save(path.to_str().unwrap())).unwrap();
    assert!(path.exists());
}

/// The same logical plan under another resolution configuration (ANSI mode)
/// is another cache entry: the first run's snapshot is not served to it.
#[test]
fn a_configuration_change_does_not_serve_the_old_snapshot() {
    let s = int_session(vec![1, 2]);
    block_on(s.sql("SET spark.sql.ansi.enabled = false")).unwrap();
    let df = block_on(s.sql("SELECT id FROM t")).unwrap().cache();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    assert!(block_on(df.is_cached()).unwrap());
    block_on(s.sql("SET spark.sql.ansi.enabled = true")).unwrap();
    assert!(!block_on(df.is_cached()).unwrap());
    // Registered under the old configuration: this run neither reads nor fills.
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2]);
    assert!(!block_on(df.is_cached()).unwrap());
    block_on(s.sql("SET spark.sql.ansi.enabled = false")).unwrap();
    assert!(block_on(df.is_cached()).unwrap());
}

/// G1: registration is eager, and the first action of any frame that uses the
/// registered plan fills it, even one that is not the cached frame.
#[test]
fn a_derived_frames_action_fills_the_registration() {
    let s = int_session(vec![1, 2, 3]);
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    let cached = block_on(s.sql("SELECT id, current_timestamp() AS ts FROM t"))
        .unwrap()
        .cache();
    assert_eq!(s.cache_reserved(), 0);
    let derived = cached.filter(col("id").gt(lit(0)));
    assert!(!block_on(derived.is_cached()).unwrap());
    let from_derived = rendered(&block_on(derived.collect()).unwrap());
    // The derived frame's action filled the cached frame's snapshot ...
    assert!(s.cache_reserved() > 0);
    // ... so it reads the same clock as the derived frame did, not a new one.
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(rendered(&block_on(cached.collect()).unwrap()), from_derived);
    assert!(!block_on(derived.is_cached()).unwrap());
}

/// G1: an identical frame built elsewhere sees the registration, and a
/// registered whole plan fills when its own action runs.
#[test]
fn an_identical_frame_sees_the_registration() {
    let s = int_session(vec![1, 2]);
    let _cached = s.table("t").filter(col("id").gt(lit(0))).cache();
    let twin = s.table("t").filter(col("id").gt(lit(0)));
    assert!(block_on(twin.is_cached()).unwrap());
    assert_eq!(s.cache_reserved(), 0);
    assert_eq!(ids(&block_on(twin.collect()).unwrap()), vec![1, 2]);
    assert!(s.cache_reserved() > 0);
}

/// G2: `is_cached` and `storage_level` answer from the registry, before any action;
/// the first level wins; `unpersist` clears both.
#[test]
fn storage_level_answers_from_the_registry() {
    let s = int_session(vec![1, 2]);
    let plain = s.table("t");
    assert!(!block_on(plain.is_cached()).unwrap());
    assert_eq!(block_on(plain.storage_level()).unwrap(), StorageLevel::NONE);
    let df = s.table("t").persist(StorageLevel::DISK_ONLY);
    assert!(block_on(df.is_cached()).unwrap());
    assert_eq!(
        block_on(df.storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
    assert_eq!(s.cache_reserved(), 0);
    // A second persist keeps the original level.
    let again = df.persist(StorageLevel::MEMORY_ONLY);
    assert_eq!(
        block_on(again.storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
    // `cache()` is `MEMORY_AND_DISK`.
    let cached = s.table("t").filter(col("id").gt(lit(1))).cache();
    assert_eq!(
        block_on(cached.storage_level()).unwrap(),
        StorageLevel::MEMORY_AND_DISK
    );
    // The level is a property of the plan, not of the frame that asked.
    assert_eq!(
        block_on(s.table("t").storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
    let df = block_on(df.unpersist()).unwrap();
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(block_on(df.storage_level()).unwrap(), StorageLevel::NONE);
    // `NONE` registers nothing; unpersisting an uncached frame raises nothing.
    let none = s.table("t").persist(StorageLevel::NONE);
    assert!(!block_on(none.is_cached()).unwrap());
    block_on(none.unpersist()).unwrap();
}

/// A frame that cannot analyze registers nothing and raises at its own action.
#[test]
fn a_plan_that_fails_analysis_is_not_registered() {
    let s = int_session(vec![1]);
    let bad = s.table("t").select([col("nope")]).cache();
    assert!(block_on(s.table("t").is_cached()).is_ok());
    assert!(block_on(bad.collect()).is_err());
}

/// G6: `CACHE LAZY TABLE` registers and reads nothing; the first use fills it.
#[test]
fn cache_lazy_table_registers_only() {
    let s = int_session(vec![1, 2]);
    block_on(s.sql("CACHE LAZY TABLE t")).unwrap();
    assert_eq!(s.cache_reserved(), 0);
    assert!(block_on(s.table("t").is_cached()).unwrap());
    assert_eq!(block_on(s.table("t").count()).unwrap(), 2);
    assert!(s.cache_reserved() > 0);
    block_on(s.sql("UNCACHE TABLE t")).unwrap();
    assert!(!block_on(s.table("t").is_cached()).unwrap());
    // A missing table still fails.
    let e = block_on(s.sql("CACHE LAZY TABLE nosuch")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
    // `CACHE TABLE` (eager) fills at once.
    block_on(s.sql("CACHE TABLE t")).unwrap();
    assert!(s.cache_reserved() > 0);
}

/// One fill per key: two actions that both find the registration empty do not
/// both fill it.
#[test]
fn one_fill_per_key() {
    use futures::StreamExt as _;
    let s = int_session((0..4096).collect());
    let df = s.table("t").cache();
    let mut first = block_on(df.execute_stream()).unwrap();
    assert!(block_on(first.next()).unwrap().unwrap().num_rows() > 0);
    let after_first = s.cache_reserved();
    // The second action finds the first one filling: it runs uncached.
    let mut second = block_on(df.execute_stream()).unwrap();
    assert!(block_on(second.next()).unwrap().unwrap().num_rows() > 0);
    assert_eq!(s.cache_reserved(), after_first);
    while block_on(second.next()).is_some() {}
    drop(second);
    assert_eq!(s.cache_reserved(), after_first);
    while block_on(first.next()).is_some() {}
    drop(first);
    assert!(s.cache_reserved() > 0);
    block_on(df.unpersist()).unwrap();
    assert_eq!(s.cache_reserved(), 0);
}

/// A spill directory under `dir` (the spill manager creates it private: a
/// temporary directory may be writable by others).
fn spill_dir(dir: &tempfile::TempDir) -> std::path::PathBuf {
    dir.path().join("spill")
}

/// A session spilling under `dir`, with `pairs` set.
fn disk_session(dir: &tempfile::TempDir, pairs: &[(&str, &str)]) -> Session {
    let mut builder =
        Session::builder().config("krishiv.spill.dir", spill_dir(dir).to_str().unwrap());
    for (k, v) in pairs {
        builder = builder.config(*k, *v);
    }
    let s = builder.build().unwrap();
    register(&s, "t", (0..5000).collect());
    s
}

/// The `.spill` files under `dir`.
fn spill_files(dir: &std::path::Path) -> usize {
    let mut n = 0;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for e in entries.flatten() {
        let path = e.path();
        if path.is_dir() {
            n += spill_files(&path);
        } else if path.extension().is_some_and(|x| x == "spill") {
            n += 1;
        }
    }
    n
}

/// The relation row of `system.caches`: entries, memory bytes, disk bytes,
/// pending registrations, spills, evictions.
fn relation_row(s: &Session) -> [i64; 6] {
    let batches = block_on(async {
        s.sql(
            "SELECT entries, memory_bytes, disk_bytes, entries_pending, spills, evictions \
             FROM system.caches WHERE cache = 'relation'",
        )
        .await?
        .collect()
        .await
    })
    .unwrap();
    let b = &batches[0];
    let v = |i: usize| {
        b.column(i)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0)
    };
    [v(0), v(1), v(2), v(3), v(4), v(5)]
}

/// `DISK_ONLY` writes the snapshot to a spill file at the fill: no pool
/// memory stays held, later actions (a derived frame's filter and projection
/// too) read the file, and `unpersist` deletes it.
#[test]
fn disk_only_entries_live_in_a_spill_file() {
    let dir = tempfile::tempdir().unwrap();
    let s = disk_session(&dir, &[]);
    let baseline = s.cache_reserved();
    let df = s.table("t").persist(StorageLevel::DISK_ONLY);
    assert_eq!(relation_row(&s)[3], 1, "registered, no data yet");
    assert_eq!(block_on(df.count()).unwrap(), 5000);
    assert_eq!(s.cache_reserved(), baseline);
    let [entries, memory, disk, pending, _, _] = relation_row(&s);
    assert_eq!((entries, memory, pending), (1, 0, 0));
    assert!(disk > 0);
    assert_eq!(spill_files(dir.path()), 1);
    // Read back whole, and through a derived frame.
    assert_eq!(
        ids(&block_on(df.collect()).unwrap()),
        (0..5000).collect::<Vec<_>>()
    );
    let derived = df.filter(col("id").lt(lit(10))).select(vec![col("id")]);
    assert_eq!(
        ids(&block_on(derived.collect()).unwrap()),
        (0..10).collect::<Vec<_>>()
    );
    // A limit over the file.
    assert_eq!(block_on(df.limit(3).count()).unwrap(), 3);
    let df = block_on(df.unpersist()).unwrap();
    assert_eq!(spill_files(dir.path()), 0);
    assert_eq!(relation_row(&s)[2], 0);
    assert_eq!(block_on(df.count()).unwrap(), 5000);
}

/// A disk entry is the snapshot of the first run: a query-clock column reads
/// the same values from the file.
#[test]
fn a_disk_entry_returns_the_values_of_the_first_run() {
    let dir = tempfile::tempdir().unwrap();
    let s = disk_session(&dir, &[]);
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    let df = block_on(s.sql("SELECT id, current_timestamp() AS ts FROM t"))
        .unwrap()
        .persist(StorageLevel::DISK_ONLY);
    let first = rendered(&block_on(df.collect()).unwrap());
    assert!(relation_row(&s)[2] > 0);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(rendered(&block_on(df.collect()).unwrap()), first);
}

/// `MEMORY_AND_DISK` over `krishiv.cache.maxBytes` goes to disk instead of
/// running uncached.
#[test]
fn memory_and_disk_over_the_cap_is_written_to_disk() {
    let dir = tempfile::tempdir().unwrap();
    let s = disk_session(&dir, &[("krishiv.cache.maxBytes", "1b")]);
    let baseline = s.cache_reserved();
    let df = s.table("t").cache();
    assert_eq!(block_on(df.count()).unwrap(), 5000);
    let [entries, memory, disk, _, _, _] = relation_row(&s);
    assert_eq!((entries, memory), (1, 0));
    assert!(disk > 0);
    assert_eq!(s.cache_reserved(), baseline);
    assert_eq!(
        ids(&block_on(df.collect()).unwrap()),
        (0..5000).collect::<Vec<_>>()
    );
    // A memory-only level over the same cap stays uncached.
    let other = s
        .table("t")
        .filter(col("id").gt(lit(-1)))
        .persist(StorageLevel::MEMORY_ONLY);
    assert_eq!(block_on(other.count()).unwrap(), 5000);
    assert_eq!(relation_row(&s)[0], 1);
}

/// A disk write the spill cap refuses stores nothing: the query succeeds,
/// the registration stays without data.
#[test]
fn a_refused_disk_write_runs_uncached_not_failed() {
    let dir = tempfile::tempdir().unwrap();
    let s = disk_session(&dir, &[("krishiv.spill.maxBytes", "1b")]);
    let df = s.table("t").persist(StorageLevel::DISK_ONLY);
    assert_eq!(block_on(df.count()).unwrap(), 5000);
    let [entries, memory, disk, pending, _, _] = relation_row(&s);
    assert_eq!((entries, memory, disk, pending), (0, 0, 0, 1));
    assert_eq!(s.cache_reserved(), 0);
    assert_eq!(spill_files(dir.path()), 0);
    assert!(block_on(df.is_cached()).unwrap());
}

/// Closing the session drops its entries: the memory and the spill files.
#[test]
fn closing_the_session_removes_its_spill_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = disk_session(&dir, &[]);
    let df = s.table("t").persist(StorageLevel::DISK_ONLY);
    assert_eq!(block_on(df.count()).unwrap(), 5000);
    let mem = s.table("t").filter(col("id").gt(lit(1))).cache();
    assert_eq!(block_on(mem.count()).unwrap(), 4998);
    assert_eq!(spill_files(dir.path()), 1);
    assert!(s.cache_reserved() > 0);
    s.close();
    assert_eq!(spill_files(dir.path()), 0);
    assert_eq!(s.cache_reserved(), 0);
}

/// `krishiv.cache.defaultStorageLevel` is the native name of the same setting.
#[test]
fn the_krishiv_key_sets_the_default_storage_level() {
    let s = int_session(vec![1, 2, 3]);
    s.conf()
        .set("krishiv.cache.defaultStorageLevel", "DISK_ONLY")
        .unwrap();
    assert_eq!(
        block_on(s.table("t").cache().storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
}

/// `spark.sql.defaultCacheStorageLevel` is the level of `cache()` and `CACHE TABLE`.
#[test]
fn the_default_storage_level_follows_the_config() {
    let s = int_session(vec![1, 2, 3]);
    assert_eq!(
        block_on(s.table("t").cache().storage_level()).unwrap(),
        StorageLevel::MEMORY_AND_DISK
    );
    block_on(s.table("t").unpersist()).unwrap();
    s.conf()
        .set("spark.sql.defaultCacheStorageLevel", "disk_only")
        .unwrap();
    assert_eq!(
        block_on(s.table("t").cache().storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
    block_on(s.table("t").unpersist()).unwrap();
    block_on(s.sql("CACHE TABLE t")).unwrap();
    assert_eq!(
        block_on(s.table("t").storage_level()).unwrap(),
        StorageLevel::DISK_ONLY
    );
    assert!(
        s.conf()
            .set("spark.sql.defaultCacheStorageLevel", "bogus")
            .is_err()
    );
}

/// A session whose warehouse is under `dir`, with the managed (versioned) tables `src(id)`
/// holding 1, 2, 3 and `other(id)` holding 10.
fn table_session(dir: &tempfile::TempDir) -> Session {
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().join("wh").to_str().unwrap(),
        )
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE src (id INT) USING parquet",
        "INSERT INTO src VALUES (1), (2), (3)",
        "CREATE TABLE other (id INT) USING parquet",
        "INSERT INTO other VALUES (10)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    s
}

/// Spark's `recacheByPlan` (design §3.1): a write to a permanent table drops the data and keeps
/// the registration, so `is_cached` and `storage_level` stay, the next action refills it with
/// the new rows, and no registration is left pending (review B2).
#[test]
fn a_write_to_a_permanent_table_keeps_the_registration_and_refills() {
    let dir = tempfile::tempdir().unwrap();
    let s = table_session(&dir);
    let df = s.table("src").cache();
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2, 3]);
    let [entries, _, _, pending, _, _] = relation_row(&s);
    assert_eq!((entries, pending), (1, 0));
    block_on(async { s.sql("INSERT INTO src VALUES (4)").await?.collect().await }).unwrap();
    assert!(block_on(df.is_cached()).unwrap(), "the registration stays");
    assert_eq!(
        block_on(df.storage_level()).unwrap(),
        StorageLevel::MEMORY_AND_DISK
    );
    let [entries, _, _, pending, _, _] = relation_row(&s);
    assert_eq!((entries, pending), (0, 1), "the data is dropped");
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2, 3, 4]);
    let [entries, memory, _, pending, _, _] = relation_row(&s);
    assert_eq!((entries, pending), (1, 0), "refilled by the next action");
    assert!(memory > 0);
    // Read back from the refilled entry.
    assert_eq!(ids(&block_on(df.collect()).unwrap()), vec![1, 2, 3, 4]);
    let df = block_on(df.unpersist()).unwrap();
    assert!(!block_on(df.is_cached()).unwrap());
    assert_eq!(relation_row(&s)[..4], [0, 0, 0, 0]);
}

/// A frame derived from a cached one that also reads another permanent table fills and then
/// reads the registration: a subtree is matched on the versions of the tables it reads, not on
/// those of the whole query (review M4).
#[test]
fn a_derived_frame_reading_another_versioned_table_uses_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let s = table_session(&dir);
    let df = s.table("src").cache();
    let derived = df.union(&s.table("other"));
    assert_eq!(
        ids(&block_on(derived.collect()).unwrap()),
        vec![1, 2, 3, 10]
    );
    assert_eq!(
        relation_row(&s)[0],
        1,
        "the derived frame's action filled it"
    );
    assert_eq!(
        ids(&block_on(derived.collect()).unwrap()),
        vec![1, 2, 3, 10]
    );
}

/// A string column registered as `Utf8` (what Python hands over) caches, checkpoints and
/// reads back; a refresh keeps the registration, the next action refills it.
#[test]
fn a_string_column_registered_as_utf8_caches_and_checkpoints() {
    use arrow_array::StringArray;
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("age", ArrowType::Int32, false),
        Field::new("name", ArrowType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![2, 5])),
            Arc::new(StringArray::from(vec!["Alice", "Bob"])),
        ],
    )
    .unwrap();
    session.register_batches("t", schema, vec![batch]).unwrap();
    let cp = block_on(session.table("t").local_checkpoint(true, None)).unwrap();
    assert_eq!(block_on(cp.count()).unwrap(), 2);
    let cached = session.table("t").cache();
    assert_eq!(block_on(cached.count()).unwrap(), 2);
    block_on(session.sql("REFRESH TABLE t")).unwrap();
    assert_eq!(block_on(cached.count()).unwrap(), 2);
    assert!(block_on(cached.is_cached()).unwrap());
}

/// Replacing the view a cached frame reads re-analyzes it to the new definition; the registration of the old
/// plan does not carry over.
#[test]
fn a_cached_frame_follows_a_replaced_view() {
    let session = Session::new().unwrap();
    register(&session, "t", vec![1]);
    let cached = session.table("t").cache();
    assert_eq!(ids(&block_on(cached.collect()).unwrap()), vec![1]);
    register(&session, "t", vec![2]);
    assert_eq!(ids(&block_on(cached.collect()).unwrap()), vec![2]);
    block_on(session.sql("REFRESH TABLE t")).unwrap();
    assert!(!block_on(cached.is_cached()).unwrap());
    assert_eq!(ids(&block_on(cached.collect()).unwrap()), vec![2]);
    assert!(
        !block_on(cached.is_cached()).unwrap(),
        "the old plan's registration is gone"
    );
    assert!(block_on(cached.cache().is_cached()).unwrap());
}

/// PY-036: after an action fills the cache, EXPLAIN shows Spark's `InMemoryTableScan` where the
/// cached plan was, and no hidden snapshot name.
#[test]
fn explain_shows_a_cache_node_once_the_cache_holds_data() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    let _ = block_on(df.collect()).unwrap();
    let text = block_on(df.explain(krishiv_session::ExplainMode::Simple)).unwrap();
    assert!(text.contains("InMemoryTableScan"), "{text}");
    assert!(!text.contains("__krishiv_cache"), "{text}");
}

/// PY-036: Spark 4.2.0 names a cached plan `InMemoryRelation` in the optimized logical plan and
/// `InMemoryTableScan` in the physical plan.
#[test]
fn extended_explain_names_the_cached_plan_as_spark_does_in_each_section() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    let _ = block_on(df.collect()).unwrap();
    let text = block_on(df.explain(krishiv_session::ExplainMode::Extended)).unwrap();
    let (logical, physical) = text.split_once("== Physical Plan ==").unwrap();
    let (_, optimized) = logical
        .split_once("== Optimized Logical Plan ==\n")
        .unwrap();
    let first = |section: &str| section.trim_start().lines().next().unwrap().to_owned();
    assert!(first(optimized).starts_with("InMemoryRelation"), "{text}");
    assert!(physical.contains("InMemoryTableScan"), "{text}");
    let relation = line_with(physical, "InMemoryRelation [", &text);
    assert!(
        relation.ends_with("], StorageLevel(disk, memory, deserialized, 1 replicas)"),
        "{text}"
    );
    assert!(!text.contains("__krishiv_cache"), "{text}");
}

/// Spark 4.2.0 `EXPLAIN FORMATTED` over a filled cache: the node is `InMemoryTableScan`, in the
/// outline and in its detail block, and `Arguments:` lists what it reads, not a node name.
#[test]
fn formatted_explain_names_the_cache_scan_node_as_spark_does() {
    let s = int_session(vec![1, 2]);
    let df = s.table("t").cache();
    let _ = block_on(df.collect()).unwrap();
    let text = block_on(df.explain(krishiv_session::ExplainMode::Formatted)).unwrap();
    assert!(text.contains("InMemoryTableScan ("), "{text}");
    assert!(text.contains(") InMemoryTableScan\nArguments: ["), "{text}");
    let (_, arguments) = text
        .split_once(") InMemoryRelation\nArguments: [")
        .expect(&text);
    assert!(
        arguments
            .lines()
            .next()
            .unwrap()
            .ends_with("], StorageLevel(disk, memory, deserialized, 1 replicas)"),
        "{text}"
    );
    assert!(!text.contains("__krishiv_cache"), "{text}");
}

/// Spark 4.2.0: a cache shows in `EXPLAIN` before its first action, by `CACHE LAZY TABLE` or
/// `cache()`, in every mode; explaining fills nothing and the next action runs the cached plan.
#[test]
fn explain_shows_a_cache_before_its_first_action() {
    use krishiv_session::ExplainMode;
    let s = int_session(vec![1, 2]);
    run_sql(
        &s,
        "CACHE LAZY TABLE c AS SELECT CAST(id AS DECIMAL(10, 2)) a, make_interval(0, 1) i \
         FROM range(5)",
    );
    let df = block_on(s.sql("SELECT * FROM c")).unwrap();
    for mode in [
        ExplainMode::Simple,
        ExplainMode::Formatted,
        ExplainMode::Cost,
    ] {
        let text = block_on(df.explain(mode)).unwrap();
        assert!(text.contains("Scan In-memory table c"), "{text}");
        assert!(text.contains("InMemoryRelation"), "{text}");
        assert!(!text.contains("__krishiv"), "{text}");
    }
    assert_eq!(block_on(df.count()).unwrap(), 5);

    let frame = s.table("t").cache();
    let text = block_on(frame.explain(ExplainMode::Simple)).unwrap();
    assert!(text.contains("InMemoryTableScan"), "{text}");
    assert_eq!(block_on(frame.count()).unwrap(), 2);
}

/// The first line of `section` that holds `needle`.
fn line_with<'a>(section: &'a str, needle: &str, text: &str) -> &'a str {
    section
        .lines()
        .find(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("{needle}: {text}"))
}

fn physical_of(s: &krishiv_session::Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    block_on(df.explain(krishiv_session::ExplainMode::Simple)).unwrap()
}

fn run_sql(s: &krishiv_session::Session, sql: &str) {
    block_on(async { s.sql(sql).await.unwrap().collect().await }).unwrap();
}

/// Spark 4.2.0: the scan of a cache made by `CACHE TABLE name` is `Scan In-memory table <name>`,
/// the name as written, over `InMemoryRelation` and the cached plan.
#[test]
fn explain_names_a_cache_made_by_cache_table_and_shows_the_cached_plan() {
    let s = int_session(vec![1, 2]);
    run_sql(
        &s,
        "CREATE TEMPORARY VIEW Mixed AS SELECT id + 1 AS b FROM t",
    );
    run_sql(&s, "CACHE TABLE mIXED");
    let text = physical_of(&s, "SELECT * FROM mixed");
    let scan = text.find("Scan In-memory table mIXED ").expect(&text);
    let line = line_with(&text, "+- InMemoryRelation [b#", &text);
    assert!(
        line.ends_with("], StorageLevel(disk, memory, deserialized, 1 replicas)"),
        "{text}"
    );
    let relation = text.find("+- InMemoryRelation [").expect(&text);
    assert!(scan < relation, "{text}");
    // The cached plan's own scan of `t` is below the relation.
    assert!(text[relation..].lines().count() > 1, "{text}");
    assert!(!text.contains("InMemoryTableScan"), "{text}");
    assert!(!text.contains("__krishiv_cache"), "{text}");
}

/// Spark 4.2.0: a cache over another cache nests, each with its own name and storage level.
#[test]
fn explain_nests_the_caches_a_cached_plan_reads() {
    let s = int_session(vec![1, 2]);
    run_sql(&s, "CACHE TABLE inner_c AS SELECT id AS q FROM t");
    run_sql(
        &s,
        "CACHE TABLE outer_c OPTIONS ('storageLevel' 'MEMORY_ONLY_SER_2') AS SELECT q + 1 AS r FROM inner_c",
    );
    let text = physical_of(&s, "SELECT * FROM outer_c");
    let at = |needle: &str| {
        text.find(needle)
            .unwrap_or_else(|| panic!("{needle}: {text}"))
    };
    let outer = at("Scan In-memory table outer_c ");
    let level = at("], StorageLevel(memory, 2 replicas)");
    let inner = at("Scan In-memory table inner_c ");
    let inner_level = at("], StorageLevel(disk, memory, deserialized, 1 replicas)");
    assert!(
        outer < level && level < inner && inner < inner_level,
        "{text}"
    );
}

/// Spark 4.2.0: `catalog.cacheTable` names its cache too, and the first registration of a plan
/// keeps its name (or none).
#[test]
fn explain_keeps_the_name_of_the_first_registration() {
    let s = int_session(vec![1, 2]);
    run_sql(&s, "CREATE TEMPORARY VIEW v AS SELECT id FROM t");
    block_on(s.catalog().cache_table("v")).unwrap();
    let text = physical_of(&s, "SELECT * FROM v");
    assert!(text.contains("Scan In-memory table v "), "{text}");
    block_on(s.catalog().uncache_table("v")).unwrap();

    let _ = block_on(s.table("v").cache().collect()).unwrap();
    run_sql(&s, "CACHE TABLE v");
    let text = physical_of(&s, "SELECT * FROM v");
    assert!(text.contains("InMemoryTableScan"), "{text}");
    assert!(!text.contains("In-memory table"), "{text}");
    block_on(s.catalog().uncache_table("v")).unwrap();

    let held = block_on(
        s.catalog()
            .cache_table_at("v", krishiv_session::StorageLevel::DISK_ONLY),
    )
    .unwrap();
    let _ = block_on(held.collect()).unwrap();
    let text = physical_of(&s, "SELECT * FROM v");
    assert!(text.contains("Scan In-memory table v "), "{text}");
    assert!(text.contains("], StorageLevel(disk, 1 replicas)"), "{text}");
}

/// Spark 4.2.0: `CACHE TABLE ... OPTIONS ('storageLevel' ...)` caches at that level: the key in any
/// case, the value upper-cased but not trimmed, other keys ignored.
#[test]
fn cache_table_takes_its_storage_level_option() {
    let level_of = |options: &str| {
        let s = int_session(vec![1, 2]);
        run_sql(&s, "CREATE TEMPORARY VIEW v AS SELECT id FROM t");
        run_sql(&s, &format!("CACHE TABLE v OPTIONS ({options})"));
        block_on(s.table("v").storage_level()).unwrap()
    };
    assert_eq!(
        level_of("'storageLevel' 'disk_only'"),
        StorageLevel::DISK_ONLY
    );
    assert_eq!(
        level_of("'STORAGELEVEL' 'MEMORY_ONLY'"),
        StorageLevel::MEMORY_ONLY
    );
    assert_eq!(
        level_of("storageLevel 'Memory_Only_2'"),
        StorageLevel::MEMORY_ONLY_2
    );
    assert_eq!(level_of("'other' 'x'"), StorageLevel::MEMORY_AND_DISK);
    assert_eq!(level_of("'storageLevel' 'NONE'"), StorageLevel::NONE);
}

/// Spark 4.2.0: an unknown level is `Invalid StorageLevel: <NAME>` and leaves no view behind.
#[test]
fn cache_table_refuses_an_unknown_storage_level_before_it_creates_the_view() {
    for (value, shown) in [
        ("'bogus'", "BOGUS"),
        ("' DISK_ONLY '", " DISK_ONLY "),
        ("''", ""),
        ("1", "1"),
        ("1.5", "1.5"),
        ("true", "TRUE"),
    ] {
        let s = int_session(vec![1, 2]);
        let sql = format!("CACHE TABLE made OPTIONS ('storageLevel' {value}) AS SELECT id FROM t");
        let Err(error) = block_on(s.sql(&sql)) else {
            panic!("{value:?} was taken")
        };
        assert_eq!(error.error_class(), ErrorClass::KrishivInvalidStorageLevel);
        assert!(
            error
                .to_string()
                .contains(&format!("Invalid StorageLevel: {shown}")),
            "{error}"
        );
        assert!(
            block_on(s.sql("SELECT * FROM made")).is_err(),
            "the view was made"
        );
    }
}

/// Spark resolves the table of `CACHE TABLE name` before it reads the level.
#[test]
fn cache_table_reports_a_missing_table_before_an_unknown_storage_level() {
    let s = int_session(vec![1, 2]);
    let Err(error) = block_on(s.sql("CACHE TABLE missing OPTIONS ('storageLevel' 'bogus')")) else {
        panic!("a missing table was cached")
    };
    assert_eq!(error.error_class(), ErrorClass::TableOrViewNotFound);
    // With `AS query` the query is analyzed first.
    let sql = "CACHE TABLE made OPTIONS ('storageLevel' 'bogus') AS SELECT * FROM missing";
    let Err(error) = block_on(s.sql(sql)) else {
        panic!("a missing table was cached")
    };
    assert_eq!(error.error_class(), ErrorClass::TableOrViewNotFound);
}

/// The columns of `line`'s first bracketed list, ids removed.
fn listed(line: &str) -> Vec<String> {
    let list = &line[line.find('[').unwrap() + 1..line.rfind("], ").unwrap()];
    list.split(", ")
        .map(|c| c.rsplit_once('#').unwrap().0.to_owned())
        .collect()
}

/// Spark 4.2.0: `InMemoryRelation` lists every cached column, whatever the query reads; a `]` in a
/// column name does not cut the list.
#[test]
fn explain_lists_every_cached_column_under_a_pruned_read() {
    let s = int_session(vec![1, 2]);
    run_sql(
        &s,
        "CREATE TEMPORARY VIEW two AS SELECT id AS `x]y`, id + 1 AS b FROM t",
    );
    run_sql(&s, "CACHE TABLE two");
    for read in [
        "SELECT b FROM two",
        "SELECT `x]y` FROM two",
        "SELECT count(*) FROM two",
    ] {
        let text = physical_of(&s, read);
        let line = line_with(&text, "InMemoryRelation [", &text);
        assert_eq!(listed(line), ["x]y", "b"], "{read}: {text}");
        let df = block_on(s.sql(read)).unwrap();
        let text = block_on(df.explain(krishiv_session::ExplainMode::Formatted)).unwrap();
        let at = text.find(") InMemoryRelation").expect(&text);
        let line = line_with(&text[at..], "Arguments: [", &text);
        assert_eq!(listed(line), ["x]y", "b"], "{read}: {text}");
    }
    // The id of a read column is the same on the scan and on the relation.
    let text = physical_of(&s, "SELECT b FROM two");
    let scan = line_with(&text, "Scan In-memory table two", &text);
    let column = &scan[scan.find("[b#").expect(&text) + 1..scan.find(']').unwrap()];
    assert!(
        line_with(&text, "InMemoryRelation [", &text).contains(&format!(", {column}]")),
        "{text}"
    );
}

/// Spark 4.2.0: a cached temporary view is read from the cache under any letter case of its name.
#[test]
fn a_cached_temporary_view_is_found_under_another_letter_case() {
    let s = int_session(vec![1, 2]);
    run_sql(&s, "CREATE TEMPORARY VIEW Mixed AS SELECT id FROM t");
    run_sql(&s, "CACHE TABLE MIXED");
    for read in ["mixed", "Mixed", "mIxEd"] {
        let text = physical_of(&s, &format!("SELECT * FROM {read}"));
        assert!(
            text.contains("Scan In-memory table MIXED "),
            "{read}: {text}"
        );
    }
}

/// Spark 4.2.0 keeps the join over two cached scans: only a scan is renamed and holds the relation,
/// though a join's detail may name the cache it sends a runtime filter into.
#[test]
fn explain_keeps_a_join_over_cached_scans() {
    let s = int_session(vec![1, 2]);
    run_sql(
        &s,
        "CREATE TEMPORARY VIEW two AS SELECT id AS a, id + 1 AS b FROM t",
    );
    run_sql(
        &s,
        "CREATE TEMPORARY VIEW wide AS SELECT id AS w1, id + 1 AS w2 FROM t",
    );
    run_sql(&s, "CACHE TABLE two");
    for (read, scans) in [
        ("SELECT x.a, y.b FROM two x JOIN two y ON x.a = y.a", 2),
        (
            "SELECT x.a, y.b FROM two x JOIN wide w ON x.a = w.w1 JOIN two y ON w.w2 = y.b",
            2,
        ),
        (
            "SELECT x.a FROM two x JOIN wide w ON x.a = w.w1 WHERE w.w2 = 2",
            1,
        ),
    ] {
        let df = block_on(s.sql(read)).unwrap();
        let physical = physical_of(&s, read);
        let formatted = block_on(df.explain(krishiv_session::ExplainMode::Formatted)).unwrap();
        // The formatted form names each node in its tree and again in its numbered details.
        for (text, mentions) in [(physical, 1), (formatted, 2)] {
            assert!(!text.contains("__krishiv_cache"), "{read}: {text}");
            assert!(text.contains("Join"), "{read}: {text}");
            assert!(
                !text.contains("Scan In-memory table two ."),
                "{read}: {text}"
            );
            let count = |what: &str| text.lines().filter(|l| l.contains(what)).count();
            let expected = scans * mentions;
            assert_eq!(
                count("Scan In-memory table two"),
                expected,
                "{read}: {text}"
            );
            assert_eq!(count("InMemoryRelation"), expected, "{read}: {text}");
        }
    }
}

/// Spark 4.2.0: `EXPLAIN FORMATTED` ends an `InMemoryRelation`'s arguments with the order the
/// cached plan's rows are in, where it has one.
#[test]
fn formatted_explain_lists_a_cached_plans_ordering() {
    let s = int_session(vec![1, 2]);
    let run = |sql: &str| block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    run(
        "CREATE TEMPORARY VIEW src AS SELECT c0 AS a, c0 + 1 AS b FROM \
         (SELECT * FROM t AS t(c0))",
    );
    let cases: [(&str, &str); 16] = [
        (
            "SELECT a, b FROM src ORDER BY a DESC, b",
            "a DESC NULLS LAST, b ASC NULLS FIRST",
        ),
        (
            "SELECT a FROM src ORDER BY a NULLS LAST",
            "a ASC NULLS LAST",
        ),
        (
            "SELECT a FROM (SELECT a, b FROM src ORDER BY a, b)",
            "a ASC NULLS FIRST",
        ),
        ("SELECT b FROM (SELECT a, b FROM src ORDER BY a, b)", ""),
        (
            "SELECT a AS z, a AS w FROM (SELECT a FROM src ORDER BY a)",
            "w ASC NULLS FIRST",
        ),
        (
            "SELECT a, a AS z FROM (SELECT a FROM src ORDER BY a) WHERE a > 0",
            "z ASC NULLS FIRST",
        ),
        ("SELECT a FROM src SORT BY a", "a ASC NULLS FIRST"),
        (
            "SELECT a FROM src ORDER BY 1 + 0 > 0, a",
            "a ASC NULLS FIRST",
        ),
        (
            "WITH q AS (SELECT a FROM src ORDER BY a) SELECT * FROM q",
            "a ASC NULLS FIRST",
        ),
        ("SELECT * FROM range(3)", "id ASC NULLS FIRST"),
        (
            "SELECT id AS k, id + 1 AS m FROM range(3, 0, -1)",
            "k DESC NULLS LAST",
        ),
        ("SELECT a FROM src ORDER BY a LIMIT 1", ""),
        // `Offset` is an `OrderPreservingUnaryNode`; `LIMIT .. OFFSET` goes through `GlobalLimit`.
        ("SELECT a FROM src ORDER BY a OFFSET 1", "a ASC NULLS FIRST"),
        ("SELECT a FROM src ORDER BY a LIMIT 5 OFFSET 1", ""),
        (
            "SELECT a, count(*) FROM (SELECT a FROM src ORDER BY a) GROUP BY a",
            "",
        ),
        ("SELECT a FROM src", ""),
    ];
    for (i, (query, expected)) in cases.iter().enumerate() {
        run(&format!("CACHE TABLE c{i} AS {query}"));
        let df = block_on(s.sql(&format!("SELECT * FROM c{i}"))).unwrap();
        let text = block_on(df.explain(krishiv_session::ExplainMode::Formatted)).unwrap();
        let (_, arguments) = text
            .split_once(") InMemoryRelation\nArguments: ")
            .expect(&text);
        let line = arguments.lines().next().unwrap();
        let (_, keys) = line.split_once("1 replicas)").expect(&text);
        let mut shown = keys.to_owned();
        while let Some(at) = shown.find('#') {
            let digits = shown[at + 1..]
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(shown.len() - at - 1);
            shown.replace_range(at..=at + digits, "");
        }
        let expected = match *expected {
            "" => String::new(),
            keys => format!(", [{keys}]"),
        };
        assert_eq!(shown, expected, "{query}\n{text}");
        let simple = block_on(df.explain(krishiv_session::ExplainMode::Simple)).unwrap();
        let relation = line_with(&simple, "InMemoryRelation [", &simple);
        assert!(relation.ends_with("1 replicas)"), "{simple}");
        run(&format!("UNCACHE TABLE c{i}"));
    }
}

/// Spark's `InMemoryRelation.computeStats` reads the cached plan's statistics until the cache
/// holds data: `EXPLAIN COST` shows the same relation estimate before and after the first action.
#[test]
fn an_unfilled_cache_reports_its_plans_row_estimate() {
    let s = int_session(vec![1, 2, 3]);
    run_sql(&s, "CACHE LAZY TABLE small AS SELECT * FROM t");
    let cost = |s: &Session| {
        let df = block_on(s.sql("SELECT * FROM small")).unwrap();
        block_on(df.explain(krishiv_session::ExplainMode::Cost)).unwrap()
    };
    let before = cost(&s);
    assert!(before.contains("rowCount=3"), "{before}");
    run_sql(&s, "SELECT count(*) FROM small");
    let after = cost(&s);
    assert!(after.contains("rowCount=3"), "{after}");
}

/// An unfilled cache over a source without statistics prints the same default `rowCount` as a
/// plain scan of it, and the join `EXPLAIN` plans is the same before and after the first action
/// (the provider's statistics are asserted by the unit test in `cache.rs`).
#[test]
fn an_unfilled_cache_over_a_source_without_statistics_explains_as_a_plain_scan() {
    let s = int_session(vec![1, 2, 3]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.csv");
    std::fs::write(&path, "id\n1\n2\n3\n").unwrap();
    run_sql(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW f USING csv OPTIONS (path '{}', header 'true', inferSchema 'true')",
            path.display()
        ),
    );
    run_sql(&s, "CACHE LAZY TABLE c AS SELECT * FROM f");
    let explain = |s: &Session, sql: &str, mode| {
        let df = block_on(s.sql(sql)).unwrap();
        block_on(df.explain(mode)).unwrap()
    };
    let join = "SELECT * FROM t JOIN c ON t.id = c.id";
    let joins = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| l.contains("Join"))
            .map(|l| {
                let l = l.split('#').next().unwrap_or(l);
                l.trim_start_matches([' ', '+', '-', ':']).to_owned()
            })
            .collect()
    };
    // `EXPLAIN COST` prints the default guess for any source without statistics, a plain scan
    // of the file included; the cache must print the same guess, not a measured count.
    let cost = explain(&s, "SELECT * FROM c", krishiv_session::ExplainMode::Cost);
    let plain = explain(&s, "SELECT * FROM f", krishiv_session::ExplainMode::Cost);
    let count = |text: &str| {
        let (_, after) = text.split_once("rowCount=").expect(text);
        after[..8].to_owned()
    };
    assert_eq!(count(&cost), count(&plain), "{cost}\n{plain}");
    let before = joins(&explain(&s, join, krishiv_session::ExplainMode::Simple));
    run_sql(&s, "SELECT count(*) FROM c");
    let after = joins(&explain(&s, join, krishiv_session::ExplainMode::Simple));
    assert!(!before.is_empty(), "{before:?}");
    assert_eq!(before, after);
}
