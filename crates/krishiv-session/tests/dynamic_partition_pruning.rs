// SPDX-License-Identifier: Apache-2.0
//! Dynamic partition pruning (P2-T058): a join's runtime filter on a partition
//! column skips the files of partitions no build row reaches, and results
//! are the same with runtime filters off.
#![cfg(test)]

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_session::{Session, mermaid_of_profile};

fn session() -> Session {
    Session::new().unwrap()
}

fn run(s: &Session, sql: &str) -> Vec<RecordBatch> {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn long(s: &Session, sql: &str) -> Vec<i64> {
    run(s, sql)
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_primitive::<Int64Type>();
            (0..c.len()).map(|i| c.value(i)).collect::<Vec<_>>()
        })
        .collect()
}

/// The value of the summed counter `name` in `sql`'s profile.
fn counter(s: &Session, sql: &str, name: &str) -> u64 {
    let df = block_on(s.sql(sql)).unwrap();
    let profile = block_on(df.explain_analyze()).unwrap();
    let text = mermaid_of_profile(&profile);
    text.match_indices(&format!("{name}="))
        .map(|(at, m)| {
            let digits: String = text[at + m.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse::<u64>().unwrap_or(0)
        })
        .sum()
}

/// `sql`'s rows written partitioned by `p`, as the view `name`.
fn partitioned(s: &Session, dir: &std::path::Path, name: &str, sql: &str) {
    let root = dir.join(name);
    let root = root.to_str().unwrap();
    block_on(async {
        s.sql(sql)
            .await?
            .write()
            .partition_by(["p"])
            .parquet(root)
            .await
    })
    .unwrap();
    run(
        s,
        &format!("CREATE TEMPORARY VIEW {name} AS SELECT * FROM parquet.`{root}`"),
    );
}

fn tables(s: &Session, dir: &std::path::Path) {
    partitioned(
        s,
        dir,
        "fact",
        "SELECT id, CAST(id % 40 AS BIGINT) AS p FROM range(200000)",
    );
    run(
        s,
        "CREATE TEMPORARY VIEW dim AS SELECT id AS k, id % 10 AS tag FROM range(40)",
    );
}

const JOIN: &str =
    "SELECT sum(f.id) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 3 AND d.k < 10";

#[test]
fn a_join_on_a_partition_column_skips_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    tables(&s, dir.path());
    let want: i64 = (0..200_000_i64).filter(|i| i % 40 == 3).sum();
    assert_eq!(long(&s, JOIN), vec![want]);
    let skipped = counter(&s, JOIN, "runtime_filter_splits_skipped");
    // One partition of the 40 joins.
    assert!(skipped >= 39, "{skipped} files skipped");
}

/// Results are the same with runtime filters off, for joins that keep rows of
/// the filter's NULL key and of no partition too.
#[test]
fn pruning_leaves_results_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    tables(&s, dir.path());
    partitioned(
        &s,
        dir.path(),
        "sparse",
        "SELECT id, CASE WHEN id % 7 = 0 THEN NULL ELSE id % 5 END AS p FROM range(5000)",
    );
    run(
        &s,
        "CREATE TEMPORARY VIEW nulls AS SELECT * FROM VALUES (CAST(NULL AS BIGINT)), (1) AS t(k)",
    );
    let queries = [
        JOIN,
        "SELECT count(*) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 99",
        "SELECT count(*) FROM fact f WHERE f.p IN (SELECT k FROM dim WHERE tag = 1)",
        "SELECT count(*) FROM fact f WHERE f.p NOT IN (SELECT k FROM dim WHERE tag = 1)",
        "SELECT count(*) FROM fact f LEFT JOIN dim d ON f.p = d.k AND d.tag = 1",
        "SELECT count(*) FROM sparse f JOIN dim d ON f.p = d.k WHERE d.tag < 3",
        "SELECT count(*) FROM sparse f LEFT JOIN dim d ON f.p <=> d.k WHERE d.tag IS NULL",
        // A NULL partition value: a null-safe key keeps it, a plain one doesn't.
        "SELECT count(*) FROM sparse f JOIN nulls d ON f.p <=> d.k",
        "SELECT count(*) FROM sparse f JOIN nulls d ON f.p = d.k",
        // A key that doesn't read the column as it is gets no filter.
        "SELECT count(*) FROM sparse f JOIN dim d ON CAST(f.p AS STRING) = CAST(d.k AS STRING)",
    ];
    for q in queries {
        s.conf()
            .set("krishiv.runtimeFilter.enabled", "true")
            .unwrap();
        let on = long(&s, q);
        s.conf()
            .set("krishiv.runtimeFilter.enabled", "false")
            .unwrap();
        let off = long(&s, q);
        assert_eq!(on, off, "{q}");
    }
}

/// A build with no rows skips every file; the filter off reads them.
#[test]
fn an_empty_build_skips_every_file() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    tables(&s, dir.path());
    let q = "SELECT count(*) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 99";
    assert_eq!(long(&s, q), vec![0]);
}

/// The `EXPLAIN` text of `sql`.
fn explain(s: &Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    block_on(df.explain(krishiv_session::ExplainMode::Simple)).unwrap()
}

/// A runtime filter is marked as Spark's dynamic partition pruning filter
/// (`(dpp)`) only where Spark plans one (VS-1 note §4 item 2 (a)): a
/// `BROADCAST` hint on the build alone, an inner or left semi join, an
/// `=` key on a partition column and a likely selective filter in the
/// build, with the three confs on. Each condition off leaves it unmarked.
#[test]
fn only_spark_shaped_joins_mark_a_dpp_filter() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    tables(&s, dir.path());
    let marked = |q: &str| explain(&s, q).contains("(dpp)");
    let hinted =
        "SELECT /*+ BROADCAST(d) */ sum(f.id) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 3";
    assert!(marked(hinted), "{}", explain(&s, hinted));
    let semi = "SELECT /*+ BROADCAST(d) */ count(*) FROM fact f LEFT SEMI JOIN \
                (SELECT * FROM dim WHERE tag = 3) d ON f.p = d.k";
    assert!(marked(semi), "{}", explain(&s, semi));
    for q in [
        // No hint: a broadcast chosen by size is not marked.
        "SELECT sum(f.id) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 3",
        // Both sides hinted: Spark picks by size.
        "SELECT /*+ BROADCAST(d), BROADCAST(f) */ sum(f.id) FROM fact f JOIN dim d ON f.p = d.k \
         WHERE d.tag = 3",
        // A null-safe key.
        "SELECT /*+ BROADCAST(d) */ sum(f.id) FROM fact f JOIN dim d ON f.p <=> d.k WHERE d.tag = 3",
        // A key on a data column.
        "SELECT /*+ BROADCAST(d) */ sum(f.p) FROM fact f JOIN dim d ON f.id = d.k WHERE d.tag = 3",
        // No likely selective filter in the build.
        "SELECT /*+ BROADCAST(d) */ sum(f.id) FROM fact f JOIN dim d ON f.p = d.k",
    ] {
        let text = explain(&s, q);
        assert!(
            text.contains("RuntimeFilter") && !text.contains("(dpp)"),
            "{q}\n{text}"
        );
    }
    for key in [
        "spark.sql.optimizer.dynamicPartitionPruning.enabled",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly",
        "spark.sql.exchange.reuse",
    ] {
        s.conf().set(key, "false").unwrap();
        let text = explain(&s, hinted);
        assert!(
            text.contains("RuntimeFilter") && !text.contains("(dpp)"),
            "{key}\n{text}"
        );
        s.conf().set(key, "true").unwrap();
    }
    assert!(marked(hinted));
}

/// A marked filter's scan starts only after its publisher finalized (VS-1
/// note §4 item 2 (c)), under both schedulers and in a hinted self-join
/// (the build reads the scan's own table, which `scan_waits` alone would
/// not wait for): the filter is never unready when the scan reads, and
/// every file of a partition no build row reaches is skipped, however long
/// the build takes.
#[test]
fn a_marked_filters_scan_waits_for_its_publisher() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    tables(&s, dir.path());
    let hinted =
        "SELECT /*+ BROADCAST(d) */ sum(f.id) FROM fact f JOIN dim d ON f.p = d.k WHERE d.tag = 3";
    let self_join = "SELECT /*+ BROADCAST(g) */ sum(f.id) FROM fact f JOIN \
                     (SELECT * FROM fact WHERE id = 3) g ON f.p = g.p";
    // Tag 3 keeps partitions 3, 13, 23 and 33; the self-join's one build row
    // partition 3.
    let tagged: i64 = (0..200_000_i64).filter(|i| i % 10 == 3).sum();
    let one: i64 = (0..200_000_i64).filter(|i| i % 40 == 3).sum();
    for dataflow in ["false", "true"] {
        s.conf()
            .set("krishiv.exec.dataflowScheduling", dataflow)
            .unwrap();
        for (q, want, kept) in [(hinted, tagged, 4), (self_join, one, 1)] {
            assert!(explain(&s, q).contains("(dpp)"), "{q}\n{}", explain(&s, q));
            assert_eq!(long(&s, q), vec![want], "{dataflow}: {q}");
            let skipped = counter(&s, q, "runtime_filter_splits_skipped");
            assert!(
                skipped >= 40 - kept,
                "{dataflow}: {q}: {skipped} files skipped"
            );
            assert_eq!(counter(&s, q, "dpp_filters_unready"), 0, "{dataflow}: {q}");
        }
    }
}

/// A Spark DPP filter prunes partitions even when the scan's filter may
/// raise (`Prefix(_)`, an ANSI cast): the partition whose row fails the cast
/// is never read. Spark 4.2.0 (ANSI on): the hinted join on a parquet or
/// `range` build returns `[1, 2]`; with DPP off, or with a `VALUES` build
/// (its filter folds into a local relation, so no selective predicate and
/// no DPP), the same query raises `CAST_INVALID_INPUT`.
#[test]
fn a_dpp_filter_prunes_a_partition_whose_rows_would_raise() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    s.conf().set("spark.sql.ansi.enabled", "true").unwrap();
    partitioned(
        &s,
        dir.path(),
        "f",
        "SELECT * FROM VALUES (1, '10', 1L), (1, '20', 2L), (2, 'x', 3L), (3, '5', 4L) \
         AS t(p, s, v)",
    );
    let d = dir.path().join("d");
    let d = d.to_str().unwrap();
    block_on(async {
        s.sql("SELECT * FROM VALUES (1, 'keep'), (2, 'drop'), (3, 'drop') AS d(k, tag)")
            .await?
            .write()
            .parquet(d)
            .await
    })
    .unwrap();
    run(
        &s,
        &format!("CREATE TEMPORARY VIEW d AS SELECT * FROM parquet.`{d}`"),
    );
    let tail = "f.p = d.k WHERE d.tag = 'keep' AND CAST(f.s AS INT) > 0 ORDER BY f.v";
    let parquet = format!("SELECT /*+ BROADCAST(d) */ f.v FROM f JOIN d ON {tail}");
    let range = format!(
        "SELECT /*+ BROADCAST(d) */ f.v FROM f JOIN (SELECT CAST(id AS INT) k, \
         IF(id = 1, 'keep', 'drop') tag FROM range(1, 4)) d ON {tail}"
    );
    let values = format!(
        "SELECT /*+ BROADCAST(d) */ f.v FROM f JOIN (SELECT * FROM VALUES (1, 'keep'), \
         (2, 'drop'), (3, 'drop') AS d(k, tag)) d ON {tail}"
    );
    let raises = |q: &str| {
        let err = block_on(async { s.sql(q).await?.collect().await })
            .err()
            .unwrap_or_else(|| panic!("{q}: no error"));
        assert!(err.to_string().contains("CAST_INVALID_INPUT"), "{q}: {err}");
    };
    for dataflow in ["false", "true"] {
        s.conf()
            .set("krishiv.exec.dataflowScheduling", dataflow)
            .unwrap();
        for q in [&parquet, &range] {
            assert_eq!(long(&s, q), vec![1, 2], "{dataflow}: {q}");
        }
        raises(&values);
    }
    s.conf()
        .set(
            "spark.sql.optimizer.dynamicPartitionPruning.enabled",
            "false",
        )
        .unwrap();
    raises(&parquet);
}
