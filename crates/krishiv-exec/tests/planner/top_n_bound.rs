// SPDX-License-Identifier: Apache-2.0
//! The top-N bound on an aggregate's output (`krishiv.exec.agg.topNBound`):
//! an `ORDER BY … LIMIT` whose first key is a 64-bit integer value of the
//! grouped aggregate below hands it the first key of the last row it keeps,
//! and the aggregate drops the groups that are strictly worse before it
//! decodes their keys. Results never change; where it applies the `TopN`
//! receives fewer rows, and a first key that is a group key, a computed
//! projection or a value of another type leaves the aggregate's output
//! whole.
//!
//! With C5b the groups that tie the first key are tested on the integer
//! group keys that follow it in the `ORDER BY`, so a top-N whose first key
//! ties almost every group (ClickBench q33) also receives few rows.

use std::sync::Arc;

use krishiv_memory::{MemoryConfig, TreePool};

use super::Runnable;
use super::runtime_filters::{table, write};
use super::tpch::{parquet_files, rows};

/// The rows in output order and the rows the plan's `TopN` operators
/// received.
fn run(plan: &Runnable) -> (Vec<String>, u64) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(1 << 30),
        ..MemoryConfig::default()
    });
    let (out, query) = super::run_in(plan, &root);
    let out = out.unwrap_or_else(|e| panic!("{e}\n{plan}"));
    let ranked = query
        .metrics()
        .operators
        .values()
        .filter(|e| e.name == "TopN")
        .map(|e| e.metrics.rows_in)
        .sum();
    (rows(&out), ranked)
}

#[test]
fn top_n_results_do_not_depend_on_the_bound_on_the_aggregate() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 43;
    // About two rows a key: most groups tie at a count of 1, 2 or 3.
    write(dir.path(), "t.parquet", &table(&mut rng, 60_000, 30_000, 5));
    let sources = [("t", vec!["t.parquet".to_owned()])];
    let t = parquet_files(dir.path(), &sources, true, &rt);
    // (query, whether the bound drops groups at the aggregate)
    let cases = [
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c DESC, k64 LIMIT 10",
            true,
        ),
        // Ascending: the bound is the smallest count, and its many ties pass.
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c, k64 LIMIT 10",
            true,
        ),
        (
            "SELECT s, count(*) AS c, sum(v) AS total FROM t GROUP BY s \
             ORDER BY total DESC, s LIMIT 7 OFFSET 5",
            true,
        ),
        // Through a projection that reorders and renames columns.
        (
            "SELECT n, k FROM (SELECT k64 AS k, count(*) AS n FROM t GROUP BY k64) \
             ORDER BY n DESC, k LIMIT 3",
            true,
        ),
        // `GROUP BY 1, k64` (ClickBench q35's shape): here the literal stays
        // a group key and the projection passes it as a column.
        (
            "SELECT 1, k64, count(*) AS c FROM t GROUP BY 1, k64 ORDER BY c DESC, k64 LIMIT 10",
            true,
        ),
        (
            "SELECT 1, s, count(*) AS c FROM t GROUP BY 1, s ORDER BY c DESC, s LIMIT 10",
            true,
        ),
        // Through a projection that computes an aliased literal: the plan a
        // session's optimizer makes of q35 once it drops the literal key
        // (checked below).
        (
            "SELECT 1 AS one, s, c FROM (SELECT s, count(*) AS c FROM t GROUP BY s) \
             ORDER BY c DESC, s LIMIT 10",
            true,
        ),
        // A value that is NULL for one group (the NULL key's): it passes the
        // bound and the top-N ranks it, first or last.
        (
            "SELECT k32, sum(k64) AS total FROM t GROUP BY k32 ORDER BY total DESC, k32 LIMIT 10",
            true,
        ),
        (
            "SELECT k32, sum(k64) AS total FROM t GROUP BY k32 \
             ORDER BY total ASC NULLS FIRST, k32 LIMIT 10",
            true,
        ),
        // The first key is a group key.
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY k64 DESC, c LIMIT 10",
            false,
        ),
        // An expression between the aggregate and the top-N.
        (
            "SELECT k64, c2 FROM (SELECT k64, count(*) * 2 AS c2 FROM t GROUP BY k64) \
             ORDER BY c2 DESC, k64 LIMIT 10",
            false,
        ),
        // A value that is not a 64-bit integer.
        (
            "SELECT k64, avg(v) AS a FROM t GROUP BY k64 ORDER BY a DESC, k64 LIMIT 10",
            false,
        ),
        (
            "SELECT k64, max(d51) AS m FROM t GROUP BY k64 ORDER BY m DESC, k64 LIMIT 10",
            false,
        ),
        // `LIMIT 0`: no bound is attached (design section 7).
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c DESC, k64 LIMIT 0",
            false,
        ),
        // More rows kept than there are groups: the top-N never fills, so it
        // offers no bound and every group passes.
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c DESC, k64 LIMIT 100000",
            false,
        ),
    ];
    check(&t, &cases);
}

/// Runs each `(query, applies)` with the bound on and off: the same rows,
/// and with it on the `TopN` receives under half the rows where it
/// applies, the same rows where it does not.
#[expect(
    clippy::expect_used,
    reason = "a test helper: a missing plan node fails the test with the plan"
)]
fn check(t: &super::tpch::Tpch, cases: &[(&str, bool)]) {
    // Small output batches (the query's batch size), so every driver reads
    // several and the bound of its first ones meets the later ones.
    super::BATCH_SIZE.set(Some(512));
    // Reset on every exit, a failed assertion included, so no later test on
    // this thread runs with the small batches.
    struct ResetBatchSize;
    impl Drop for ResetBatchSize {
        fn drop(&mut self) {
            super::BATCH_SIZE.set(None);
        }
    }
    let _reset = ResetBatchSize;
    // The worker's configuration (instantiation reads the key there).
    let mut off = krishiv_common::config::Config::new();
    off.set("krishiv.exec.agg.topNBound", "false").unwrap();
    let off = Arc::new(off);
    for &(q, applies) in cases {
        let (want, off_in) = run(&t
            .plan_sql(q)
            .unwrap()
            .with_worker(|w| w.with_config(Arc::clone(&off))));
        let plan = t.plan_sql(q).unwrap();
        if q.starts_with("SELECT 1 AS one") {
            // The literal is computed between the top-N and the aggregate.
            let text = plan.to_string();
            let project = text.find("Project [1 AS one").expect(&text);
            assert!(text.find("LocalTopN").expect(&text) < project, "{text}");
            assert!(
                project < text.find("HashAggregate keys=[s").expect(&text),
                "{text}"
            );
        }
        let (got, on_in) = run(&plan);
        assert_eq!(got, want, "{q}\n{plan}");
        assert_eq!(want.is_empty(), q.ends_with("LIMIT 0"), "{q}");
        if applies {
            assert!(on_in < off_in / 2, "{q}: {on_in} of {off_in}\n{plan}");
        } else {
            assert_eq!(on_in, off_in, "{q}\n{plan}");
        }
    }
}

#[test]
fn ties_on_the_first_key_are_tested_on_the_integer_group_keys_after_it() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 47;
    // Keys from a wide domain: almost every group has a count of 1, so the
    // first key ties nearly every group (q33's shape); the NULL key's group
    // is the largest.
    write(
        dir.path(),
        "t.parquet",
        &table(&mut rng, 40_000, 1 << 30, 5),
    );
    let sources = [("t", vec!["t.parquet".to_owned()])];
    let t = parquet_files(dir.path(), &sources, true, &rt);
    let cases = [
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c DESC, k64 LIMIT 10",
            true,
        ),
        (
            "SELECT k64, count(*) AS c FROM t GROUP BY k64 ORDER BY c DESC, k64 DESC LIMIT 10",
            true,
        ),
        // Ascending first key; an `OFFSET`.
        (
            "SELECT k32, count(*) AS c FROM t GROUP BY k32 ORDER BY c, k32 LIMIT 5 OFFSET 20",
            true,
        ),
        // Two tail keys, mixed directions, through a renaming projection.
        (
            "SELECT b, a, n FROM (SELECT k64 AS a, k32 AS b, count(*) AS n FROM t \
             GROUP BY k64, k32) ORDER BY n DESC, b DESC, a LIMIT 7",
            true,
        ),
        // q33's shape: the tail's last key is not a sort key's prefix end.
        (
            "SELECT k64, k32, count(*) AS c, sum(v) AS total FROM t GROUP BY k64, k32 \
             ORDER BY c DESC, k64, k32 LIMIT 10",
            true,
        ),
        // A string tail key: no tail, so the ties all pass (C5 alone).
        (
            "SELECT s, count(*) AS c FROM t GROUP BY s ORDER BY c DESC, s LIMIT 10",
            false,
        ),
        // A value as the second key: no tail.
        (
            "SELECT k64, count(*) AS c, min(k32) AS m FROM t GROUP BY k64 \
             ORDER BY c DESC, m, k64 LIMIT 10",
            false,
        ),
    ];
    check(&t, &cases);
}
