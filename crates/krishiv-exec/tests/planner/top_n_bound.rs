// SPDX-License-Identifier: Apache-2.0
//! The top-N bound on an aggregate's output (`krishiv.exec.agg.topNBound`):
//! an `ORDER BY … LIMIT` whose first key is a 64-bit integer value of the
//! grouped aggregate below hands it the first key of the last row it keeps,
//! and the aggregate drops the groups that are strictly worse before it
//! decodes their keys. Results never change; where it applies the `TopN`
//! receives fewer rows, and a first key that is a group key, a computed
//! projection or a value of another type leaves the aggregate's output
//! whole.

use std::sync::Arc;

use krishiv_memory::{MemoryConfig, TreePool};

use super::Runnable;
use super::runtime_filters::{table, write};
use super::tpch::{parquet_files, rows};

/// The rows in output order and the rows the plan's `TopN` operators
/// received.
///
/// On an executor of four compute threads, so four drivers on any machine.
/// Each driver passes its first output batches before its own top-N fills
/// and offers a bound, so the rows the `TopN`s receive grow with the driver
/// count: on 24 cores the ascending count case received 14,175 of 24,669.
fn run(plan: &Runnable) -> (Vec<String>, u64) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(1 << 30),
        ..MemoryConfig::default()
    });
    let executor = krishiv_exec::ExecutorConfig {
        compute_threads: 4,
        blocking_threads: 4,
        ..krishiv_exec::ExecutorConfig::default()
    };
    let (out, query) = super::run_on(plan, &root, &executor);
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
    for (q, applies) in cases {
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
