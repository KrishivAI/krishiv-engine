// SPDX-License-Identifier: Apache-2.0
//! Sort aggregation candidates (`krishiv.exec.agg.sortedRuns`, design
//! `P3-sortagg-morsel-runs.md` §1): the planner marks an aggregate whose one
//! integer key is a plain scan column reached through filters and column-only
//! projections; nothing else, and nothing while the flag is off or
//! `krishiv.deterministicOrder` is on. The mark changes no result.

use krishiv_exec::physical::PhysNode;

use super::runtime_filters::{configured, table, write};
use super::tpch::{Tpch, parquet_files, rows};

/// The `sorted_key` of every aggregate in `node`.
fn sorted_keys(node: &PhysNode, out: &mut Vec<Option<usize>>) {
    if let PhysNode::Aggregate { aggregate, .. } = node {
        out.push(aggregate.sorted_key);
    }
    for c in node.children() {
        sorted_keys(c, out);
    }
}

/// Whether `q` plans a candidate under `mode`, checked against its EXPLAIN.
fn candidate(t: &mut Tpch, mode: &[(&str, &str)], q: &str) -> bool {
    configured(t, mode);
    let plan = t.plan_sql(q).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut keys = Vec::new();
    for root in plan.roots() {
        sorted_keys(root, &mut keys);
    }
    let marked = keys.iter().any(Option::is_some);
    assert_eq!(
        plan.to_string().contains("sorted runs candidate: "),
        marked,
        "{q}\n{plan}"
    );
    marked
}

const ON: &[(&str, &str)] = &[("krishiv.exec.agg.sortedRuns", "true")];
const OFF: &[(&str, &str)] = &[("krishiv.exec.agg.sortedRuns", "false")];

#[test]
fn only_a_plain_integer_scan_key_is_a_candidate() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 7;
    write(dir.path(), "t.parquet", &table(&mut rng, 4_000, 500, 5));
    let sources = [("t", vec!["t.parquet".to_owned()])];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let cases = [
        ("SELECT k64, sum(v) FROM t GROUP BY k64", true),
        ("SELECT k32, count(*), max(x) FROM t GROUP BY k32", true),
        ("SELECT k64, sum(v) FROM t WHERE v > 3 GROUP BY k64", true),
        // Renamed by a column-only projection.
        (
            "SELECT kk, sum(v) FROM (SELECT k64 AS kk, v FROM t) GROUP BY kk",
            true,
        ),
        // Not an integer.
        ("SELECT d51, sum(v) FROM t GROUP BY d51", false),
        ("SELECT s, sum(v) FROM t GROUP BY s", false),
        // Two keys, a computed key, a distinct call, no key.
        ("SELECT k64, k32, sum(v) FROM t GROUP BY k64, k32", false),
        ("SELECT k64 + 1, sum(v) FROM t GROUP BY k64 + 1", false),
        ("SELECT k64, count(DISTINCT v) FROM t GROUP BY k64", false),
        ("SELECT sum(v) FROM t", false),
        // Its copies are reserved on the hash path only.
        (
            "SELECT k64, count_min_sketch(v, 0.5d, 0.5d, 1) FROM t GROUP BY k64",
            false,
        ),
        // A fan-in below.
        (
            "SELECT k64, sum(v) FROM (SELECT k64, v FROM t UNION ALL SELECT k64, v FROM t) \
             GROUP BY k64",
            false,
        ),
    ];
    for (q, want) in cases {
        assert_eq!(candidate(&mut t, ON, q), want, "{q}");
        assert_eq!(candidate(&mut t, &[], q), want, "default (on): {q}");
        assert!(!candidate(&mut t, OFF, q), "flag off: {q}");
        let pinned = [
            ("krishiv.exec.agg.sortedRuns", "true"),
            ("krishiv.deterministicOrder", "true"),
        ];
        assert!(!candidate(&mut t, &pinned, q), "deterministicOrder: {q}");
    }
}

#[test]
fn a_candidate_returns_the_hash_plan_s_rows() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 11;
    write(dir.path(), "t.parquet", &table(&mut rng, 4_000, 500, 5));
    let sources = [("t", vec!["t.parquet".to_owned()])];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let q = "SELECT k64, sum(v), count(*), min(x) FROM t WHERE v % 3 <> 0 GROUP BY k64";
    let result = |t: &mut Tpch, mode: &[(&str, &str)]| {
        configured(t, mode);
        let plan = t.plan_sql(q).unwrap();
        let (out, _) = super::runtime_filters::run(&plan);
        let mut r = rows(&out);
        r.sort_unstable();
        r
    };
    assert!(candidate(&mut t, ON, q));
    assert_eq!(result(&mut t, ON), result(&mut t, OFF));
}

/// A file `t` of `(k, v)` with keys `0..keys`, each `per` times, in row
/// groups of 64 rows; `shuffle` reverses each row group's rows (ranges stay
/// disjoint, rows are out of order inside).
fn sorted_file(dir: &std::path::Path, name: &str, keys: std::ops::Range<i64>, shuffle: bool) {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let mut k: Vec<i64> = keys.flat_map(|k| [k, k, k]).collect();
    if shuffle {
        k.chunks_mut(64).for_each(<[i64]>::reverse);
    }
    let v: Vec<i64> = k.iter().map(|k| k % 11 - 3).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(v))],
    )
    .unwrap();
    write(dir, name, &batch);
}

/// The rows (sorted) and the aggregate's `sorted_*` counters of `q`.
fn run_counted(
    t: &mut Tpch,
    mode: &[(&str, &str)],
    q: &str,
) -> (Vec<String>, Vec<(String, String)>) {
    use krishiv_memory::{MemoryConfig, TreePool};
    configured(t, mode);
    let plan = t.plan_sql(q).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let (out, query) = super::run_in(&plan, &root);
    let mut r = rows(&out.unwrap_or_else(|e| panic!("{e}\n{plan}")));
    r.sort_unstable();
    let mut counters = Vec::new();
    for entry in query.metrics().operators.values() {
        for (name, v) in &entry.extra {
            if name.starts_with("sorted_") {
                counters.push((name.to_string(), format!("{v:?}")));
            }
        }
    }
    counters.sort();
    (r, counters)
}

fn counter(c: &[(String, String)], name: &str) -> String {
    c.iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

#[test]
fn sorted_files_aggregate_by_runs_with_the_hash_plan_s_rows() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    sorted_file(dir.path(), "a.parquet", 0..2_000, false);
    sorted_file(dir.path(), "b.parquet", 2_000..3_000, false);
    sorted_file(dir.path(), "shuffled.parquet", 0..2_000, true);
    sorted_file(dir.path(), "c.parquet", 1_000..1_500, false);
    let sources = [
        ("t", vec!["b.parquet".to_owned(), "a.parquet".to_owned()]),
        ("s", vec!["shuffled.parquet".to_owned()]),
        ("o", vec!["a.parquet".to_owned(), "c.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let cases = [
        // Sorted row groups: most keys commit as runs.
        (
            "SELECT k, sum(v), count(*), max(v) FROM t GROUP BY k",
            "on",
            true,
        ),
        // A filter dropping whole row groups and rows inside others.
        (
            "SELECT k, sum(v) FROM t WHERE (k < 300 OR k > 900) AND v <> 2 GROUP BY k",
            "on",
            true,
        ),
        // A computed aggregate argument (TPC-H q15's shape).
        ("SELECT k, sum(v * (1 - v)) FROM t GROUP BY k", "on", true),
        // A HAVING over the runs' values (the output filter).
        (
            "SELECT k, sum(v) FROM t GROUP BY k HAVING sum(v) > 18",
            "on",
            true,
        ),
        // Disjoint ranges, rows out of order: every morsel falls back.
        ("SELECT k, sum(v) FROM s GROUP BY k", "on", false),
        // Two files whose ranges interleave: no proof.
        (
            "SELECT k, sum(v) FROM o GROUP BY k",
            "Text(\"ranges overlap\")",
            false,
        ),
    ];
    for (q, bounds, commits) in cases {
        let (on, c) = run_counted(&mut t, ON, q);
        let (off, _) = run_counted(&mut t, OFF, q);
        assert_eq!(on, off, "{q}");
        let want = if bounds == "on" {
            "Text(\"on\")".to_owned()
        } else {
            bounds.to_owned()
        };
        assert_eq!(counter(&c, "sorted_bounds"), want, "{q}: {c:?}");
        let committed = counter(&c, "sorted_runs_committed");
        assert_eq!(committed != "Count(0)", commits, "{q}: {c:?}");
        if q.contains("FROM s ") {
            assert_ne!(counter(&c, "sorted_fallback_morsels"), "Count(0)", "{c:?}");
        }
    }
}
