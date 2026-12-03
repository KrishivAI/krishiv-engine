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
        // A fan-in below.
        (
            "SELECT k64, sum(v) FROM (SELECT k64, v FROM t UNION ALL SELECT k64, v FROM t) \
             GROUP BY k64",
            false,
        ),
    ];
    for (q, want) in cases {
        assert_eq!(candidate(&mut t, ON, q), want, "{q}");
        assert!(!candidate(&mut t, &[], q), "flag off: {q}");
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
    assert_eq!(result(&mut t, ON), result(&mut t, &[]));
}
