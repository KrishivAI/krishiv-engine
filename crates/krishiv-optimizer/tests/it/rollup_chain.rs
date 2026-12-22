// SPDX-License-Identifier: Apache-2.0
//! Grouping sets computed from their parent sets (`rollup_chain`, `krishiv.optimizer.rollupFromParent`,
//! perf lever F-C2): where it applies and where it refuses, that the output keeps its attributes,
//! that the rows never change and that the plan is a fixed point.

use krishiv_common::config::Config;
use krishiv_optimizer::{ColumnStats, Statistics, TableStats, optimize_with_udfs};
use krishiv_plan::analyzer::{MemoryCatalog, TableColumn};
use krishiv_plan::{Literal, LogicalPlan, Plan, PlanNode, ReadSource, Scan};
use krishiv_udf_sdk::UdfLibrary;

use crate::support::eval::{self, Db, V};
use crate::support::{self, Rng};

/// `r(a int, b int, c string, d int, w int)`, and `s` with the same columns.
const COLUMNS: &[(&str, &str)] = &[
    ("a", "int"),
    ("b", "int"),
    ("c", "string"),
    ("d", "int"),
    ("w", "int"),
];

fn catalog() -> MemoryCatalog {
    let columns: Vec<TableColumn> = COLUMNS
        .iter()
        .map(|(c, t)| TableColumn {
            name: (*c).to_owned(),
            data_type: krishiv_types::parse_data_type(t).unwrap(),
            nullable: true,
            char_varchar: None,
        })
        .collect();
    MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "r", columns.clone(), None)
        .with_table(&["default"], "s", columns, None)
}

/// A million rows of `r`, 100 distinct values per column, integers within `[-1000, 1000]`: four
/// keys are nearly unique together, two reduce the rows a hundredfold. `s` is the same with
/// 20,000 rows: four keys do not reduce it either, but its sets are small.
#[derive(Debug)]
struct Stats;

impl Statistics for Stats {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return None;
        };
        let rows = match name.last()?.as_str() {
            "r" => 1_000_000,
            "s" => 20_000,
            _ => return None,
        };
        let columns = scan.output.iter().map(|c| {
            let (min, max) = match c.name.as_str() {
                "c" => (None, None),
                _ => (Some(Literal::Integer(-1000)), Some(Literal::Integer(1000))),
            };
            let stats = ColumnStats {
                distinct: Some(100),
                nulls: Some(0),
                min,
                max,
                ..ColumnStats::default()
            };
            (c.name.clone(), stats)
        });
        Some(TableStats {
            rows,
            columns: columns.collect(),
        })
    }
}

fn config(on: bool) -> Config {
    config_with(on, true)
}

/// The rule `on` or off, and its per-set finalisation (F-C2b) `finalize` or off (F-C2's merge).
fn config_with(on: bool, finalize: bool) -> Config {
    let mut c = Config::new();
    c.set(
        "krishiv.optimizer.rollupFinalizePerSet",
        if finalize { "true" } else { "false" },
    )
    .unwrap();
    c.set("krishiv.sql.optimizer.shareCteInstances", "true")
        .unwrap();
    c.set(
        "krishiv.optimizer.rollupFromParent",
        if on { "true" } else { "false" },
    )
    .unwrap();
    c
}

/// Rows with NULL keys and arguments, and duplicate groups at every level.
fn db(seed: u64) -> Db {
    let mut r = Rng(seed | 1);
    let mut db = Db::default();
    let mut rows = Vec::new();
    for _ in 0..120 {
        let key = |r: &mut Rng, n: i64| match r.range(0, n) {
            0 => V::Null,
            k => V::int(k),
        };
        let a = key(&mut r, 3);
        let b = key(&mut r, 4);
        let c = V::Str(r.pick(&["x", "y"]).into());
        let d = key(&mut r, 3);
        let w = match r.range(0, 6) {
            0 => V::Null,
            n => V::int(n * 13 - 40),
        };
        rows.push(vec![a, b, c, d, w]);
    }
    let names: Vec<String> = COLUMNS.iter().map(|c| c.0.to_owned()).collect();
    db.tables
        .insert("s".to_owned(), (names.clone(), rows.clone()));
    db.tables.insert("r".to_owned(), (names, rows));
    db
}

fn fired(p: &Plan) -> bool {
    p.root().to_string().contains("__shared_rollup_")
}

/// Whether the plan finalises the sets' rows (F-C2b): no merge above the union.
fn finalised(p: &Plan) -> bool {
    p.root().to_string().contains("finalize(")
}

/// The first node other than a `Project` holding a `FinalizeState` (in a predicate, a sort
/// key, an aggregate item or a join condition), printed; a finalisation stands only in a
/// projection item.
fn finalize_outside_a_project(p: &LogicalPlan) -> Option<String> {
    let mut found = None;
    if !matches!(p.node, PlanNode::Project { .. }) {
        p.for_each_expr(&mut |e| {
            if found.is_none() && krishiv_plan::contains_finalize_state(e) {
                found = Some(p.to_string());
            }
        });
    }
    p.for_each_child(&mut |c| {
        if found.is_none() {
            found = finalize_outside_a_project(c);
        }
    });
    found
}

/// Optimizes `sql` with the rule on and off, checking the output's attributes, the fixed point,
/// and that both plans return the unoptimized plan's rows over small data.
fn run(sql: &str) -> (Plan, Plan) {
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let udfs = UdfLibrary::new();
    let on = optimize_with_udfs(&plan, &Stats, &udfs, &config(true)).unwrap();
    assert_eq!(
        on.root().resolved_output(),
        plan.root().resolved_output(),
        "{sql}: the output keeps its attributes\n{}",
        on.root()
    );
    if let Some(node) = finalize_outside_a_project(on.root()) {
        panic!("{sql}: a FinalizeState outside a projection item:\n{node}");
    }
    let again = optimize_with_udfs(&on, &Stats, &udfs, &config(true)).unwrap();
    assert!(
        again.structurally_eq(&on),
        "{sql}: a fixed point\n{}\nagain:\n{}",
        on.root(),
        again.root()
    );
    let off = optimize_with_udfs(&plan, &Stats, &udfs, &config(false)).unwrap();
    assert!(!fired(&off), "{sql}: switched off\n{}", off.root());
    // F-C2's merge above the union: the per-set finalisation switched off.
    let merge = optimize_with_udfs(&plan, &Stats, &udfs, &config_with(true, false)).unwrap();
    assert!(
        !finalised(&merge),
        "{sql}: finalisation off\n{}",
        merge.root()
    );
    for seed in [3, 11, 29, 41] {
        let db = db(seed);
        let want = eval::rows(&db, plan.root());
        assert_eq!(
            eval::rows(&db, on.root()),
            want,
            "{sql} (seed {seed})\n{}",
            on.root()
        );
        assert_eq!(eval::rows(&db, off.root()), want, "{sql} off (seed {seed})");
        assert_eq!(
            eval::rows(&db, merge.root()),
            want,
            "{sql} merged above (seed {seed})"
        );
    }
    // An empty table: a grouped aggregate yields no row, the grand total's set included.
    let mut empty = Db::default();
    for t in ["r", "s"] {
        empty.tables.insert(
            t.to_owned(),
            (COLUMNS.iter().map(|c| c.0.to_owned()).collect(), Vec::new()),
        );
    }
    let want = eval::rows(&empty, plan.root());
    assert_eq!(
        eval::rows(&empty, on.root()),
        want,
        "{sql} (empty)\n{}",
        on.root()
    );
    assert_eq!(
        eval::rows(&empty, merge.root()),
        want,
        "{sql} merged above (empty)"
    );
    (on, off)
}

fn assert_fires(sql: &str) -> Plan {
    let (on, _) = run(sql);
    assert!(fired(&on), "{sql}\n{}", on.root());
    assert!(
        !on.root().to_string().contains("Expand"),
        "{sql}\n{}",
        on.root()
    );
    on
}

/// The rule fires and finalises each set's rows: no aggregate above the union, every set merged.
fn assert_finalises(sql: &str) -> Plan {
    let on = assert_fires(sql);
    let text = on.root().to_string();
    assert!(finalised(&on), "{sql}\n{text}");
    assert!(
        !text
            .lines()
            .any(|l| l.contains("Aggregate [") && !l.contains("PartialAggregate")),
        "{sql}: no merge above\n{text}"
    );
    assert_eq!(
        text.matches("PartialAggregate[merged]").count(),
        text.matches("PartialAggregate").count(),
        "{sql}: every set merged\n{text}"
    );
    on
}

/// The rule fires and keeps F-C2's merge above the union.
#[expect(
    dead_code,
    reason = "kept for refusal cases SQL can reach; the hand-built ones are in the rule's unit tests"
)]
fn assert_merges(sql: &str) {
    let on = assert_fires(sql);
    let text = on.root().to_string();
    assert!(!finalised(&on), "{sql}\n{text}");
    assert!(!text.contains("[merged]"), "{sql}\n{text}");
}

fn assert_stays(sql: &str) {
    let (on, _) = run(sql);
    assert!(!fired(&on), "{sql}\n{}", on.root());
}

/// A `ROLLUP` of four nearly unique keys: each level reads the one above it, so the
/// partial aggregates nest, one per level below the finest.
#[test]
fn a_rollup_reads_each_level_from_the_one_above() {
    let sql = "SELECT a, b, c, d, sum(w), count(*), count(w), min(c), max(w), avg(w) FROM r \
               GROUP BY ROLLUP(a, b, c, d)";
    let on = assert_finalises(sql);
    let text = on.root().to_string();
    // Five sets: the finest is the pre-aggregate, three partial merges below it, and the grand
    // total a merged partial keyed by a constant (no row over empty input).
    assert_eq!(text.matches("PartialAggregate").count(), 5, "{text}");
    assert!(text.contains("__rollup_total"), "{text}");
    assert!(text.contains("Union"), "{text}");
    // F-C2's merge: the grand total reads the one-key level as it is (a keyless partial
    // aggregate would yield a row over empty input).
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let merge =
        optimize_with_udfs(&plan, &Stats, &UdfLibrary::new(), &config_with(true, false)).unwrap();
    let text = merge.root().to_string();
    assert_eq!(text.matches("PartialAggregate").count(), 4, "{text}");
}

/// `CUBE` with `grouping`, `grouping_id`, `HAVING` and `ORDER BY`: each set reads its smallest
/// computed superset.
#[test]
fn a_cube_keeps_its_grouping_ids() {
    assert_finalises(
        "SELECT a, b, c, d, grouping_id() AS g, grouping(a) AS ga, count(w) AS n, sum(w) AS t \
         FROM r GROUP BY CUBE(a, b, c, d) HAVING count(w) > 0 ORDER BY g, a, b, c, d",
    );
}

/// Equal sets and the grand total keep their own rows (the expansion numbers its sets).
#[test]
fn repeated_sets_and_the_grand_total_keep_their_rows() {
    assert_finalises(
        "SELECT a, b, c, d, sum(w) AS t FROM r \
         GROUP BY GROUPING SETS ((a, b, c, d), (a, b), (a, b), ()) ORDER BY a, b, t",
    );
}

/// Sets with no common finest set: the pre-aggregate's keys are their union.
#[test]
fn disjoint_sets_read_the_pre_aggregate() {
    assert_finalises(
        "SELECT a, b, c, d, count(*) AS n FROM r GROUP BY GROUPING SETS ((a, b), (c, d))",
    );
}

/// A grouping expression is a key of the pre-aggregate like a column.
#[test]
fn a_grouping_expression_is_a_key() {
    assert_finalises("SELECT a % 2 AS p, b, c, d, sum(w) FROM r GROUP BY ROLLUP(a % 2, b, c, d)");
}

/// Two keys reduce the input a hundredfold: the expansion of the pre-aggregate's groups is
/// already small, and the plan keeps it.
#[test]
fn a_reducing_finest_set_keeps_the_expansion() {
    assert_stays("SELECT a, b, sum(w) FROM r GROUP BY ROLLUP(a, b)");
}

/// The multi-distinct rewrite is an expansion too; its regular call merges below it and each
/// distinct argument's projection reads the states merged by it.
#[test]
fn the_multi_distinct_rewrite_keeps_its_rows() {
    run("SELECT count(DISTINCT a), count(DISTINCT b), count(DISTINCT c), max(w) FROM r");
}

/// Four keys over 20,000 rows do not reduce, but the sets would merge too few states to repay
/// the chain's pipelines (TPC-DS q05, q77, q80 at SF1): the plan keeps the expansion.
#[test]
fn a_small_parent_keeps_the_expansion() {
    assert_stays("SELECT a, b, c, d, sum(w) FROM s GROUP BY ROLLUP(a, b, c, d)");
    assert_fires("SELECT a, b, c, d, sum(w) FROM r GROUP BY ROLLUP(a, b, c, d)");
}

/// One plain `GROUP BY` has no expansion.
#[test]
fn a_plain_group_by_is_left_alone() {
    assert_stays("SELECT a, b, c, d, sum(w) FROM r GROUP BY a, b, c, d");
}

/// A rollup inside a `WITH` read twice: `ShareCte` keeps the definition, so the root is its
/// `WITH`, and the rule's definitions join it (first, as the shared one may read them).
#[test]
fn a_shared_cte_root_takes_the_rollup_definitions() {
    let on = assert_fires(
        "WITH g AS (SELECT a, b, c, d, sum(w) AS t FROM r GROUP BY ROLLUP(a, b, c, d)) \
         SELECT * FROM g UNION ALL SELECT * FROM g",
    );
    let text = on.root().to_string();
    assert_eq!(text.matches("WithCte").count(), 1, "{text}");
    let rollup = text.find("__shared_rollup_");
    let shared = text.find("__shared_0");
    assert!(rollup.is_some() && shared.is_some(), "{text}");
    assert!(rollup < shared, "the rule's definitions come first: {text}");
}

/// An expression over the merged states, in the aggregate and in a projection above it.
#[test]
fn expressions_over_the_merges_keep_their_rows() {
    assert_fires("SELECT a, b, c, d, sum(w) + count(w) AS t FROM r GROUP BY ROLLUP(a, b, c, d)");
    assert_fires(
        "SELECT a, b, c, d, t + 1 FROM (SELECT a, b, c, d, sum(w) AS t, count(*) AS n FROM r \
         GROUP BY ROLLUP(a, b, c, d))",
    );
}

/// Operators over a finalised alias: the second optimizer pass (CSE, prune, pushdown,
/// project inlining) must not move a predicate, a sort key, an outer aggregate or a join key
/// below the `FinalizeState` that computes it. Each runs against the unoptimized rows.
#[test]
fn a_filter_on_a_finalised_alias_stays_above() {
    assert_finalises(
        "SELECT a, b, c, d, sum(w) AS s FROM r GROUP BY ROLLUP(a, b, c, d) HAVING sum(w) > 10",
    );
    assert_finalises(
        "SELECT * FROM (SELECT a, b, c, d, sum(w) AS s FROM r GROUP BY ROLLUP(a, b, c, d)) \
         WHERE s > 10",
    );
}

#[test]
fn an_outer_aggregate_reads_the_finalised_rows() {
    run(
        "SELECT a, sum(s), count(*) FROM (SELECT a, b, c, d, sum(w) AS s FROM r \
         GROUP BY ROLLUP(a, b, c, d)) GROUP BY a",
    );
}

#[test]
fn a_sort_on_a_finalised_alias_keeps_its_order() {
    assert_finalises(
        "SELECT a, b, c, d, sum(w) AS s FROM r GROUP BY ROLLUP(a, b, c, d) \
         ORDER BY s DESC, a, b, c, d LIMIT 7",
    );
}

#[test]
fn a_self_join_on_a_finalised_alias_keeps_its_rows() {
    run(
        "WITH g AS (SELECT a, b, c, d, sum(w) AS s FROM r GROUP BY ROLLUP(a, b, c, d)) \
         SELECT x.a, x.b, y.c, x.s FROM g x JOIN g y ON x.s = y.s AND x.a = y.a",
    );
}
