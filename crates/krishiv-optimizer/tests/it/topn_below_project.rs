// SPDX-License-Identifier: Apache-2.0
//! `TopNBelowProject`: a small top-N over a view's computed columns runs below the projection that
//! computes them (ClickBench q23, q24, q26). Where it applies and where it refuses, that the
//! outputs keep their attributes, that the rows never change and that the plan is a fixed point.

use krishiv_common::config::Config;
use krishiv_optimizer::{
    ColumnStats, Statistics, TableStats, optimize_traced_with_udfs, optimize_with_udfs,
};
use krishiv_plan::analyzer::{MemoryCatalog, TableColumn};
use krishiv_plan::{Literal, Plan, ReadSource, Scan};
use krishiv_udf_sdk::UdfLibrary;

use crate::support::eval::{self, Db, V};
use crate::support::{self, Rng};

/// ClickBench's `hits` in small: `t` and `u` are seconds, `d` days, `sm` a narrow integer, `v`
/// breaks every tie.
const COLUMNS: &[(&str, &str)] = &[
    ("t", "bigint"),
    ("u", "bigint"),
    ("d", "int"),
    ("sm", "smallint"),
    ("s", "string"),
    ("v", "bigint"),
];

/// The view of the benchmark entry over `h`.
const VIEW: &str = "(SELECT timestamp_seconds(t) AS t, timestamp_seconds(u) AS u, \
                    date_from_unix_date(d) AS d, sm, s, v FROM h)";

fn catalog() -> MemoryCatalog {
    let columns = COLUMNS
        .iter()
        .map(|(c, t)| TableColumn {
            name: (*c).to_owned(),
            data_type: krishiv_types::parse_data_type(t).unwrap(),
            nullable: true,
            char_varchar: None,
        })
        .collect();
    MemoryCatalog::new("spark_catalog").with_table(&["default"], "h", columns, None)
}

/// The range of `t` and `u` the table's footers give (`None`: not known).
#[derive(Debug, Clone, Copy)]
struct Stats(Option<(i64, i64)>);

/// The footer range of ClickBench's `EventTime`.
const FOOTER: Stats = Stats(Some((1_372_708_800, 1_375_315_199)));

/// The largest number of seconds whose microseconds fit a `bigint`.
const MAX_SECONDS: i64 = i64::MAX / 1_000_000;

impl Statistics for Stats {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let ReadSource::Table { .. } = &scan.source else {
            return None;
        };
        let columns = scan.output.iter().map(|c| {
            let range = self.0.filter(|_| matches!(c.name.as_str(), "t" | "u"));
            let stats = ColumnStats {
                distinct: Some(1_000),
                nulls: Some(0),
                min: range.map(|(lo, _)| Literal::Long(lo)),
                max: range.map(|(_, hi)| Literal::Long(hi)),
                ..ColumnStats::default()
            };
            (c.name.clone(), stats)
        });
        Some(TableStats {
            rows: 1_000_000,
            columns: columns.collect(),
        })
    }
}

fn config(ansi: bool, more: &[(&str, &str)]) -> Config {
    let mut c = Config::new();
    c.set(
        "krishiv.sql.ansi.enabled",
        if ansi { "true" } else { "false" },
    )
    .unwrap();
    for (k, v) in more {
        c.set(k, v).unwrap();
    }
    c
}

/// Rows with NULLs and duplicates in every sort key.
fn db(seed: u64) -> Db {
    let mut r = Rng(seed | 1);
    let mut db = Db::default();
    let mut rows = Vec::new();
    for i in 0..60 {
        let mut key = |base: i64| match r.range(0, 8) {
            0 => V::Null,
            n => V::int(base + n),
        };
        let (t, u, d, sm) = (key(1_372_708_800), key(1_372_708_800), key(15_887), key(-4));
        let s = match r.range(0, 5) {
            0 => V::Null,
            _ => V::Str(r.pick(&["a", "b", "google"]).into()),
        };
        rows.push(vec![t, u, d, sm, s, V::int(i)]);
    }
    let names = COLUMNS.iter().map(|(c, _)| (*c).to_owned()).collect();
    db.tables.insert("h".to_owned(), (names, rows));
    db
}

struct Run {
    plan: Plan,
    on: Plan,
    /// Whether the rule changed the plan.
    moved: bool,
}

/// Optimizes `sql` with the rule on and off, and checks what holds of every plan: the output's
/// attributes, the fixed point, the rows, and that a refusal leaves the plan as without the rule.
fn run_over(sql: &str, stats: Stats, config: &Config) -> Run {
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let udfs = UdfLibrary::new();
    let (on, steps) = optimize_traced_with_udfs(&plan, &stats, &udfs, config).unwrap();
    assert_eq!(
        on.root().resolved_output(),
        plan.root().resolved_output(),
        "{sql}: the output's attributes"
    );
    let again = optimize_with_udfs(&on, &stats, &udfs, config).unwrap();
    assert!(
        again.structurally_eq(&on),
        "{sql}: a fixed point\n{}\nagain:\n{}",
        on.root(),
        again.root()
    );
    let mut off_config = config.clone();
    off_config
        .set("krishiv.optimizer.topNBelowProject", "false")
        .unwrap();
    let off = optimize_with_udfs(&plan, &stats, &udfs, &off_config).unwrap();
    for seed in [3, 11, 29] {
        let db = db(seed);
        let want = eval::rows(&db, plan.root());
        assert_eq!(eval::rows(&db, on.root()), want, "{sql} (seed {seed})");
        assert_eq!(eval::rows(&db, off.root()), want, "{sql} off (seed {seed})");
    }
    let moved = steps.iter().any(|s| s.rule == "TopNBelowProject");
    assert_eq!(
        moved,
        !off.structurally_eq(&on),
        "{sql}: moved is {moved}\n{}\noff:\n{}",
        on.root(),
        off.root()
    );
    Run { plan, on, moved }
}

fn run(sql: &str) -> Run {
    run_over(sql, FOOTER, &config(true, &[]))
}

fn assert_moves(sql: &str) {
    let r = run(sql);
    assert!(r.moved, "{sql}\n{}", r.on.root());
}

fn assert_stays(sql: &str) {
    let r = run(sql);
    assert!(!r.moved, "{sql}\n{}", r.on.root());
}

/// ClickBench q23: every column of the view, the ten first by its computed time.
#[test]
fn q23_sorts_by_the_raw_column_below_the_view() {
    let r = run(&format!(
        "SELECT * FROM {VIEW} WHERE s LIKE '%google%' ORDER BY t, v LIMIT 10"
    ));
    assert!(r.moved, "{}", r.on.root());
    insta::assert_snapshot!("q23", format!("{}\n{}", r.plan.root(), r.on.root()));
}

/// ClickBench q24 and q26: the time orders the rows and is not in the output.
#[test]
fn a_computed_key_that_is_not_in_the_output_moves() {
    assert_moves(&format!(
        "SELECT s FROM {VIEW} WHERE s <> '' ORDER BY t, v LIMIT 10"
    ));
    assert_moves(&format!(
        "SELECT s FROM {VIEW} WHERE s <> '' ORDER BY t, s, v LIMIT 10"
    ));
}

/// Both directions, both placements of nulls, and each function the key may be.
#[test]
fn every_order_over_an_increasing_key_moves() {
    for key in ["t", "d", "u", "CAST(sm AS bigint)", "CAST(sm AS int)"] {
        for order in [
            "ASC NULLS FIRST",
            "ASC NULLS LAST",
            "DESC NULLS FIRST",
            "DESC NULLS LAST",
        ] {
            assert_moves(&format!(
                "SELECT * FROM (SELECT {key} AS k, t, s, v FROM {VIEW}) \
                 ORDER BY k {order}, v LIMIT 7"
            ));
        }
    }
}

/// A computed column read twice keeps two projections apart; the top-N moves below both.
#[test]
fn a_computed_column_read_twice_moves_below_both_projections() {
    let r = run(&format!(
        "SELECT t AS k, t, s, v FROM {VIEW} ORDER BY k DESC, v LIMIT 7"
    ));
    let plan = r.on.root().to_string();
    assert!(r.moved, "{plan}");
    let sort = plan.find("Sort").unwrap();
    assert_eq!(plan.matches("Project").count(), 2, "{plan}");
    assert!(plan.rfind("Project").unwrap() < sort, "{plan}");
}

/// A key that does not keep the column's order, or not one column's, stays.
#[test]
fn a_key_that_is_not_increasing_stays() {
    for key in [
        "upper(s)",
        "coalesce(sm, 0S)",
        "sm IS NULL",
        "s = 'a'",
        // Narrowing wraps or raises; a string orders by its digits; a double is not proven.
        "CAST(t AS int)",
        "CAST(d AS string)",
        "CAST(sm AS double)",
        // Increasing in a value that is not increasing in the column.
        "date_from_unix_date(coalesce(d, 0))",
    ] {
        let sql = format!(
            "SELECT k, d, v FROM (SELECT {key} AS k, date_from_unix_date(d) AS d, v FROM h) \
             ORDER BY k, v LIMIT 5"
        );
        for ansi in [true, false] {
            let r = run_over(&sql, FOOTER, &config(ansi, &[]));
            assert!(!r.moved, "{sql} (ansi {ansi})\n{}", r.on.root());
        }
    }
}

/// An increasing projection over one that is not: the lower one decides.
#[test]
fn a_lower_projection_that_is_not_increasing_stays() {
    // `n` is read twice, which keeps the two projections apart.
    let sql = "SELECT date_from_unix_date(n) AS k, n, v \
               FROM (SELECT coalesce(d, 0) AS n, v FROM h) ORDER BY k, v LIMIT 5";
    for ansi in [true, false] {
        let r = run_over(sql, FOOTER, &config(ansi, &[]));
        assert!(!r.moved, "ansi {ansi}\n{}", r.on.root());
    }
}

/// `timestamp_seconds` of a `bigint` overflows, so it needs the column's range.
#[test]
fn seconds_that_may_overflow_stay() {
    let sql = format!("SELECT * FROM {VIEW} ORDER BY t, v LIMIT 10");
    let on = config(true, &[]);
    for (range, moves) in [
        (Some((-MAX_SECONDS, MAX_SECONDS)), true),
        (Some((0, MAX_SECONDS + 1)), false),
        (Some((-MAX_SECONDS - 1, 0)), false),
        (None, false),
    ] {
        let r = run_over(&sql, Stats(range), &on);
        assert_eq!(r.moved, moves, "{range:?}\n{}", r.on.root());
    }
    // An overflow is an error without ANSI too.
    let r = run_over(&sql, Stats(None), &config(false, &[]));
    assert!(!r.moved, "{}", r.on.root());
}

/// Another item that may raise keeps the whole projection where it is.
#[test]
fn an_item_that_may_raise_stays_under_ansi() {
    let sql = "SELECT * FROM (SELECT date_from_unix_date(d) AS d, v + 1 AS w, v FROM h) \
               ORDER BY d, v LIMIT 5";
    assert_stays(sql);
    let r = run_over(sql, FOOTER, &config(false, &[]));
    assert!(r.moved, "{}", r.on.root());
}

/// Past the late fetch's row limit, with that limit at zero, and with the rule switched off.
#[test]
fn only_a_small_top_n_moves() {
    let sql = |n: u32| format!("SELECT * FROM {VIEW} ORDER BY t, v LIMIT {n}");
    assert_moves(&sql(50));
    assert_stays(&sql(51));
    let max = |n: &str, limit: u32| {
        let c = config(true, &[("krishiv.exec.lateFetch.maxRows", n)]);
        run_over(&sql(limit), FOOTER, &c).moved
    };
    assert!(max("51", 51));
    assert!(!max("0", 1));
    let c = config(true, &[("krishiv.optimizer.topNBelowProject", "false")]);
    assert!(!run_over(&sql(10), FOOTER, &c).moved);
}

/// The rows an offset skips are sorted for too: they count against the row limit.
#[test]
fn a_limit_over_an_offset_moves() {
    let sql = |l: u32, o: u32| format!("SELECT * FROM {VIEW} ORDER BY t, v LIMIT {l} OFFSET {o}");
    assert_moves(&sql(4, 3));
    assert_moves(&sql(47, 3));
    assert_stays(&sql(48, 3));
    assert_stays(&sql(1, 50));
    // An offset alone bounds nothing.
    assert_stays(&format!("SELECT * FROM {VIEW} ORDER BY t, v OFFSET 3"));
}

/// Plans of another shape: nothing computed, no limit, an aggregate under the sort.
#[test]
fn other_shapes_stay() {
    for sql in [
        "SELECT * FROM h ORDER BY t, v LIMIT 5".to_owned(),
        "SELECT s, v FROM h ORDER BY t, v LIMIT 5".to_owned(),
        format!("SELECT * FROM {VIEW} ORDER BY t, v"),
        "SELECT date_from_unix_date(d) AS d, c FROM \
         (SELECT d, count(*) AS c FROM h GROUP BY d) ORDER BY d LIMIT 5"
            .to_owned(),
    ] {
        assert_stays(&sql);
    }
}
