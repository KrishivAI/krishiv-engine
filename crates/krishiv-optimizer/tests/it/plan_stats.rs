// SPDX-License-Identifier: Apache-2.0
//! Statistics propagation (`PlanStats`): what each operator leaves known
//! about its columns. One test per rule, over a table whose statistics are
//! chosen so the expected numbers can be worked by hand.
//!
//! `t(a, b, s, x, d)` has 1,000 rows. `a` is an int in `0..=99` with 100
//! distinct values and 10% nulls; `b` an int in `1..=10`; `x` a bigint in
//! `0..=499`. `u(k, v)` has 200 rows, `k` in `50..=149` with 40 distinct
//! values; `w(wk, wv)` has 20 rows, `wk` in `50..=149`; `g(ga)` has no
//! statistics.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use krishiv_optimizer::{
    AttrStats, ColumnStats, PlanStats, StatSource, Statistics, TableStats, estimated_rows,
    optimize_with, optimize_with_options,
};
use krishiv_plan::analyzer::testing::block_on;
use krishiv_plan::analyzer::{
    AnalysisContext, Analyzer as _, DefaultAnalyzer, MemoryCatalog, TableColumn,
};
use krishiv_plan::{
    AttrId, ExprNode, Literal, LogicalPlan, Plan, PlanNode, ReadSource, Scan, SourceId,
};
use krishiv_types::{DataType, DecimalType};

use crate::support;

fn column(name: &str, t: DataType) -> TableColumn {
    TableColumn {
        name: name.to_owned(),
        data_type: t,
        nullable: true,
        char_varchar: None,
    }
}

fn ctx() -> AnalysisContext {
    let t = vec![
        column("a", DataType::Integer),
        column("b", DataType::Integer),
        column("s", DataType::String),
        column("x", DataType::Long),
        column("d", DataType::Date),
        column("n", DataType::Decimal(DecimalType::try_new(10, 2).unwrap())),
    ];
    let catalog = MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "t", t, None)
        .with_table(
            &["default"],
            "u",
            vec![
                column("k", DataType::Integer),
                column("v", DataType::Integer),
            ],
            None,
        )
        .with_table(
            &["default"],
            "w",
            vec![
                column("wk", DataType::Integer),
                column("wv", DataType::Integer),
            ],
            None,
        )
        .with_table(
            &["default"],
            "g",
            vec![column("ga", DataType::Integer)],
            None,
        )
        .with_table(
            &["default"],
            "g2",
            vec![column("gb", DataType::Integer)],
            None,
        );
    support::ctx_over(catalog)
}

fn col(distinct: u64, nulls: u64, min: i32, max: i32) -> ColumnStats {
    ColumnStats {
        distinct: Some(distinct),
        nulls: Some(nulls),
        min: Some(Literal::Integer(min)),
        max: Some(Literal::Integer(max)),
        ..ColumnStats::default()
    }
}

/// Statistics by table name.
#[derive(Debug)]
struct Fixture(HashMap<String, TableStats>);

impl Statistics for Fixture {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return None;
        };
        self.0.get(name.last()?).cloned()
    }
}

fn fixture() -> Fixture {
    let t = TableStats {
        rows: 1000,
        columns: HashMap::from([
            ("a".to_owned(), col(100, 100, 0, 99)),
            ("b".to_owned(), col(10, 0, 1, 10)),
            (
                "s".to_owned(),
                ColumnStats {
                    distinct: Some(50),
                    nulls: Some(0),
                    avg_width: Some(12.5),
                    ..ColumnStats::default()
                },
            ),
            (
                "x".to_owned(),
                ColumnStats {
                    distinct: Some(500),
                    nulls: Some(0),
                    min: Some(Literal::Long(0)),
                    max: Some(Literal::Long(499)),
                    ..ColumnStats::default()
                },
            ),
            (
                "d".to_owned(),
                ColumnStats {
                    distinct: Some(1000),
                    nulls: Some(0),
                    min: Some(Literal::Date(18_000)),
                    max: Some(Literal::Date(19_000)),
                    ..ColumnStats::default()
                },
            ),
        ]),
    };
    let u = TableStats {
        rows: 200,
        columns: HashMap::from([
            (
                "k".to_owned(),
                ColumnStats {
                    source: StatSource::IntegralRange,
                    ..col(40, 20, 50, 149)
                },
            ),
            ("v".to_owned(), col(20, 0, 0, 19)),
        ]),
    };
    let w = TableStats {
        rows: 20,
        columns: HashMap::from([
            ("wk".to_owned(), col(20, 0, 50, 149)),
            ("wv".to_owned(), col(20, 0, 0, 19)),
        ]),
    };
    Fixture(HashMap::from([
        ("t".to_owned(), t),
        ("u".to_owned(), u),
        ("w".to_owned(), w),
    ]))
}

fn resolve(sql: &str) -> Plan {
    support::resolve(sql, &ctx())
}

/// The first relation of `plan` (parents first) that `is` accepts.
fn find(plan: &Arc<LogicalPlan>, is: impl Fn(&LogicalPlan) -> bool) -> Arc<LogicalPlan> {
    let mut stack = vec![Arc::clone(plan)];
    while let Some(p) = stack.pop() {
        if is(&p) {
            return p;
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        stack.extend(children.into_iter().rev());
    }
    panic!("no such relation in\n{plan}");
}

fn attr(node: &LogicalPlan, name: &str) -> AttrId {
    node.resolved_output()
        .unwrap()
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("no column {name} in\n{node}"))
        .id
}

fn close(got: f64, want: f64, what: &str) {
    assert!(
        (got - want).abs() <= 1e-6 * want.abs().max(1.0),
        "{what}: {got} vs {want}"
    );
}

/// The estimate of a relation of `sql`'s plan, and the relation.
struct Estimated {
    stats: PlanStats,
    node: Arc<LogicalPlan>,
}

impl Estimated {
    fn of(sql: &str, is: impl Fn(&LogicalPlan) -> bool) -> Self {
        let plan = resolve(sql);
        let stats = PlanStats::compute(plan.root(), &fixture());
        let node = find(plan.root(), is);
        Self { stats, node }
    }

    fn rows(&self) -> f64 {
        self.stats.get(&self.node).unwrap().rows
    }

    fn col(&self, name: &str) -> AttrStats {
        let id = attr(&self.node, name);
        self.stats.get(&self.node).unwrap().cols[&id].clone()
    }
}

fn filter(sql: &str) -> Estimated {
    Estimated::of(sql, |p| matches!(p.node, PlanNode::Filter { .. }))
}

fn join(sql: &str) -> Estimated {
    Estimated::of(sql, |p| matches!(p.node, PlanNode::Join { .. }))
}

#[test]
fn a_value_width_is_kept_through_filters_and_joins() {
    let f = filter("SELECT s FROM t WHERE a < 50");
    assert_eq!(f.col("s").avg_width, Some(12.5));
    assert_eq!(f.col("a").avg_width, None);
    let j = join("SELECT s, v FROM t JOIN u ON t.a = u.k");
    assert_eq!(j.col("s").avg_width, Some(12.5));
}

#[test]
fn a_filter_narrows_the_range_and_a_later_predicate_reads_it() {
    let e = filter("SELECT a, b FROM t WHERE a > 49");
    close(e.rows(), 1000.0 * 50.0 / 99.0, "rows");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(49.0), Some(99.0)));
    // `a < 60` reads `[49, 99]`: 11 of its 50 values, not 60 of 99.
    let e = filter("SELECT a FROM t WHERE a > 49 AND a < 60");
    close(e.rows(), 1000.0 * 50.0 / 99.0 * 11.0 / 50.0, "conjunction");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(49.0), Some(60.0)));
    // Across two filters, through the projection between them.
    let e = Estimated::of(
        "SELECT * FROM (SELECT a FROM t WHERE a > 49) q WHERE a < 60",
        |p| matches!(&p.node, PlanNode::Filter { input, .. } if !matches!(input.node, PlanNode::Scan(_))),
    );
    close(
        e.rows(),
        1000.0 * 50.0 / 99.0 * 11.0 / 50.0,
        "stacked filters",
    );
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(49.0), Some(60.0)));
    // A range predicate with no literal bound narrows nothing it cannot.
    let e = filter("SELECT a FROM t WHERE a > b");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
    assert_eq!(a.null_frac, 0.0, "a comparison rejects NULL");
}

#[test]
fn an_equality_sets_the_range_to_the_value() {
    let e = filter("SELECT a FROM t WHERE a = 7");
    close(e.rows(), 10.0, "rows");
    let a = e.col("a");
    assert_eq!((a.min, a.max, a.null_frac), (Some(7.0), Some(7.0), 0.0));
    close(a.ndv, 1.0, "ndv");
}

#[test]
fn an_equality_outside_the_range_estimates_no_rows_and_removes_nothing() {
    let e = filter("SELECT a FROM t WHERE a = 500");
    assert_eq!(e.rows(), 0.0);
    let project = Estimated::of("SELECT a FROM t WHERE a = 500", |p| {
        matches!(p.node, PlanNode::Project { .. })
    });
    assert_eq!(project.rows(), 0.0, "the zero reaches the nodes above");
    // Within the range is an ordinary equality.
    close(filter("SELECT a FROM t WHERE a = 99").rows(), 10.0, "edge");
    close(filter("SELECT a FROM t WHERE a = 0").rows(), 10.0, "edge");

    // Nothing is pruned: the plan keeps its filter and its scan, with
    // propagation on or off, and costing still reads one row.
    let plan = resolve("SELECT a FROM t WHERE a = 500");
    let stats = fixture();
    let on = optimize_with(&plan, &stats).unwrap();
    let off = optimize_with_options(
        &plan,
        &stats,
        &support::options(|o| o.stats_propagation = false),
    )
    .unwrap();
    let text = on.root().to_string();
    assert!(text.contains("Filter") && text.contains("Scan"), "{text}");
    assert!(text.contains("== 500"), "{text}");
    assert!(on.structurally_eq(&off), "{text}\n{}", off.root());
    assert_eq!(estimated_rows(on.root(), &stats), 1.0);
    // A string equality has no range to be outside of.
    assert!(filter("SELECT s FROM t WHERE s = 'zz'").rows() > 0.0);
}

#[test]
fn null_rejecting_predicates_clear_the_null_fraction() {
    let null_frac = |pred: &str| {
        filter(&format!("SELECT a FROM t WHERE {pred}"))
            .col("a")
            .null_frac
    };
    for rejecting in [
        "a > 5",
        "a <= 5",
        "a = 5",
        "a <=> 5",
        "a BETWEEN 1 AND 5",
        "a IN (1, 2)",
        "a IS NOT NULL",
        "a = b",
        "a < b",
    ] {
        assert_eq!(null_frac(rejecting), 0.0, "{rejecting}");
    }
    // What does not reject NULL leaves the fraction, and so does an
    // unknown predicate or a negation (their rows may be null).
    for keeping in [
        "a IS NULL",
        "a <=> b",
        "NOT (a > 5)",
        "a % 2 = 0",
        "b = 3",
        "a < 5 OR b = 3",
    ] {
        close(null_frac(keeping), 0.1, keeping);
    }
    // A disjunction rejects NULL only if every branch does.
    assert_eq!(null_frac("a < 5 OR a > 90"), 0.0);
}

#[test]
fn a_disjunction_takes_the_union_of_its_branches_ranges() {
    let e = filter("SELECT a FROM t WHERE a BETWEEN 10 AND 20 OR a BETWEEN 50 AND 60");
    let (a, sel) = (e.col("a"), 10.0 / 99.0);
    assert_eq!((a.min, a.max), (Some(10.0), Some(60.0)));
    close(e.rows(), 1000.0 * (2.0 * sel - sel * sel), "rows");
    // The branches' distinct values add (each keeps `sel` of 100).
    close(a.ndv, 200.0 * sel, "ndv");
    // A branch that says nothing of `a` leaves its whole range.
    let e = filter("SELECT a FROM t WHERE a < 10 OR b = 3");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
}

#[test]
fn negation_and_unknown_predicates_leave_the_ranges() {
    let e = filter("SELECT a FROM t WHERE NOT (a > 50)");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
    close(e.rows(), 1000.0 * 50.0 / 99.0, "rows");
    let e = filter("SELECT a FROM t WHERE a % 2 = 0");
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
    close(e.rows(), 200.0, "the default selectivity");
    // Narrowing is not undone by a negation elsewhere in the conjunction.
    let e = filter("SELECT a FROM t WHERE a > 49 AND NOT (b = 3)");
    let (a, b) = (e.col("a"), e.col("b"));
    assert_eq!(a.min, Some(49.0));
    assert_eq!((b.min, b.max), (Some(1.0), Some(10.0)));
}

#[test]
fn distinct_counts_follow_the_filter_rules() {
    let ndv = |pred: &str, column: &str| {
        let e = filter(&format!("SELECT a, b, s, x FROM t WHERE {pred}"));
        (e.rows(), e.col(column).ndv)
    };
    // `col = lit`: one.
    assert_eq!(ndv("a = 7", "a").1, 1.0);
    // `IN (k literals)`: `min(k, ndv)`.
    assert_eq!(ndv("a IN (1, 2, 3)", "a").1, 3.0);
    assert_eq!(
        ndv("b IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)", "b").1,
        10.0
    );
    // Duplicates count once; an element that is not a literal can hold any
    // value of its column: capped by the 20 surviving rows, not by the
    // list length.
    assert_eq!(ndv("a IN (1, 1, 1)", "a").1, 1.0);
    assert_eq!(ndv("a IN (b, 2)", "a").1, 20.0);
    // Duplicates count once; an element that is not a literal can hold any
    // value of its column: capped by the 20 surviving rows, not by the
    // list length.
    assert_eq!(ndv("a IN (1, 1, 1)", "a").1, 1.0);
    assert_eq!(ndv("a IN (b, 2)", "a").1, 20.0);
    // `IS NOT NULL` keeps it.
    assert_eq!(ndv("a IS NOT NULL", "a").1, 100.0);
    // A range predicate scales it by its selectivity, at least 1.
    close(ndv("a > 49", "a").1, 100.0 * 50.0 / 99.0, "range");
    close(ndv("a > 98", "a").1, 100.0 / 99.0, "narrow range");
    assert_eq!(ndv("a > 99", "a").1, 1.0, "never below 1");
    // Every other column keeps the distinct values the kept rows are
    // expected to hold (Cardenas, at least 1, at most the rows): 1% of the
    // rows stay, so `x` (500 values, 2 rows each) keeps
    // 500 * (1 - 0.99^2) and `s` (50 values, 20 rows each) 50 * (1 - 0.99^20).
    let (rows, x) = ndv("a = 7", "x");
    close(rows, 10.0, "rows");
    close(x, 500.0 * (1.0 - 0.99_f64.powi(2)), "x");
    close(ndv("a = 7", "s").1, 50.0 * (1.0 - 0.99_f64.powi(20)), "s");
    let (rows, x) = ndv("a > 98", "x");
    assert!(x <= rows, "{x} {rows}");
    // Other predicates keep `min(ndv, rows_out)` for the column they read.
    assert_eq!(ndv("a % 2 = 0", "a").1, 100.0);
    assert_eq!(ndv("x % 2 = 0", "x").1, 200.0);
}

#[test]
fn predicates_the_estimator_cannot_read_use_the_defaults() {
    let rows = |pred: &str| filter(&format!("SELECT a FROM t WHERE {pred}")).rows();
    // An expression, a pattern and a range over an expression are the
    // defaults (a third for each side of a range).
    for (pred, want) in [
        ("a + 1 BETWEEN 1 AND 2", 1000.0 / 9.0),
        ("a + 1 IN (1, 2)", 200.0),
        ("a + 1 IS NULL", 200.0),
        ("a + 1 IS NOT NULL", 800.0),
        ("s LIKE 'x%'", 200.0),
        // A list of two over 100 distinct values.
        ("a IN (b, 2)", 20.0),
        ("true", 1000.0),
        // A constant false is empty.
        ("false", 0.0),
    ] {
        close(rows(pred), want, pred);
    }
}

#[test]
fn an_inner_join_narrows_its_keys_and_scales_the_other_columns() {
    let e = join("SELECT * FROM t JOIN u ON t.a = u.k");
    // `1 / max(100, 40)` of the 200,000 pairs.
    close(e.rows(), 2000.0, "rows");
    for key in ["a", "k"] {
        let c = e.col(key);
        close(c.ndv, 40.0, "key ndv is the smaller side's");
        assert_eq!(
            (c.min, c.max),
            (Some(50.0), Some(99.0)),
            "{key}: ranges intersect"
        );
        assert_eq!(c.null_frac, 0.0, "{key}: an inner join's keys are not null");
    }
    // 40 of `t.a`'s 100 values find a match, so 40% of `t`'s rows stay. A
    // column of d values over n rows keeps d * (1 - (1 - 0.4)^(n / d)) of
    // them (Cardenas): `b` (10 values, 100 rows each) keeps all ten, `x`
    // (500 values, 2 rows each) 320, not the 40% a linear scaling gives;
    // `u` keeps all of its.
    close(e.col("b").ndv, 10.0, "b");
    close(e.col("x").ndv, 320.0, "x");
    close(e.col("v").ndv, 20.0, "v");
    assert_eq!(e.col("v").max, Some(19.0), "other ranges stay");
}

#[test]
fn a_composite_key_join_is_a_foreign_key_into_the_side_with_fewer_key_tuples() {
    let e = join("SELECT * FROM t JOIN u ON t.a = u.k AND t.b = u.v");
    // Independent keys would give 200,000 / (100 * 20) = 100 rows. The key
    // tuples are min(100 * 10 capped at 1,000, 40 * 20 capped at 200) = 200:
    // 200,000 / 200 = 1,000 rows.
    close(e.rows(), 1000.0, "rows");
}

#[test]
fn a_filtered_key_side_keeps_its_fraction_of_a_composite_join() {
    let whole = join("SELECT * FROM t JOIN u ON t.a = u.k AND t.b = u.v").rows();
    let filtered =
        join("SELECT * FROM t JOIN (SELECT * FROM u WHERE v < 5) u ON t.a = u.k AND t.b = u.v")
            .rows();
    // The key tuples are those of the unfiltered side: the filter's fraction is not cancelled
    // (it was when the cap was the filtered rows: the estimate stayed at every row of `t`).
    assert!(
        filtered < whole,
        "filtered {filtered} must be below the whole {whole}"
    );
}

#[test]
fn a_column_in_two_key_equalities_gets_no_composite_factor() {
    // `t.a` appears twice: the equalities narrow one after the other, the composite rule is off.
    let shared = join("SELECT * FROM t JOIN u ON t.a = u.k AND t.a = u.v").rows();
    let composite = join("SELECT * FROM t JOIN u ON t.a = u.k AND t.b = u.v").rows();
    assert!(
        shared < composite,
        "shared {shared} vs composite {composite}"
    );
}

#[test]
fn a_composite_key_over_a_computed_column_gets_no_composite_factor() {
    // `abs(t.b)` has no known distinct count: the tuple count is unknown, so the independent
    // product stays, well below the 1,000 rows the composite rule gives for the plain columns.
    let e =
        join("SELECT * FROM t JOIN (SELECT k, abs(v) AS v FROM u) u ON t.a = u.k AND t.b = u.v");
    assert!(e.rows() < 1000.0, "rows {}", e.rows());
}

#[test]
fn a_filter_on_a_non_key_column_does_not_inflate_the_composite_key_domain() {
    let whole = join("SELECT * FROM t JOIN u ON t.a = u.k AND t.b = u.v").rows();
    let filtered =
        join("SELECT * FROM (SELECT * FROM t WHERE x < 50) t JOIN u ON t.a = u.k AND t.b = u.v")
            .rows();
    // The filter keeps a third of `t` (the default selectivity for the range): the join keeps
    // the same third, not less (the key domain is not multiplied by the fraction a second time).
    close(filtered, whole / 3.0, "filtered");
}

#[test]
fn a_composite_outer_join_keeps_the_unmatched_fraction() {
    // Only inner joins take the composite rule: an outer join still finds rows of `t` without a
    // match (TPC-DS q78's anti join collapsed to one row when it did not).
    let e = join("SELECT * FROM t LEFT JOIN u ON t.a = u.k AND t.b = u.v");
    assert!(e.col("v").null_frac > 0.0, "{}", e.col("v").null_frac);
}

#[test]
fn outer_joins_give_the_null_supplying_side_the_unmatched_fraction_as_nulls() {
    // 200 of `t`'s 1,000 rows match.
    let e = join("SELECT * FROM t LEFT JOIN w ON t.a = w.wk");
    close(e.rows(), 1000.0, "rows");
    for c in ["wk", "wv"] {
        close(e.col(c).null_frac, 0.8, c);
    }
    // The preserved side keeps its statistics, keys included.
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
    close(a.null_frac, 0.1, "a");
    close(a.ndv, 100.0, "a ndv");
    // The supplied key's values all come from matches.
    let wk = e.col("wk");
    assert_eq!((wk.min, wk.max), (Some(50.0), Some(99.0)));
    // A right join supplies the left side; here every right row matches
    // many left rows, so nothing is unmatched.
    let e = join("SELECT * FROM t RIGHT JOIN w ON t.a = w.wk");
    close(e.rows(), 200.0, "right rows");
    assert_eq!(e.col("wv").null_frac, 0.0);
    // A full join supplies both sides.
    let e = join("SELECT * FROM t FULL JOIN w ON t.a = w.wk");
    close(e.rows(), 1000.0, "full rows");
    close(e.col("wv").null_frac, 0.8, "full: w");
    close(e.col("b").null_frac, 0.0, "full: t (no unmatched w rows)");
}

#[test]
fn semi_and_anti_joins_keep_the_left_side() {
    let e = join("SELECT * FROM t LEFT SEMI JOIN w ON t.a = w.wk");
    close(e.rows(), 200.0, "semi rows");
    let a = e.col("a");
    assert_eq!((a.min, a.max, a.null_frac), (Some(50.0), Some(99.0), 0.0));
    let stats = e.stats.get(&e.node).unwrap();
    assert_eq!(stats.cols.len(), 6, "only the left columns");
    let e = join("SELECT * FROM t LEFT ANTI JOIN w ON t.a = w.wk");
    close(e.rows(), 800.0, "anti rows");
    // The rows that find no match can be anywhere in the range.
    let a = e.col("a");
    assert_eq!((a.min, a.max), (Some(0.0), Some(99.0)));
    close(a.null_frac, 0.1, "a");
}

#[test]
fn an_aggregate_keeps_its_keys_and_bounds_min_max_and_count() {
    let agg = |sql: &str| Estimated::of(sql, |p| matches!(p.node, PlanNode::Aggregate { .. }));
    let e =
        agg("SELECT b, count(*) AS c, min(a) AS lo, max(a) AS hi, sum(x) AS sx FROM t GROUP BY b");
    close(e.rows(), 10.0, "rows are the key's distinct values");
    let b = e.col("b");
    assert_eq!((b.min, b.max, b.ndv), (Some(1.0), Some(10.0), 10.0));
    assert_eq!(b.source, StatSource::Provided);
    for (name, lo, hi) in [("lo", 0.0, 99.0), ("hi", 0.0, 99.0)] {
        let c = e.col(name);
        assert_eq!((c.min, c.max), (Some(lo), Some(hi)), "{name}");
        assert!(!c.ndv_known(), "{name}: no distinct count");
    }
    let c = e.col("c");
    assert_eq!(
        (c.min, c.max),
        (Some(0.0), Some(1000.0)),
        "count: 0 ..= input rows"
    );
    let sx = e.col("sx");
    assert_eq!((sx.min, sx.max), (None, None), "sum: nothing known");
    // Keys multiply, at most the input's rows.
    close(
        agg("SELECT a, b FROM t GROUP BY a, b").rows(),
        1000.0,
        "100 * 10",
    );
    close(
        agg("SELECT a, x FROM t GROUP BY a, x").rows(),
        1000.0,
        "clamped to rows",
    );
    close(
        agg("SELECT count(*) FROM t").rows(),
        1.0,
        "global aggregate",
    );
}

#[test]
fn projections_keep_what_a_column_or_a_safe_cast_keeps() {
    let e = Estimated::of(
        "SELECT a AS pa, CAST(a AS BIGINT) AS big, CAST(a AS DOUBLE) AS dbl, \
         CAST(a AS DECIMAL(12, 2)) AS dec, CAST(a AS STRING) AS str, \
         CAST(x AS INT) AS narrow, CAST(x AS DOUBLE) AS lossy, a + 1 AS plus, \
         CAST(a AS DECIMAL(9, 2)) AS tight, CAST(d AS TIMESTAMP) AS ts FROM t",
        |p| matches!(p.node, PlanNode::Project { .. }),
    );
    let bounds = |name: &str| {
        let c = e.col(name);
        (c.ndv, c.null_frac, c.min, c.max)
    };
    let kept = (100.0, 0.1, Some(0.0), Some(99.0));
    // A column, and the casts that are injective, never raise and keep
    // order (int to bigint, to double, into a decimal with room): all of
    // distinct count, null fraction and bounds.
    for name in ["pa", "big", "dbl", "dec"] {
        assert_eq!(bounds(name), kept, "{name}");
    }
    // Injective and non-raising but not order-preserving: no bounds.
    assert_eq!(bounds("str"), (100.0, 0.1, None, None));
    // Date to timestamp keeps order; the bounds are microseconds, widened
    // by a day for the time zone.
    let ts = e.col("ts");
    let day = 86_400_000_000.0;
    assert_eq!(ts.min, Some(17_999.0 * day));
    assert_eq!(ts.max, Some(19_001.0 * day));
    assert_eq!(ts.ndv, 1000.0);
    // Not injective (`bigint` to `double`), may raise (`bigint` to `int`),
    // may overflow (`decimal(9, 2)` cannot hold an int) or an expression:
    // none of it carried.
    for name in ["narrow", "lossy", "tight", "plus"] {
        let c = e.col(name);
        assert!(!c.ndv_known(), "{name}");
        assert_eq!((c.null_frac, c.min, c.max), (0.0, None, None), "{name}");
    }
}

#[test]
fn a_union_adds_rows_takes_the_most_distinct_counts_and_widens_ranges() {
    let e = Estimated::of("SELECT a FROM t UNION ALL SELECT k FROM u", |p| {
        matches!(p.node, PlanNode::Union { .. })
    });
    close(e.rows(), 1200.0, "rows");
    let a = e.col("a");
    // The more of 100 and 40 distinct values (branches share a key
    // domain); the bounds of both; nulls (100 + 20) / 1200.
    close(a.ndv, 100.0, "ndv");
    assert_eq!((a.min, a.max), (Some(0.0), Some(149.0)));
    close(a.null_frac, 120.0 / 1200.0, "nulls");
    // The weakest source: `u.k`'s bounded range.
    assert_eq!(a.source, StatSource::IntegralRange);
    let e = Estimated::of("SELECT b FROM t UNION ALL SELECT v FROM u", |p| {
        matches!(p.node, PlanNode::Union { .. })
    });
    close(e.col("b").ndv, 20.0, "max(10, 20)");
}

#[test]
fn an_unknown_distinct_count_reads_as_the_rows_in_a_join_selectivity() {
    // Neither side has one: each reads as its rows, `1 / max(rows)` (T166
    // note, section 2); only `col = literal` takes the default selectivity.
    let e = join("SELECT * FROM g JOIN g2 ON g.ga = g2.gb");
    close(e.rows(), 1e6, "no counts");
    // One side has one: the other reads as its rows, which is larger.
    let e = join("SELECT * FROM t JOIN g ON t.a = g.ga");
    close(e.rows(), 1000.0, "one count");
    // The weakest source wins on the key: a guess on either side.
    for key in ["a", "ga"] {
        assert!(!e.col(key).ndv_known(), "{key}");
    }
    // A count bounded by an integral range is a count.
    let e = join("SELECT * FROM u JOIN w ON u.k = w.wk");
    close(e.rows(), 200.0 * 20.0 / 40.0, "range counts");
    for key in ["k", "wk"] {
        assert_eq!(e.col(key).source, StatSource::IntegralRange, "{key}");
    }
    // A table without statistics has default rows and guessed columns.
    let e = Estimated::of("SELECT ga FROM g", |p| matches!(p.node, PlanNode::Scan(_)));
    close(e.rows(), 1e6, "default rows");
    assert_eq!(e.col("ga").source, StatSource::Guess);
    assert!(!e.stats.has_statistics(&e.node));
}

#[test]
fn only_plans_over_tables_with_statistics_are_measured() {
    let plan = resolve("SELECT * FROM t JOIN u ON t.a = u.k");
    let stats = PlanStats::compute(plan.root(), &fixture());
    assert!(stats.has_statistics(plan.root()));
    let plan = resolve("SELECT * FROM t JOIN g ON t.a = g.ga");
    let stats = PlanStats::compute(plan.root(), &fixture());
    assert!(!stats.has_statistics(plan.root()));
    let t = find(
        plan.root(),
        |p| matches!(&p.node, PlanNode::Scan(s) if s.output.iter().any(|c| c.name == "a")),
    );
    assert!(stats.has_statistics(&t));
    // A relation of another plan is not held.
    let other = resolve("SELECT * FROM t");
    assert!(!stats.has_statistics(other.root()));
    assert!(stats.get(other.root()).is_none());
    assert_eq!(stats.rows(other.root()), krishiv_optimizer::DEFAULT_ROWS);
}

/// A `WITH` reference holds what its definition holds, under its own
/// attributes: the physical planner picks a join's build side from it.
#[test]
fn a_with_reference_reads_its_definition() {
    let plan = resolve("WITH c AS (SELECT a FROM t WHERE a > 0) SELECT * FROM c");
    let stats = PlanStats::compute(plan.root(), &fixture());
    let reference = find(plan.root(), |p| matches!(p.node, PlanNode::CteRef(_)));
    let PlanNode::CteRef(r) = &reference.node else {
        unreachable!("found by its node");
    };
    assert!(stats.has_statistics(&reference));
    let PlanNode::WithCte { ctes, .. } =
        &find(plan.root(), |p| matches!(p.node, PlanNode::WithCte { .. })).node
    else {
        unreachable!("found by its node");
    };
    let definition = stats.get(&ctes[0].plan).unwrap();
    let read = stats.get(&reference).unwrap();
    assert!(read.rows < krishiv_optimizer::DEFAULT_ROWS);
    assert_eq!(read.rows, definition.rows);
    assert_eq!(
        read.cols[&r.output[0].id].ndv,
        definition.cols[&r.source[0]].ndv
    );
    // Outside the plan that defines it, it is default-sized.
    let alone = PlanStats::compute(&reference, &fixture());
    assert!(!alone.has_statistics(&reference));
    assert_eq!(alone.rows(&reference), krishiv_optimizer::DEFAULT_ROWS);
}

/// A reference finds its definition wherever it sits: through a definition
/// reading another, in a subquery, and under an inner `WITH` of the same name.
#[test]
fn a_with_reference_finds_its_definition_in_every_scope() {
    fn references(p: &Arc<LogicalPlan>, out: &mut Vec<Arc<LogicalPlan>>) {
        if matches!(p.node, PlanNode::CteRef(_)) {
            out.push(Arc::clone(p));
        }
        p.for_each_child(&mut |c| references(c, out));
        p.for_each_expr(&mut |e| {
            if let ExprNode::Subquery { plan, .. } = &e.node {
                references(plan, out);
            }
        });
    }
    let t_rows = {
        let plan = resolve("SELECT a FROM t");
        PlanStats::compute(plan.root(), &fixture()).rows(plan.root())
    };
    for sql in [
        "WITH c AS (SELECT a FROM t), d AS (SELECT a FROM c) SELECT * FROM d",
        "WITH c AS (SELECT a FROM t) SELECT 1 WHERE EXISTS (SELECT 1 FROM c)",
        "WITH c AS (SELECT ga AS a FROM g) \
         SELECT * FROM (WITH c AS (SELECT a FROM t) SELECT * FROM c)",
    ] {
        let plan = resolve(sql);
        let stats = PlanStats::compute(plan.root(), &fixture());
        let mut found = Vec::new();
        references(plan.root(), &mut found);
        assert!(!found.is_empty(), "{sql}");
        for r in &found {
            assert_eq!(stats.rows(r), t_rows, "{sql}");
            assert!(stats.has_statistics(r), "{sql}");
        }
    }
    // A definition over a table without statistics rests on the default.
    let plan = resolve("WITH c AS (SELECT ga FROM g) SELECT * FROM c");
    let stats = PlanStats::compute(plan.root(), &fixture());
    let mut found = Vec::new();
    references(plan.root(), &mut found);
    assert!(!found.is_empty());
    assert!(found.iter().all(|r| !stats.has_statistics(r)));
}

/// Every relation is estimated once, shared subtrees and subquery plans
/// included, and asking again estimates nothing more.
#[test]
fn each_relation_is_estimated_once() {
    fn relations(plan: &Arc<LogicalPlan>) -> usize {
        let mut seen = HashSet::new();
        let mut stack = vec![Arc::clone(plan)];
        while let Some(p) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&p)) {
                continue;
            }
            p.for_each_child(&mut |c| stack.push(Arc::clone(c)));
            let mut exprs: Vec<Arc<krishiv_plan::Expr>> = Vec::new();
            p.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
            while let Some(e) = exprs.pop() {
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(Arc::clone(plan));
                }
                e.for_each_child(&mut |c| exprs.push(Arc::clone(c)));
            }
        }
        seen.len()
    }
    for sql in [
        "SELECT a FROM t JOIN u ON t.a = u.k WHERE b > 2",
        "SELECT a FROM t WHERE a > (SELECT max(k) FROM u WHERE v > 3)",
        "WITH c AS (SELECT a FROM t) SELECT * FROM c c1 JOIN c c2 ON c1.a = c2.a",
        "SELECT a FROM t UNION ALL SELECT a FROM t",
    ] {
        let plan = resolve(sql);
        let stats = PlanStats::compute(plan.root(), &fixture());
        assert_eq!(stats.computed(), relations(plan.root()), "{sql}");
        assert_eq!(stats.len(), stats.computed(), "{sql}");
        assert!(!stats.is_empty());
        for _ in 0..3 {
            let _ = stats.rows(plan.root());
            let _ = stats.has_statistics(plan.root());
        }
        assert_eq!(stats.computed(), relations(plan.root()), "{sql}: lookups");
    }
    // The subquery's plan has its own estimate.
    let plan = resolve("SELECT a FROM t WHERE a > (SELECT max(k) FROM u WHERE v > 3)");
    let stats = PlanStats::compute(plan.root(), &fixture());
    let mut found = false;
    let filter = find(plan.root(), |p| matches!(p.node, PlanNode::Filter { .. }));
    filter.for_each_expr(&mut |e| {
        let mut stack = vec![Arc::clone(e)];
        while let Some(e) = stack.pop() {
            if let ExprNode::Subquery { plan, .. } = &e.node {
                found = true;
                assert!(stats.get(plan).is_some());
            }
            e.for_each_child(&mut |c| stack.push(Arc::clone(c)));
        }
    });
    assert!(found, "the query has a subquery");
}

/// `EXPLAIN COST` text: the size, the row count, and Spark's formats.
#[test]
fn statistics_print_as_spark_prints_them() {
    let plan = resolve("SELECT a, s FROM t");
    let stats = PlanStats::compute(plan.root(), &fixture());
    // 8 bytes per row plus 4 (int) and 20 (string); 1,000 rows.
    assert_eq!(
        stats.describe(plan.root()).unwrap(),
        "Statistics(sizeInBytes=31.3 KiB, rowCount=1.00E+3)"
    );
    let plan = resolve("SELECT a FROM t WHERE a = 500");
    let stats = PlanStats::compute(plan.root(), &fixture());
    assert_eq!(
        stats.describe(plan.root()).unwrap(),
        "Statistics(sizeInBytes=1.0 B, rowCount=0)"
    );
    let plan = resolve("SELECT count(*) AS c FROM t");
    let stats = PlanStats::compute(plan.root(), &fixture());
    assert_eq!(
        stats.describe(plan.root()).unwrap(),
        "Statistics(sizeInBytes=16.0 B, rowCount=1)"
    );
    assert!(stats.describe(resolve("SELECT 1").root()).is_none());
}

mod ranges {
    //! Propagation only ever widens or keeps: the narrowed range holds
    //! every value of the rows that survive, on generated data.

    use proptest::prelude::*;

    use super::*;

    #[derive(Debug, Clone)]
    enum P {
        Cmp(&'static str, i32),
        Between(i32, i32),
        In(Vec<i32>),
        NotNull,
        IsNull,
        And(Box<P>, Box<P>),
        Or(Box<P>, Box<P>),
        Not(Box<P>),
    }

    impl P {
        fn sql(&self) -> String {
            match self {
                Self::Cmp(op, v) => format!("a {op} {v}"),
                Self::Between(lo, hi) => format!("a BETWEEN {lo} AND {hi}"),
                Self::In(vs) => {
                    let list: Vec<String> = vs.iter().map(ToString::to_string).collect();
                    format!("a IN ({})", list.join(", "))
                }
                Self::NotNull => "a IS NOT NULL".to_owned(),
                Self::IsNull => "a IS NULL".to_owned(),
                Self::And(x, y) => format!("(({}) AND ({}))", x.sql(), y.sql()),
                Self::Or(x, y) => format!("(({}) OR ({}))", x.sql(), y.sql()),
                Self::Not(x) => format!("(NOT ({}))", x.sql()),
            }
        }

        /// SQL three-valued logic.
        fn eval(&self, a: Option<i32>) -> Option<bool> {
            match self {
                Self::Cmp(op, v) => a.map(|a| match *op {
                    "=" => a == *v,
                    "<" => a < *v,
                    "<=" => a <= *v,
                    ">" => a > *v,
                    _ => a >= *v,
                }),
                Self::Between(lo, hi) => a.map(|a| *lo <= a && a <= *hi),
                Self::In(vs) => a.map(|a| vs.contains(&a)),
                Self::NotNull => Some(a.is_some()),
                Self::IsNull => Some(a.is_none()),
                Self::And(x, y) => match (x.eval(a), y.eval(a)) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                },
                Self::Or(x, y) => match (x.eval(a), y.eval(a)) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                },
                Self::Not(x) => x.eval(a).map(|v| !v),
            }
        }
    }

    fn predicate() -> impl Strategy<Value = P> {
        let value = 0..30;
        let leaf = prop_oneof![
            (
                prop_oneof![Just("="), Just("<"), Just("<="), Just(">"), Just(">=")],
                value.clone()
            )
                .prop_map(|(op, v)| P::Cmp(op, v)),
            (value.clone(), value.clone()).prop_map(|(a, b)| P::Between(a, b)),
            prop::collection::vec(value, 1..5).prop_map(P::In),
            Just(P::NotNull),
            Just(P::IsNull),
        ];
        leaf.prop_recursive(3, 12, 2, |inner| {
            prop_oneof![
                (inner.clone(), inner.clone()).prop_map(|(x, y)| P::And(Box::new(x), Box::new(y))),
                (inner.clone(), inner.clone()).prop_map(|(x, y)| P::Or(Box::new(x), Box::new(y))),
                inner.prop_map(|x| P::Not(Box::new(x))),
            ]
        })
    }

    /// The statistics a column of `values` would report.
    fn table_stats(values: &[Option<i32>]) -> TableStats {
        let present: Vec<i32> = values.iter().flatten().copied().collect();
        let distinct = present.iter().collect::<HashSet<_>>().len();
        let stats = ColumnStats {
            distinct: Some(distinct as u64),
            nulls: Some((values.len() - present.len()) as u64),
            min: present.iter().min().map(|v| Literal::Integer(*v)),
            max: present.iter().max().map(|v| Literal::Integer(*v)),
            ..ColumnStats::default()
        };
        TableStats {
            rows: values.len() as u64,
            columns: HashMap::from([("a".to_owned(), stats)]),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn the_narrowed_range_holds_every_surviving_value(
            values in prop::collection::vec(prop::option::weighted(0.8, 0..30), 1..60),
            p in predicate(),
        ) {
            let ctx = support::ctx_over(
                MemoryCatalog::new("spark_catalog").with_table(
                    &["default"],
                    "r",
                    vec![column("a", DataType::Integer)],
                    None,
                ),
            );
            let plan = support::resolve(&format!("SELECT a FROM r WHERE {}", p.sql()), &ctx);
            let stats = Fixture(HashMap::from([("r".to_owned(), table_stats(&values))]));
            let planned = PlanStats::compute(plan.root(), &stats);
            let filter = find(plan.root(), |n| matches!(n.node, PlanNode::Filter { .. }));
            let est = planned.get(&filter).unwrap();
            let a = &est.cols[&attr(&filter, "a")];
            let survivors: Vec<Option<i32>> =
                values.iter().copied().filter(|v| p.eval(*v) == Some(true)).collect();
            let present: Vec<f64> = survivors.iter().flatten().map(|v| f64::from(*v)).collect();
            if let (Some(lo), Some(hi)) = (
                present.iter().copied().reduce(f64::min),
                present.iter().copied().reduce(f64::max),
            ) {
                prop_assert!(a.min.is_none_or(|m| m <= lo), "{} min {:?} > {lo}", p.sql(), a.min);
                prop_assert!(a.max.is_none_or(|m| m >= hi), "{} max {:?} < {hi}", p.sql(), a.max);
            }
            if a.null_frac == 0.0 {
                // A cleared fraction is a claim about the survivors.
                prop_assert!(survivors.iter().all(Option::is_some), "{}: nulls survive", p.sql());
            }
            prop_assert!(a.ndv >= 1.0 && a.ndv.is_finite());
            prop_assert!(est.rows >= 0.0 && est.rows <= values.len() as f64 + 1e-9);
        }
    }
}

/// `col = <one value>` (study 26, E10): an aggregate output's distinct count
/// is only the guess (its rows), and compared with an uncorrelated scalar
/// subquery it is read as the rows, so about one row stays, not the
/// default fifth (TPC-H q15's `total_revenue = (SELECT max(..))`). An
/// expression that reads a column, and a literal (T166 section 2), keep the
/// default over the guessed count.
#[test]
fn an_unknown_count_compared_with_one_value_keeps_about_one_row() {
    // Ten groups: `m`'s count is the guess, 10.
    let over = |pred: &str| {
        filter(&format!(
            "SELECT * FROM (SELECT b, sum(a) AS m FROM t GROUP BY b) g WHERE {pred}"
        ))
    };
    let one = over("m = (SELECT max(a) FROM t)");
    close(one.rows(), 1.0, "a scalar subquery");
    assert_eq!(one.col("m").ndv, 1.0, "one value left");
    assert_eq!(one.col("m").null_frac, 0.0, "= leaves no NULL");
    // `a` is 10% NULL: `<=>` keeps those rows, which a NULL result matches.
    let safe = filter("SELECT a FROM t WHERE a <=> (SELECT max(b) FROM t)");
    assert!(safe.col("a").null_frac > 0.0, "<=> keeps the NULL rows");
    close(
        over("m <=> (SELECT max(a) FROM t)").rows(),
        1.0,
        "null-safe",
    );
    close(over("m = b + 1").rows(), 2.0, "an expression over a column");
    close(over("m = 5").rows(), 2.0, "a literal over a guessed count");
    // A known count divides as before.
    close(
        over("b = (SELECT max(b) FROM t)").rows(),
        1.0,
        "a known count",
    );
}

/// `col IN (<one value>, ...)` (E10's follow-up, review item 5): a list
/// whose elements are each one value (literals or uncorrelated subqueries)
/// with at least one subquery keeps `k` of a guessed count's rows, as
/// `col = <one value>` keeps one. A literal-only list and a list with an
/// expression over a column keep the default over the guessed count.
#[test]
fn an_unknown_count_in_a_list_of_one_values_keeps_k_rows() {
    // Ten groups: `m`'s count is the guess, 10; the default keeps 2.
    let over = |pred: &str| {
        filter(&format!(
            "SELECT * FROM (SELECT b, sum(a) AS m FROM t GROUP BY b) g WHERE {pred}"
        ))
    };
    let three =
        over("m IN ((SELECT max(a) FROM t), (SELECT min(a) FROM t), (SELECT max(b) FROM t))");
    close(three.rows(), 3.0, "three subqueries");
    assert_eq!(three.col("m").ndv, 3.0, "three values left");
    assert_eq!(three.col("m").null_frac, 0.0, "IN leaves no NULL");
    close(
        over("m IN (5, 6, (SELECT max(a) FROM t))").rows(),
        3.0,
        "literals and a subquery",
    );
    close(
        over("m IN (5, 6, 7)").rows(),
        2.0,
        "literals over a guessed count",
    );
    close(
        over("m IN (b + 1, 6, (SELECT max(a) FROM t))").rows(),
        2.0,
        "an expression over a column",
    );
    // A repeated literal is one value: `k` is 2.
    let two = over("m IN (5L, 5L, (SELECT max(a) FROM t))");
    close(two.rows(), 2.0, "a repeated literal");
    assert_eq!(two.col("m").ndv, 2.0, "two values left");
    // A known count divides by the distinct values too and keeps at most `k`.
    let known = over("b IN (1, 1, (SELECT max(b) FROM t))");
    close(known.rows(), 2.0, "a known count");
    assert_eq!(known.col("b").ndv, 2.0, "two values left of a known count");
}

/// A filter over a projection that names one column twice narrows both
/// names: `c1 > 49` over `a AS c0, a AS c1` leaves `c0` the same range as
/// `c1` (#692 review), and `c0 = c1` keeps every non-NULL row.
#[test]
fn a_filter_narrows_every_rename_of_its_column() {
    let over_project = |p: &LogicalPlan| matches!(&p.node, PlanNode::Filter { input, .. } if matches!(input.node, PlanNode::SubqueryAlias { .. }));
    let e = Estimated::of(
        "SELECT * FROM (SELECT a AS c0, a AS c1 FROM t) q WHERE c1 > 49",
        over_project,
    );
    let (c0, c1) = (e.col("c0"), e.col("c1"));
    assert_eq!((c1.min, c1.max), (Some(49.0), Some(99.0)));
    assert_eq!((c0.min, c0.max), (c1.min, c1.max));
    let all = Estimated::of("SELECT * FROM (SELECT a AS c0, a AS c1 FROM t) q", |p| {
        matches!(p.node, PlanNode::Project { .. })
    });
    let e = Estimated::of(
        "SELECT * FROM (SELECT a AS c0, a AS c1 FROM t) q WHERE c0 = c1",
        over_project,
    );
    close(
        e.rows(),
        all.rows() * (1.0 - all.col("c0").null_frac),
        "c0 = c1",
    );
}

/// `selectivity_is_guessed`: a predicate whose estimate comes from a call
/// the estimator does not model (`LIKE`, `RLIKE`, a string function, a
/// boolean column), in any conjunct or branch, is a guess; comparisons,
/// ranges, `IN` lists and null tests are modelled, with or without
/// statistics.
#[test]
fn a_predicate_the_estimator_cannot_model_is_a_guess() {
    let guessed = |sql: &str| {
        let plan = resolve(sql);
        let node = find(plan.root(), |p| matches!(p.node, PlanNode::Filter { .. }));
        let PlanNode::Filter { predicate, .. } = &node.node else {
            unreachable!()
        };
        krishiv_optimizer::selectivity_is_guessed(predicate)
    };
    for sql in [
        "SELECT * FROM t WHERE s LIKE 'forest%'",
        "SELECT * FROM t WHERE a > 3 AND s LIKE 'forest%'",
        "SELECT * FROM t WHERE s RLIKE 'f.*'",
        "SELECT * FROM t WHERE startswith(s, 'f')",
        "SELECT * FROM t WHERE upper(s) = 'F' OR s LIKE '%x'",
        "SELECT * FROM t WHERE a = 1 OR s LIKE '%x'",
        "SELECT * FROM t WHERE NOT (s LIKE '%x')",
        "SELECT * FROM t WHERE contains(s, 'x') AND b < 4",
    ] {
        assert!(guessed(sql), "{sql}");
    }
    for sql in [
        "SELECT * FROM t WHERE a = 1",
        "SELECT * FROM t WHERE a > 3 AND b <= 7",
        "SELECT * FROM t WHERE a BETWEEN 3 AND 9",
        "SELECT * FROM t WHERE s IN ('x', 'y') AND s IS NOT NULL",
        "SELECT * FROM t WHERE a IS NULL OR a = b",
        "SELECT * FROM g WHERE ga = 4",
        "SELECT * FROM t WHERE s = 'forest'",
    ] {
        assert!(!guessed(sql), "{sql}");
    }
}

/// `range()` is estimated from its bounds and step (QA-2): its rows, all distinct, from the
/// first value to the last; a negative step and an empty range too.
#[test]
fn a_range_is_estimated_exactly_from_its_bounds_and_step() {
    let range = |sql: &str| Estimated::of(sql, |p| matches!(p.node, PlanNode::Range { .. }));
    let r = range("SELECT * FROM range(0, 1000)");
    close(r.rows(), 1000.0, "rows");
    let id = r.col("id");
    close(id.ndv, 1000.0, "ndv");
    assert!(id.ndv_known());
    assert_eq!((id.min, id.max), (Some(0.0), Some(999.0)));
    let r = range("SELECT * FROM range(10, 0, -3)");
    close(r.rows(), 4.0, "rows of 10, 7, 4, 1");
    assert_eq!((r.col("id").min, r.col("id").max), (Some(1.0), Some(10.0)));
    let r = range("SELECT * FROM range(5, 5)");
    close(r.rows(), 0.0, "an empty range");
    let r = range("SELECT * FROM range(0, 10, 4)");
    close(r.rows(), 3.0, "rows of 0, 4, 8");
    assert_eq!(r.col("id").max, Some(8.0));
}

/// An equi-join of an expression key with a column divides by the column's distinct count once
/// it is known: `a.id % 1000 = b.id` over `range(100000)` and `range(1000)` keeps about one `b`
/// row per `a` row (QA-2: 2e11 rows before, a fifth of the cross product).
#[test]
fn an_expression_key_join_with_a_known_column_count_divides_by_it() {
    let j = join("SELECT * FROM range(0, 100000) a JOIN range(0, 1000) b ON a.id % 1000 = b.id");
    close(j.rows(), 100_000.0, "rows");
    // The QA-2 repro, optimized as `EXPLAIN COST` reads it: `a.id > 5` runs below the join and
    // keeps 99,994 of `a`'s 100,000 values (an unoptimized plan compares with an unfolded
    // `CAST(5 AS BIGINT)`), each with one `b` row.
    let plan = resolve(
        "SELECT * FROM range(0, 100000) a JOIN range(0, 1000) b ON a.id % 1000 = b.id \
         WHERE a.id > 5",
    );
    let stats = fixture();
    let optimized = optimize_with(&plan, &stats).unwrap();
    let join = find(optimized.root(), |p| {
        matches!(p.node, PlanNode::Join { .. })
    });
    let estimate = PlanStats::compute(optimized.root(), &stats);
    close(
        estimate.get(&join).unwrap().rows,
        100_000.0 * 99_994.0 / 99_999.0,
        "filtered rows",
    );
}

/// A left as-of join's right columns gain the left rows that find no right row as nulls: those
/// whose key the right side lacks (`t.a`'s 100 values against `u.k`'s 40: 60%) or whose as-of
/// value is NULL (`t.a`: 10%); an inner one keeps the right input's fractions.
#[test]
fn a_left_as_of_join_gains_its_unmatched_fraction_as_nulls() {
    let estimated = |sql: &str| {
        let options = krishiv_sql::ParserOptions {
            asof_join: true,
            ..krishiv_sql::ParserOptions::default()
        };
        let plan = krishiv_sql::parse_and_lower(sql, &options, SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let plan = block_on(DefaultAnalyzer.analyze(&plan, &ctx()))
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
            .plan;
        let stats = PlanStats::compute(plan.root(), &fixture());
        let node = find(plan.root(), |p| matches!(p.node, PlanNode::AsOfJoin { .. }));
        Estimated { stats, node }
    };
    let by_key = |kind: &str| {
        estimated(&format!(
            "SELECT * FROM t {kind} ASOF JOIN u MATCH_CONDITION (t.b >= u.v) ON t.a = u.k"
        ))
    };
    let left = by_key("LEFT");
    close(left.col("v").null_frac, 0.6, "v: keys u lacks");
    close(
        left.col("k").null_frac,
        0.6 + 0.4 * 0.1,
        "k: its own nulls too",
    );
    close(left.col("a").null_frac, 0.1, "the left side keeps its own");
    close(left.rows(), 1000.0, "every left row");
    let inner = by_key("");
    close(inner.col("v").null_frac, 0.0, "inner: v");
    close(inner.col("k").null_frac, 0.1, "inner: k");
    let by_value =
        estimated("SELECT * FROM t LEFT ASOF JOIN u MATCH_CONDITION (t.a >= u.v) ON t.b = u.k");
    close(
        by_value.col("v").null_frac,
        0.1,
        "NULL as-of values match nothing",
    );
}

/// Spark's leaf statistics: `OneRowRelation` is one row
/// (`basicLogicalOperators.scala:2154`), so an inline table (an `Expand` over
/// it) is one row per `VALUES` row; `Range` is exact (`:1121-1135`).
/// Without these a 4-row `VALUES` was costed as 4,000,000 rows and never
/// broadcast (`research/p3/hash-join-match-order.md`).
#[test]
fn one_row_relation_inline_tables_and_ranges_are_exact() {
    let e = Estimated::of("SELECT 1", |p| matches!(p.node, PlanNode::OneRowRelation));
    close(e.rows(), 1.0, "OneRowRelation");
    let e = Estimated::of(
        "SELECT * FROM VALUES (0, 0), (0, 1), (1, 0), (1, 1) AS z(c, n)",
        |p| matches!(p.node, PlanNode::Expand { .. }),
    );
    close(e.rows(), 4.0, "inline table");

    let range = |sql: &str| Estimated::of(sql, |p| matches!(p.node, PlanNode::Range { .. }));
    let e = range("SELECT * FROM range(10)");
    close(e.rows(), 10.0, "range(10)");
    let id = e.col("id");
    assert!(id.ndv_known(), "{id:?}");
    close(id.ndv, 10.0, "ndv");
    assert_eq!((id.min, id.max, id.null_frac), (Some(0.0), Some(9.0), 0.0));
    let e = range("SELECT * FROM range(0, 10, 3)");
    close(e.rows(), 4.0, "step 3");
    let id = e.col("id");
    assert_eq!((id.min, id.max), (Some(0.0), Some(9.0)));
    let e = range("SELECT * FROM range(10, 0, -3)");
    close(e.rows(), 4.0, "step -3");
    let id = e.col("id");
    assert_eq!((id.min, id.max), (Some(1.0), Some(10.0)));
    let e = range("SELECT * FROM range(5, 0)");
    close(e.rows(), 0.0, "empty");
    // A step past the end: one element.
    let e = range("SELECT * FROM range(3, 10, 100)");
    close(e.rows(), 1.0, "one element");
    let id = e.col("id");
    assert_eq!((id.min, id.max), (Some(3.0), Some(3.0)));
    // The full i64 span has more elements than an i64 holds: no bounds, as Spark.
    let e = range("SELECT * FROM range(-9223372036854775808, 9223372036854775807)");
    close(e.rows(), 1.844_674_407_370_955e19, "full span");
    let id = e.col("id");
    assert_eq!((id.min, id.max), (None, None));
    // Descending at the i64 limit: (MIN - MAX) / -2 rounds up to 2^63, more than an i64.
    let e = range("SELECT * FROM range(9223372036854775807, -9223372036854775808, -2)");
    close(e.rows(), 9.223_372_036_854_776e18, "descending span");
    assert_eq!((e.col("id").min, e.col("id").max), (None, None));
    // Descending near the limit with a count that fits: the last value (MIN + 1) is computed
    // without overflow and both bounds are kept (f64 cannot tell them apart at this scale).
    let e = range("SELECT * FROM range(-9223372036854775805, -9223372036854775808, -1)");
    close(e.rows(), 3.0, "descending near MIN");
    let id = e.col("id");
    assert!(id.min.is_some() && id.min <= id.max, "{id:?}");
    // Descending, small: the last value is the minimum.
    let e = range("SELECT * FROM range(-10, -13, -1)");
    let id = e.col("id");
    assert_eq!((id.min, id.max), (Some(-12.0), Some(-10.0)));
}

/// A recursive CTE's reference is unknown, as Spark's `UnionLoopRef.computeStats`
/// (`defaultSizeInBytes`, `cteOperators.scala:86`): estimated by default and not counted as
/// resting on statistics, so statistics-gated rules do not treat it as measured.
#[test]
fn a_recursive_reference_is_not_from_statistics() {
    let e = Estimated::of(
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
        |p| matches!(p.node, PlanNode::UnionLoopRef { .. }),
    );
    let est = e.stats.get(&e.node).unwrap();
    assert!(!est.from_statistics, "{est:?}");
}
