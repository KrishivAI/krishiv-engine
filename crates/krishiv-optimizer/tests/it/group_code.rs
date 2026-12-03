// SPDX-License-Identifier: Apache-2.0
//! `GroupKeyCode` (design P2b D2): an aggregate's group keys from one
//! dimension travel as one integer code. First the fence it relies on: a
//! `Shift` the optimizer did not make stays, filters cross it, and join
//! ordering does not look through it.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_optimizer::{
    ColumnStats, Options, Statistics, TableStats, optimize_traced_with_options, optimize_with,
    optimize_with_options,
};
use krishiv_plan::analyzer::{MemoryCatalog, TableColumn};
use krishiv_plan::{LogicalPlan, Plan, PlanNode, ReadSource, Scan};

use crate::support::eval::{Db, V};
use crate::support::{self, AllDistinct, Rng, data, eval};

/// `plan` with every scan of `table` under a `Shift` of offset 0.
fn shift_scans(plan: &Plan, table: &str) -> Plan {
    let root = Arc::clone(plan.root())
        .transform_up(&mut |p: Arc<LogicalPlan>| {
            let wrap = matches!(&p.node, PlanNode::Scan(s) if s.output.first().is_some_and(|_| {
                matches!(&s.source, krishiv_plan::ReadSource::Table { name, .. } if name.last().is_some_and(|n| n == table))
            }));
            Ok::<_, std::convert::Infallible>(if wrap {
                Arc::new(LogicalPlan::new(PlanNode::Shift {
                    input: p,
                    offset: 0,
                }))
            } else {
                p
            })
        })
        .unwrap();
    Plan::try_new(root).unwrap()
}

/// The fence D2 builds `D_c` with (design §2.3 "Fence"): a `Shift` of offset
/// 0 the optimizer did not make is kept through every batch (Tidy
/// included), a filter on its columns moves below it, and an optimized plan
/// with it is a fixed point.
#[test]
fn a_shift_the_optimizer_did_not_make_is_kept_and_filters_cross_it() {
    let ctx = support::ctx();
    let sql = "SELECT t.a, u.d FROM t JOIN u ON t.a = u.a WHERE u.d = 'x'";
    let plan = shift_scans(&support::resolve(sql, &ctx), "u");
    let optimized = optimize_with(&plan, &AllDistinct).unwrap();
    let text = optimized.root().to_string();
    let shift = text
        .lines()
        .position(|l| l.contains("Shift"))
        .unwrap_or_else(|| panic!("the Shift is gone:\n{text}"));
    let filter = text
        .lines()
        .position(|l| l.contains("Filter") && l.contains("d#"))
        .unwrap_or_else(|| panic!("no filter on d:\n{text}"));
    assert!(filter > shift, "the filter stays above the Shift:\n{text}");
    let again = optimize_with(&optimized, &AllDistinct).unwrap();
    assert!(again.structurally_eq(&optimized), "{}", again.root());
    let db = data::small(3);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
}

/// Join ordering treats a `Shift` as one input: the join under it stays
/// under it.
#[test]
fn join_ordering_does_not_look_through_a_shift() {
    let ctx = support::ctx();
    let sql = "SELECT t.a, x.d FROM t JOIN (SELECT u.a, u.d FROM u JOIN t AS v ON u.a = v.a) AS x ON t.a = x.a";
    let resolved = support::resolve(sql, &ctx);
    // Wrap the derived table's join in a Shift of offset 0.
    let root = Arc::clone(resolved.root())
        .transform_up(&mut |p: Arc<LogicalPlan>| {
            let wrap = matches!(&p.node, PlanNode::SubqueryAlias { alias, .. } if alias == "x");
            Ok::<_, std::convert::Infallible>(if wrap {
                Arc::new(LogicalPlan::new(PlanNode::Shift {
                    input: p,
                    offset: 0,
                }))
            } else {
                p
            })
        })
        .unwrap();
    let plan = Plan::try_new(root).unwrap();
    let optimized = optimize_with(&plan, &AllDistinct).unwrap();
    let text = optimized.root().to_string();
    let shift = text
        .lines()
        .position(|l| l.contains("Shift"))
        .unwrap_or_else(|| panic!("the Shift is gone:\n{text}"));
    let joins: Vec<usize> = text
        .lines()
        .enumerate()
        .filter(|(_, l)| l.contains("Join Inner"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(joins.len(), 2, "{text}");
    assert!(joins[0] < shift && shift < joins[1], "{text}");
    let again = optimize_with(&optimized, &AllDistinct).unwrap();
    assert!(again.structurally_eq(&optimized), "{}", again.root());
    let db = data::small(5);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
}

/// `f` a fact, `d` and `e` dimensions:
/// `f(fk int, ek2 int, x int, y string, k2 int)`,
/// `d(dk int, g1 string, g2 string, g3 int, gd double, gl string collate UTF8_LCASE, dyear int)`,
/// `e(ek int, h1 string, h2 string)`.
const TABLES: &[(&str, &[(&str, &str)])] = &[
    (
        "f",
        &[
            ("fk", "int"),
            ("ek2", "int"),
            ("x", "int"),
            ("y", "string"),
            ("k2", "int"),
        ],
    ),
    (
        "d",
        &[
            ("dk", "int"),
            ("g1", "string"),
            ("g2", "string"),
            ("g3", "int"),
            ("gd", "double"),
            ("gl", "string collate UTF8_LCASE"),
            ("dyear", "int"),
        ],
    ),
    ("e", &[("ek", "int"), ("h1", "string"), ("h2", "string")]),
];

fn catalog() -> MemoryCatalog {
    let mut cat = MemoryCatalog::new("spark_catalog");
    for (name, cols) in TABLES {
        let columns = cols
            .iter()
            .map(|(c, t)| TableColumn {
                name: (*c).to_owned(),
                data_type: krishiv_types::parse_data_type(t).unwrap(),
                nullable: true,
                char_varchar: None,
            })
            .collect();
        cat = cat.with_table(&["default"], name, columns, None);
    }
    cat
}

/// Row counts and distinct counts by table; a column not listed has as many
/// distinct values as rows, `None` an unknown count.
#[derive(Debug, Clone)]
struct Stats(HashMap<&'static str, (u64, HashMap<&'static str, Option<u64>>)>);

impl Stats {
    /// `f` 1M rows (1,000 values of `fk` and of `ek2`), `d` 1,000 (10 values
    /// of `g1`, `g2`), `e` 1,000 (10 of `h1`, `h2`).
    fn new() -> Self {
        let mut s = Self(HashMap::new());
        s.0.insert("f", (1_000_000, HashMap::new()));
        s.0.insert("d", (1_000, HashMap::new()));
        s.0.insert("e", (1_000, HashMap::new()));
        for (t, c) in [("d", "g1"), ("d", "g2"), ("e", "h1"), ("e", "h2")] {
            s.set(t, c, Some(10));
        }
        // A fact's foreign keys hold at most the dimension's keys.
        s.set("f", "fk", Some(1_000)).set("f", "ek2", Some(1_000));
        s.set("d", "dyear", Some(5));
        s.set("f", "k2", Some(10));
        s
    }

    fn set(&mut self, table: &'static str, col: &'static str, ndv: Option<u64>) -> &mut Self {
        self.0.get_mut(table).unwrap().1.insert(col, ndv);
        self
    }

    fn rows(&mut self, table: &'static str, rows: u64) -> &mut Self {
        self.0.get_mut(table).unwrap().0 = rows;
        self
    }
}

impl Statistics for Stats {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return None;
        };
        let (rows, ndv) = self.0.get(name.last()?.as_str())?;
        let columns = scan.output.iter().map(|c| {
            let distinct = ndv.get(c.name.as_str()).copied().unwrap_or(Some(*rows));
            let stats = ColumnStats {
                distinct,
                nulls: Some(0),
                ..ColumnStats::default()
            };
            (c.name.clone(), stats)
        });
        Some(TableStats {
            rows: *rows,
            columns: columns.collect(),
        })
    }
}

/// Small data: `d` repeats join keys with different group keys (the review's
/// counter-example to a code from the join key) and holds null keys; some
/// `f` rows match nothing.
fn db(seed: u64) -> Db {
    let mut r = Rng(seed | 1);
    let mut db = Db::default();
    let maybe = |r: &mut Rng, v: V| if r.range(0, 6) == 0 { V::Null } else { v };
    let word = |r: &mut Rng, w: &[&str]| V::Str(r.pick(w).into());
    let mut d = Vec::new();
    for i in 0..14 {
        let dk = V::int(i % 9);
        let g1 = word(&mut r, &["a", "b", "c"]);
        let g1 = maybe(&mut r, g1);
        let g2 = word(&mut r, &["p", "q"]);
        let g2 = maybe(&mut r, g2);
        let gl = word(&mut r, &["k", "K", "m"]);
        d.push(vec![
            dk,
            g1,
            g2,
            V::int(r.range(0, 2)),
            V::int(r.range(0, 2)),
            gl,
            V::int(r.range(2000, 2002)),
        ]);
    }
    let mut f = Vec::new();
    for _ in 0..40 {
        let y = word(&mut r, &["a", "b", "z"]);
        let d = V::int(r.range(0, 10));
        f.push(vec![
            maybe(&mut r, d),
            V::int(r.range(0, 7)),
            V::int(r.range(1, 9)),
            y,
            V::int(r.range(0, 3)),
        ]);
    }
    let mut e = Vec::new();
    for i in 0..8 {
        let h1 = word(&mut r, &["u", "v"]);
        let h2 = word(&mut r, &["s", "t", "w"]);
        e.push(vec![V::int(i), maybe(&mut r, h1), h2]);
    }
    for (name, rows) in [("d", d), ("f", f), ("e", e)] {
        let cols = TABLES.iter().find(|t| t.0 == name).unwrap().1;
        db.tables.insert(
            name.to_owned(),
            (cols.iter().map(|c| c.0.to_owned()).collect(), rows),
        );
    }
    db
}

/// What `GroupKeyCode` said and the plan, with the rule on; checks that the
/// output is kept, the plan is a fixed point, and that it returns the rows of
/// the unoptimised plan and of the plan optimised with the rule off.
fn run(sql: &str, stats: &Stats) -> (String, Vec<String>) {
    run_checked(sql, stats, true)
}

/// [`run`], comparing rows only when `rows` (the reference interpreter groups
/// a collated string by its value, not by its collation key).
fn run_checked(sql: &str, stats: &Stats, rows: bool) -> (String, Vec<String>) {
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let (optimized, steps) =
        optimize_traced_with_options(&plan, stats, &Options::default()).unwrap();
    assert_eq!(
        optimized.root().resolved_output(),
        plan.root().resolved_output(),
        "{sql}: the output keeps its attributes"
    );
    let again = optimize_with(&optimized, stats).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: a fixed point\n{}\nagain:\n{}",
        optimized.root(),
        again.root()
    );
    let off = support::options(|o| o.group_key_code = false);
    let without = optimize_with_options(&plan, stats, &off).unwrap();
    if !rows {
        // Unchecked rows only where the rule leaves the plan alone.
        assert!(
            without.structurally_eq(&optimized),
            "{sql}: the rule changed a plan whose rows are not compared\n{}",
            optimized.root()
        );
    }
    for seed in [3, 11, 29].into_iter().filter(|_| rows) {
        let db = db(seed);
        let want = eval::rows(&db, plan.root());
        assert_eq!(
            eval::rows(&db, optimized.root()),
            want,
            "{sql} (seed {seed})"
        );
        assert_eq!(
            eval::rows(&db, without.root()),
            want,
            "{sql} off (seed {seed})"
        );
    }
    let notes = steps
        .into_iter()
        .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
        .map(|s| s.note)
        .collect();
    (optimized.root().to_string(), notes)
}

fn coded(text: &str) -> bool {
    text.contains("krishiv_group_code")
}

/// Dimension keys that nothing reads on the way are coded: the aggregate
/// groups by the code alone, and the keys come back from the dictionary.
#[test]
fn single_dimension_keys_travel_as_one_code() {
    let (text, notes) = run(
        "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2",
        &Stats::new(),
    );
    assert!(coded(&text), "{notes:?}\n{text}");
    assert!(notes[0].starts_with("coded [g1, g2]"), "{notes:?}");
    insta::assert_snapshot!(text);
}

/// A key read by a cross-table condition, or by an aggregate call, stays
/// carried, and the aggregate still groups by the code; the other key is
/// dropped.
#[test]
fn keys_read_on_the_way_stay_carried() {
    for (name, sql) in [
        (
            "condition",
            "SELECT g1, g2, count(*) AS n FROM f JOIN d ON fk = dk AND g2 <> y GROUP BY g1, g2",
        ),
        (
            "call",
            "SELECT g1, g2, count(DISTINCT g2) AS n FROM f JOIN d ON fk = dk GROUP BY g1, g2",
        ),
    ] {
        let (text, notes) = run(sql, &Stats::new());
        assert!(coded(&text), "{notes:?}\n{text}");
        assert!(notes[0].contains("20 key bytes dropped"), "{notes:?}");
        insta::assert_snapshot!(format!("keys_read_on_the_way_{name}"), text);
    }
}

/// An output over keys moves above the decode join.
#[test]
fn outputs_over_keys_move_to_the_top() {
    let (text, notes) = run(
        "SELECT upper(g1) AS u, g2, k2, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2, k2",
        &Stats::new(),
    );
    assert!(coded(&text), "{notes:?}\n{text}");
    insta::assert_snapshot!(text);
}

/// Refusals, each with its reason in `EXPLAIN VERBOSE`; every plan returns the
/// rows of the unoptimised one.
#[test]
fn refusals_say_why() {
    let base = Stats::new();
    let cases: Vec<(&str, Stats, &str)> = vec![
        (
            "SELECT g1, gd, count(*) FROM f JOIN d ON fk = dk GROUP BY g1, gd",
            base.clone(),
            "gd is of type double",
        ),
        (
            "SELECT dk, g1, g2, count(*) FROM f JOIN d ON fk = dk GROUP BY dk, g1, g2",
            base.clone(),
            "dk is a group key and its join's key",
        ),
        (
            "SELECT g1, g2, count(*) FROM f LEFT JOIN (SELECT * FROM e JOIN d ON ek = dk) z ON f.fk = z.ek GROUP BY g1, g2",
            base.clone(),
            "null-padded side",
        ),
        (
            "SELECT g1, g2, count(*) FROM f FULL JOIN d ON fk = dk GROUP BY g1, g2",
            base.clone(),
            "null-padded side",
        ),
        (
            "SELECT g1, g2, count(*) FROM f JOIN d ON fk = dk GROUP BY g1, g2",
            {
                let mut s = base.clone();
                s.set("d", "g1", None);
                s
            },
            "the distinct count of g1 is a guess",
        ),
        (
            "SELECT g1, g2, count(*) FROM f JOIN d ON fk = dk GROUP BY g1, g2",
            {
                let mut s = base.clone();
                s.set("d", "g1", Some(1_000))
                    .set("d", "g2", Some(1_000))
                    .rows("f", 3_000);
                s
            },
            "too many groups",
        ),
        (
            "SELECT g1, g2, count(*) FROM f JOIN d ON fk = dk GROUP BY g1, g2",
            {
                let mut s = base.clone();
                s.rows("d", 600_000);
                s
            },
            "the dimension is too large",
        ),
        (
            "SELECT g1, g2, count(*) FROM f JOIN (SELECT * FROM d LIMIT 100) z ON fk = dk GROUP BY g1, g2",
            base.clone(),
            "do not come from a scan with filters",
        ),
        (
            "SELECT g3, count(*) FROM f JOIN d ON fk = dk GROUP BY g3",
            base,
            "4 bytes wide",
        ),
    ];
    for (sql, stats, why) in cases {
        let (text, notes) = run(sql, &stats);
        assert!(!coded(&text), "{sql}\n{text}");
        assert!(
            notes.iter().any(|n| n.contains(why)),
            "{sql}: want {why:?} in {notes:?}"
        );
    }
}

/// Two dimensions that qualify are both coded in one pass (TPC-DS q47's
/// `item` and `store`): the aggregate groups by the two codes (and a key of
/// the fact beside them), each decoded by its own join above it; the plan is
/// a fixed point and returns the same rows (`run`).
#[test]
fn two_dimensions_are_coded_in_one_pass() {
    for sql in [
        "SELECT g1, g2, h1, h2, count(*) AS n FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
         GROUP BY g1, g2, h1, h2",
        "SELECT h2, g1, k2, g2, h1, sum(x) AS s FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
         GROUP BY g1, g2, h1, h2, k2 ORDER BY s",
    ] {
        let (text, notes) = run(sql, &Stats::new());
        assert_eq!(notes.len(), 1, "{sql}: {notes:?}");
        assert!(
            notes[0].starts_with("coded [") && notes[0].matches("coded [").count() == 2,
            "{sql}: {notes:?}"
        );
        let agg = text
            .lines()
            .find(|l| l.contains("Aggregate [krishiv_group_code"))
            .unwrap_or_else(|| panic!("{sql}\n{text}"));
        assert!(agg.matches("krishiv_group_code#").count() >= 2, "{agg}");
        assert!(!agg.contains("g1#") && !agg.contains("h1#"), "{agg}");
    }
}

/// Grouping sets and collated keys are not plain column keys at this point:
/// nothing is coded. (Rows are compared for the rollup only: the reference
/// interpreter has no collation-aware grouping.)
#[test]
fn grouping_sets_and_collated_keys_are_left_alone() {
    for (sql, rows) in [
        (
            "SELECT g1, g2, count(*) FROM f JOIN d ON fk = dk GROUP BY ROLLUP(g1, g2)",
            true,
        ),
        (
            "SELECT gl, g1, count(*) FROM f JOIN d ON fk = dk GROUP BY gl, g1",
            false,
        ),
    ] {
        let (text, notes) = run_checked(sql, &Stats::new(), rows);
        assert!(!coded(&text), "{sql}: {notes:?}\n{text}");
        if !rows {
            assert!(
                notes
                    .iter()
                    .any(|n| n.contains("gl is a collated string, grouped by its collation key")),
                "{sql}: {notes:?}"
            );
        }
    }
}

/// A filter of `D` that can raise under ANSI (a string cast to `int`) is not
/// read twice: refused. (Rows not compared: the reference interpreter does
/// not raise.)
#[test]
fn a_dimension_filter_that_can_raise_is_refused() {
    let sql = "SELECT g1, g2, count(*) FROM f JOIN (SELECT * FROM d WHERE CAST(g1 AS INT) > 0) z \
               ON fk = dk GROUP BY g1, g2";
    let (text, notes) = run_checked(sql, &Stats::new(), false);
    assert!(!coded(&text), "{notes:?}\n{text}");
    assert!(
        notes.iter().any(|n| n.contains("a filter that can raise")),
        "{notes:?}"
    );
}

/// `D` on the preserved side of an outer join above its own join: coded, with
/// the data's null keys (a real null group) and without them.
#[test]
fn an_outer_join_above_the_dimension_keeps_the_code() {
    for sql in [
        "SELECT g1, g2, count(*) AS n, sum(x) AS s, count(h1) AS h \
         FROM f JOIN d ON fk = dk LEFT JOIN e ON ek2 = ek GROUP BY g1, g2",
        "SELECT g1, g2, count(*) AS n, sum(x) AS s, count(h1) AS h \
         FROM f JOIN d ON fk = dk LEFT JOIN e ON ek2 = ek \
         WHERE g1 IS NOT NULL AND g2 IS NOT NULL GROUP BY g1, g2",
    ] {
        let (text, notes) = run(sql, &Stats::new());
        assert!(coded(&text), "{sql}: {notes:?}\n{text}");
    }
}

/// Mixed keys from a second dimension (design section 2.2 2, a q03-like
/// report): `e` is refused (too large), `d` is coded, and the aggregate
/// groups by `(code, h1)`.
#[test]
fn a_second_dimension_key_stays_beside_the_code() {
    let mut stats = Stats::new();
    stats.rows("e", 600_000);
    let (text, notes) = run(
        "SELECT g1, g2, h1, count(*) AS n FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
         GROUP BY g1, g2, h1",
        &stats,
    );
    assert!(coded(&text), "{notes:?}\n{text}");
    assert!(
        text.lines()
            .any(|l| l.contains("Aggregate [krishiv_group_code") && l.contains("h1#")),
        "{text}"
    );
}

/// With a session configuration `ShareCte` turns both reads of `dict` into
/// `CteRef`s of one `WITH` definition; a second optimization sees the code
/// through them ("already a code") and returns the plan unchanged.
#[test]
fn shared_dictionaries_stay_a_fixed_point() {
    let ctx = support::ctx_over(catalog());
    let mut config = krishiv_common::config::Config::new();
    // Off by default until its timed A/B passes.
    config
        .set("krishiv.optimizer.groupKeyCode", "true")
        .unwrap();
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let mut mixed = Stats::new();
    mixed.rows("e", 600_000);
    for (sql, stats) in [
        (
            "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2",
            Stats::new(),
        ),
        (
            "SELECT g1, g2, h1, count(*) AS n FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
             GROUP BY g1, g2, h1",
            mixed,
        ),
    ] {
        let plan = support::resolve(sql, &ctx);
        let (once, _) =
            krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &config).unwrap();
        let text = once.root().to_string();
        assert!(coded(&text) && text.contains("CteRef"), "{sql}\n{text}");
        let (twice, steps) =
            krishiv_optimizer::optimize_traced_with_udfs(&once, &stats, &udfs, &config).unwrap();
        assert!(
            twice.structurally_eq(&once),
            "{sql}\n{text}\nagain:\n{}",
            twice.root()
        );
        assert!(
            steps
                .iter()
                .any(|s| s.rule == "GroupKeyCode" && s.note.contains("already a code")),
            "{sql}"
        );
        for seed in [3, 11] {
            let db = db(seed);
            assert_eq!(
                eval::rows(&db, once.root()),
                eval::rows(&db, plan.root()),
                "{sql} (seed {seed})"
            );
        }
    }
}

/// `krishiv.experimental.groupKeyCodeForce` (a measurement switch) codes an
/// aggregate whose key's distinct count is a guess, which the statistics test
/// refuses, and the rows stay the same.
#[test]
fn forcing_codes_past_a_guessed_distinct_count() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let mut stats = Stats::new();
    stats.set("d", "g1", None);
    let sql = "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2";
    let plan = support::resolve(sql, &ctx);
    let mut on = krishiv_common::config::Config::new();
    on.set("krishiv.optimizer.groupKeyCode", "true").unwrap();
    let (refused, steps) =
        krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &on).unwrap();
    assert!(!coded(&refused.root().to_string()));
    assert!(steps.iter().any(|s| s.note.contains("is a guess")));
    let mut forced = krishiv_common::config::Config::new();
    forced
        .set("krishiv.experimental.groupKeyCodeForce", "true")
        .unwrap();
    let (once, steps) =
        krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &forced).unwrap();
    let text = once.root().to_string();
    assert!(coded(&text), "{text}");
    assert!(steps.iter().any(|s| s.note.contains("(forced)")));
    for seed in [3, 11] {
        let db = db(seed);
        assert_eq!(
            eval::rows(&db, once.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// Forcing asks only the shape: an input without table statistics, which the
/// statistics test refuses, is coded too, and the rows stay the same.
#[test]
fn forcing_codes_an_input_without_statistics() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let sql = "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2";
    let plan = support::resolve(sql, &ctx);
    let mut on = krishiv_common::config::Config::new();
    on.set("krishiv.optimizer.groupKeyCode", "true").unwrap();
    let (refused, steps) = krishiv_optimizer::optimize_traced_with_udfs(
        &plan,
        &krishiv_optimizer::NoStatistics,
        &udfs,
        &on,
    )
    .unwrap();
    assert!(!coded(&refused.root().to_string()));
    assert!(steps.iter().any(|s| s.note.contains("no statistics")));
    let mut forced = krishiv_common::config::Config::new();
    forced
        .set("krishiv.experimental.groupKeyCodeForce", "true")
        .unwrap();
    let (once, steps) = krishiv_optimizer::optimize_traced_with_udfs(
        &plan,
        &krishiv_optimizer::NoStatistics,
        &udfs,
        &forced,
    )
    .unwrap();
    let text = once.root().to_string();
    assert!(coded(&text), "{text}");
    assert!(steps.iter().any(|s| s.note.contains("(forced)")));
    for seed in [3, 11] {
        let db = db(seed);
        assert_eq!(
            eval::rows(&db, once.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// TPC-H q21 groups by `s_name` behind `EXISTS` / `NOT EXISTS`, which keep
/// a small part of their input: the gate reads the semi and anti joins as
/// estimated (only a null-aware `NOT IN` is read through), and refuses.
#[test]
fn tpch_q21_is_refused() {
    let ctx = support::ctx();
    let stats = crate::join_order::fixture();
    let plan = support::resolve(&support::tpch_sql(21), &ctx);
    let (optimized, steps) =
        optimize_traced_with_options(&plan, &stats, &Options::default()).unwrap();
    let notes: Vec<String> = steps
        .into_iter()
        .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
        .map(|s| s.note)
        .collect();
    assert!(!coded(&optimized.root().to_string()), "{notes:?}");
    assert!(notes.iter().any(|n| n.contains("[s_name]")), "{notes:?}");
}

/// TPC-H q16 at SF10 statistics (design section 4: NDV ratio ~4.3, rows ~4):
/// `p_brand, p_type, p_size` travel as one code through the anti join.
#[test]
fn tpch_q16_codes_its_part_keys() {
    let ctx = support::ctx();
    let stats = crate::join_order::fixture();
    let plan = support::resolve(&support::tpch_sql(16), &ctx);
    let (optimized, steps) =
        optimize_traced_with_options(&plan, &stats, &Options::default()).unwrap();
    let notes: Vec<String> = steps
        .into_iter()
        .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
        .map(|s| s.note)
        .collect();
    let text = optimized.root().to_string();
    assert!(coded(&text), "{notes:?}\n{text}");
    let again = optimize_with(&optimized, &stats).unwrap();
    assert!(again.structurally_eq(&optimized), "{}", again.root());
    let db = data::tpch(7, 150);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
    insta::assert_snapshot!(text);
}

/// The notes `EagerAggregate` left and the plan, with every rule on.
fn eager_notes(sql: &str) -> (Plan, Vec<String>) {
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let (optimized, steps) =
        optimize_traced_with_options(&plan, &Stats::new(), &Options::default()).unwrap();
    let notes = steps
        .into_iter()
        .filter(|s| s.rule == "EagerAggregate" && !s.note.is_empty())
        .map(|s| s.note)
        .collect();
    (optimized, notes)
}

/// An aggregate both rules accept (its dimension carries only the inferred `isnotnull` on its
/// join key, which eager aggregation reads as whole since study 54's F-C1): eager aggregation
/// yields, `GroupKeyCode` codes it, and the plan is the one optimized with eager aggregation off.
#[test]
fn eager_aggregation_yields_an_aggregate_group_key_code_takes() {
    let sql = "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2";
    let (on, notes) = eager_notes(sql);
    assert!(
        notes
            .iter()
            .any(|n| n == "not applied: GroupKeyCode takes the aggregate"),
        "{notes:?}\n{}",
        on.root()
    );
    let text = on.root().to_string();
    assert!(coded(&text), "{notes:?}\n{text}");
    assert!(!text.contains("PartialAggregate"), "{text}");
    let ctx = support::ctx_over(catalog());
    let plan = support::resolve(sql, &ctx);
    let off = optimize_with_options(
        &plan,
        &Stats::new(),
        &support::options(|o| {
            o.eager_aggregation = false;
        }),
    )
    .unwrap();
    assert!(
        off.structurally_eq(&on),
        "{}\neager off:\n{}",
        on.root(),
        off.root()
    );
    // And without the yield's beneficiary, eager aggregation takes the same aggregate.
    let uncoded = optimize_with_options(
        &plan,
        &Stats::new(),
        &support::options(|o| {
            o.group_key_code = false;
        }),
    )
    .unwrap();
    assert!(
        uncoded.root().to_string().contains("PartialAggregate"),
        "{}",
        uncoded.root()
    );
}

/// Where `GroupKeyCode` refuses (a floating-point key), eager aggregation does not yield and
/// takes the aggregate below the join.
#[test]
fn eager_aggregation_takes_an_aggregate_group_key_code_refuses() {
    let sql = "SELECT g1, gd, count(*) AS n FROM f JOIN d ON fk = dk GROUP BY g1, gd";
    let (on, notes) = eager_notes(sql);
    assert!(
        !notes.iter().any(|n| n.contains("GroupKeyCode takes")),
        "{notes:?}"
    );
    let text = on.root().to_string();
    assert!(!coded(&text), "{text}");
    assert!(text.contains("PartialAggregate"), "{notes:?}\n{text}");
    run(sql, &Stats::new());
}

/// The multi-dimension mode (`krishiv.optimizer.groupKeyCode` off,
/// `krishiv.optimizer.groupKeyCodeMultiDimension` on; design P2b D2 §8)
/// codes only aggregates where two or more dimensions qualify, then all of
/// them; an aggregate with one is refused with a note; with both keys off
/// (the default) nothing is coded. Rows stay the same.
#[test]
fn the_multi_dimension_mode_codes_only_aggregates_with_two_dimensions() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let stats = Stats::new();
    let two = "SELECT g1, g2, h1, h2, count(*) AS n FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
               GROUP BY g1, g2, h1, h2";
    let one = "SELECT g1, g2, count(*) AS n, sum(x) AS s FROM f JOIN d ON fk = dk GROUP BY g1, g2";
    let mut multi = krishiv_common::config::Config::new();
    multi
        .set("krishiv.optimizer.groupKeyCodeMultiDimension", "true")
        .unwrap();
    // With one qualifying dimension the mode does not code, so eager aggregation does not
    // yield (`eager::Yield`) and pre-aggregates below the join, which the code then refuses for
    // the smaller input instead; off here, the mode's own refusal is the note.
    let mut multi_alone = multi.clone();
    multi_alone
        .set("krishiv.optimizer.eagerAggregation", "false")
        .unwrap();
    let off = krishiv_common::config::Config::new();
    for (sql, config, want) in [
        (two, &multi, Some(2)),
        (one, &multi_alone, None),
        (two, &off, Some(0)),
    ] {
        let plan = support::resolve(sql, &ctx);
        let (once, steps) =
            krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, config).unwrap();
        let text = once.root().to_string();
        let notes: Vec<_> = steps
            .iter()
            .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
            .map(|s| s.note.clone())
            .collect();
        match want {
            Some(n) => {
                assert_eq!(coded(&text), n > 0, "{sql}: {notes:?}\n{text}");
                if n > 0 {
                    assert_eq!(notes.len(), 1, "{sql}: {notes:?}");
                    assert_eq!(notes[0].matches("coded [").count(), n, "{notes:?}");
                } else {
                    assert!(notes.is_empty(), "{sql}: {notes:?}");
                }
            }
            None => {
                assert!(!coded(&text), "{sql}: {notes:?}\n{text}");
                assert!(
                    notes.iter().any(|n| n.contains(
                        "1 dimension qualifies (krishiv.optimizer.groupKeyCodeMultiDimension \
                         codes 2 or more)"
                    )),
                    "{sql}: {notes:?}"
                );
            }
        }
        let (twice, _) =
            krishiv_optimizer::optimize_traced_with_udfs(&once, &stats, &udfs, config).unwrap();
        assert!(twice.structurally_eq(&once), "{sql}: a fixed point");
        for seed in [3, 11] {
            let db = db(seed);
            assert_eq!(
                eval::rows(&db, once.root()),
                eval::rows(&db, plan.root()),
                "{sql} (seed {seed})"
            );
        }
    }
}

/// No TPC-H aggregate groups by keys of two dimensions that qualify, so the
/// multi-dimension mode codes none of the 22 queries (q10, coded with the key on,
/// was 1.25x at SF100; design §8).
#[test]
fn the_multi_dimension_mode_codes_no_tpch_query() {
    let ctx = support::ctx();
    let stats = crate::join_order::fixture();
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let mut multi = krishiv_common::config::Config::new();
    multi
        .set("krishiv.optimizer.groupKeyCodeMultiDimension", "true")
        .unwrap();

    for q in 1..=22 {
        let plan = support::resolve(&support::tpch_sql(q), &ctx);
        let (optimized, steps) =
            krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &multi).unwrap();
        let notes: Vec<String> = steps
            .into_iter()
            .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
            .map(|s| s.note)
            .collect();
        assert!(!coded(&optimized.root().to_string()), "q{q}: {notes:?}");
        // q16 codes its `part` keys with the key on (`tpch_q16_codes_its_part_keys`):
        // here the one dimension is refused by name.
        if q == 16 {
            assert!(
                notes.iter().any(|n| n.contains(
                    "1 dimension qualifies (krishiv.optimizer.groupKeyCodeMultiDimension \
                     codes 2 or more)"
                )),
                "q16: {notes:?}"
            );
        }
    }
}

/// The cost lines (design §8, from the TPC-DS SF10 A/Bs): a dimension with
/// more than 100,000 groups (q24's `customer`) is coded in neither mode, nor
/// an input too small to pay for the added operators (q40). The key-bytes
/// line is 16 MiB where each dimension is coded on its own and 256 KiB in the
/// multi-dimension mode, so a mid-size input (q98, q37, TPC-H q10) is coded
/// only there. All or none: with one of two dimensions refused, the multi
/// mode leaves the aggregate as it is.
#[test]
fn the_cost_lines_refuse_many_groups_and_small_inputs() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let sql = "SELECT g1, g2, h1, h2, count(*) AS n FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek \
               GROUP BY g1, g2, h1, h2";
    let mut many = Stats::new();
    many.rows("e", 400_000)
        .set("e", "h1", Some(400))
        .set("e", "h2", Some(400));
    let mut small = Stats::new();
    small.rows("f", 3_000);
    // 100,000 rows times 40 key bytes: 4 MB.
    let mut mid = Stats::new();
    mid.rows("f", 100_000);
    let mut multi = krishiv_common::config::Config::new();
    multi
        .set("krishiv.optimizer.groupKeyCodeMultiDimension", "true")
        .unwrap();
    let mut one = krishiv_common::config::Config::new();
    one.set("krishiv.optimizer.groupKeyCode", "true").unwrap();
    let plan = support::resolve(sql, &ctx);
    let run = |stats: &Stats, conf: &krishiv_common::config::Config| {
        let (out, steps) =
            krishiv_optimizer::optimize_traced_with_udfs(&plan, stats, &udfs, conf).unwrap();
        let notes: Vec<_> = steps
            .iter()
            .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
            .map(|s| s.note.clone())
            .collect();
        (coded(&out.root().to_string()), notes)
    };
    // One dimension at a time: `many` codes `d` only, `small` and `mid` neither.
    let (is_coded, notes) = run(&many, &one);
    assert!(is_coded, "{notes:?}");
    assert!(
        notes.iter().any(|n| n.contains("coded [g1, g2]"))
            && !notes.iter().any(|n| n.contains("coded [h1, h2]")),
        "{notes:?}"
    );
    for stats in [&small, &mid] {
        let (is_coded, notes) = run(stats, &one);
        assert!(!is_coded, "{notes:?}");
        assert!(
            notes
                .iter()
                .any(|n| n.contains("key bytes, below 16777216")),
            "{notes:?}"
        );
    }
    // The multi-dimension mode: all or none.
    for (stats, why) in [(&many, "more than 100000 groups"), (&small, "key bytes")] {
        let (is_coded, notes) = run(stats, &multi);
        assert!(!is_coded, "{why}: {notes:?}");
        assert!(
            notes
                .iter()
                .any(|n| n.contains("qualif") || n.contains(why)),
            "{why}: {notes:?}"
        );
    }
    let (is_coded, notes) = run(&mid, &multi);
    assert!(is_coded, "{notes:?}");
    assert!(
        notes
            .iter()
            .any(|n| n.contains("coded [g1, g2]") && n.contains("coded [h1, h2]")),
        "{notes:?}"
    );
}

/// CTE instances that differ only in a group key's literal still read one
/// computation in the multi-dimension mode (TPC-DS q31: coding each instance
/// built a dictionary under its own literal, so `ShareLiteralInstances`
/// shared none, 1.88x the instructions). The instances are not coded, and
/// the shared definition is coded after the rule ran. Rows stay the same,
/// and the plan is a fixed point.
#[test]
fn the_multi_dimension_mode_keeps_literal_instances_shared() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let stats = Stats::new();
    let sql = "WITH c AS (SELECT dyear, g1, g2, h1, h2, count(*) AS n \
               FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek GROUP BY dyear, g1, g2, h1, h2) \
               SELECT a.g1, a.g2, a.h1, a.h2, a.n, b.n AS m FROM c a JOIN c b \
               ON a.g1 = b.g1 AND a.g2 = b.g2 AND a.h1 = b.h1 AND a.h2 = b.h2 \
               WHERE a.dyear = 1 AND b.dyear = 2";
    let mut multi = krishiv_common::config::Config::new();
    multi
        .set("krishiv.optimizer.groupKeyCodeMultiDimension", "true")
        .unwrap();
    let off = krishiv_common::config::Config::new();
    let plan = support::resolve(sql, &ctx);
    for config in [&off, &multi] {
        let (once, steps) =
            krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, config).unwrap();
        let text = once.root().to_string();
        let notes: Vec<_> = steps
            .iter()
            .filter(|s| s.rule == "GroupKeyCode" && !s.note.is_empty())
            .map(|s| s.note.clone())
            .collect();
        assert!(text.contains("__shared_lit_"), "{notes:?}\n{text}");
        if std::ptr::eq(config, &multi) {
            assert!(
                notes.iter().any(|n| n.contains("ShareLiteralInstances")),
                "{notes:?}"
            );
            // The shared definition is coded by the pass after the rule.
            assert!(coded(&text), "{notes:?}\n{text}");
        }
        let (twice, _) =
            krishiv_optimizer::optimize_traced_with_udfs(&once, &stats, &udfs, config).unwrap();
        assert!(
            twice.structurally_eq(&once),
            "multi {}: a fixed point\n{text}\nagain:\n{}",
            std::ptr::eq(config, &multi),
            twice.root()
        );
        for seed in [3, 11] {
            let db = db(seed);
            assert_eq!(
                eval::rows(&db, once.root()),
                eval::rows(&db, plan.root()),
                "seed {seed}"
            );
        }
    }
}

/// The fence is read before `ShareLiteralInstances` decides: when the rule
/// then does not share the instances, the passes after it code them. Here
/// only one reader reads `s`, so after pruning one instance computes a `sum`
/// the other does not, an item that may raise on another literal's groups:
/// the rule keeps both instances, and both are coded as on main. Rows stay
/// the same, and the plan is a fixed point.
#[test]
fn instances_the_rule_does_not_share_are_still_coded() {
    let ctx = support::ctx_over(catalog());
    let udfs = krishiv_udf_sdk::UdfLibrary::new();
    let stats = Stats::new();
    let sql = "WITH c AS (SELECT dyear, g1, g2, h1, h2, count(*) AS n, sum(x) AS s \
               FROM f JOIN d ON fk = dk JOIN e ON ek2 = ek GROUP BY dyear, g1, g2, h1, h2) \
               SELECT a.g1, a.g2, a.h1, a.h2, a.s, b.n FROM c a JOIN c b \
               ON a.g1 = b.g1 AND a.g2 = b.g2 AND a.h1 = b.h1 AND a.h2 = b.h2 \
               WHERE a.dyear = 1 AND b.dyear = 2";
    let mut multi = krishiv_common::config::Config::new();
    multi
        .set("krishiv.optimizer.groupKeyCodeMultiDimension", "true")
        .unwrap();
    let plan = support::resolve(sql, &ctx);
    let (once, steps) =
        krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &multi).unwrap();
    let text = once.root().to_string();
    let notes: Vec<_> = steps
        .iter()
        .filter(|s| (s.rule == "GroupKeyCode" || s.rule == "EagerAggregate") && !s.note.is_empty())
        .map(|s| s.note.clone())
        .collect();
    // The probe fenced the instances, the rule kept them apart ...
    assert!(
        notes.iter().any(|n| n.contains("ShareLiteralInstances")),
        "{notes:?}"
    );
    assert!(!text.contains("__shared_lit_"), "{notes:?}\n{text}");
    // ... and both are coded after it, as without the rule (no fence).
    let mut unshared = multi.clone();
    unshared
        .set("krishiv.optimizer.shareLiteralInstances", "false")
        .unwrap();
    let (main, _) =
        krishiv_optimizer::optimize_traced_with_udfs(&plan, &stats, &udfs, &unshared).unwrap();
    let main_text = main.root().to_string();
    assert!(coded(&main_text), "{main_text}");
    assert_eq!(
        text.matches("krishiv_group_code").count(),
        main_text.matches("krishiv_group_code").count(),
        "{notes:?}\n{text}\nwithout the rule:\n{main_text}"
    );
    let (twice, _) =
        krishiv_optimizer::optimize_traced_with_udfs(&once, &stats, &udfs, &multi).unwrap();
    assert!(
        twice.structurally_eq(&once),
        "a fixed point\n{text}\nagain:\n{}",
        twice.root()
    );
    for seed in [3, 11] {
        let db = db(seed);
        assert_eq!(
            eval::rows(&db, once.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}
