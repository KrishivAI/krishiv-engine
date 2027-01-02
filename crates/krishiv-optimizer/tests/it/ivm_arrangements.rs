// SPDX-License-Identifier: Apache-2.0
//! `ivm::arrangements`: which arrangements of a ΔQ have equal identities, and how many do over TPC-H and TPC-DS
//! (the count that decides whether sharing across operators is built, design `0.4-ivm-shared-state-cost.md`).

use std::collections::HashMap;
use std::fmt::Write as _;

use krishiv_common::config::Config;
use krishiv_optimizer::ivm::{
    Arrangement, ArrangementIdentity, IvmOptions, Rewrite, arrangements, incrementalize,
};
use krishiv_optimizer::{NoStatistics, Options, Statistics, optimize_with_udfs_options};
use krishiv_plan::Plan;
use krishiv_udf_sdk::UdfLibrary;

use crate::ivm_classify::Rows;
use crate::support;

/// The arrangements of `plan`'s ΔQ, or `None` when it refreshes in full.
fn listed(plan: &Plan, name: &str, stats: &dyn Statistics) -> Option<Vec<Arrangement>> {
    let plan = optimize_with_udfs_options(
        plan,
        stats,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{name}: {e:?}"));
    match incrementalize(&plan, &IvmOptions::default()).unwrap_or_else(|e| panic!("{name}: {e:?}"))
    {
        Rewrite::Full(_) => None,
        Rewrite::Incremental(inc) => {
            Some(arrangements(inc.delta()).unwrap_or_else(|e| panic!("{name}: {e:?}")))
        }
    }
}

/// How many arrangements of `sql` there are and how many different ones.
fn counts(sql: &str) -> (usize, usize) {
    let all =
        listed(&crate::as_of::resolve(sql), sql, &Rows).unwrap_or_else(|| panic!("{sql}: full"));
    let different: std::collections::HashSet<_> = all.iter().map(|a| &a.identity).collect();
    (all.len(), different.len())
}

#[test]
fn arrangements_are_equal_only_with_the_same_rows_and_keys() {
    for (sql, want) in [
        // The payload is not part of the identity.
        ("SELECT x.c, y.a FROM t x JOIN t y ON x.b = y.b", (2, 1)),
        // Nor are a derived table's column names.
        (
            "SELECT x.c, y.p FROM t x JOIN (SELECT a, b FROM t) y(p, q) ON x.b = y.q",
            (2, 1),
        ),
        // Another key.
        ("SELECT x.c, y.b FROM t x JOIN t y ON x.a = y.c", (2, 2)),
        // Another table.
        ("SELECT t.c, u.a FROM t JOIN u ON t.b = u.d", (2, 2)),
        // A filter on one side only, then the same filter on both.
        (
            "SELECT x.c, y.a FROM t x JOIN t y ON x.b = y.b WHERE x.c > 3",
            (2, 2),
        ),
        (
            "SELECT x.a, y.a FROM t x JOIN t y ON x.b = y.b WHERE x.c > 3 AND x.a < 9 AND y.a < 9 AND y.c > 3",
            (2, 1),
        ),
        ("SELECT * FROM t x LEFT JOIN t y ON x.b <=> y.b", (2, 1)),
        // `=` reads no NULL key of the right side, but keeps every row of the left one.
        ("SELECT * FROM t x LEFT JOIN t y ON x.b = y.b", (2, 2)),
        // The left sides hold the same rows, but `<=>` finds the ones with a NULL key and `=` does not.
        (
            "SELECT * FROM (SELECT x.b FROM t x LEFT JOIN t y ON x.b = y.b) p \
             UNION ALL SELECT * FROM (SELECT x.b FROM t x LEFT JOIN t y ON x.b <=> y.b) q",
            (4, 3),
        ),
    ] {
        assert_eq!(counts(sql), want, "{sql}");
    }
}

/// Per query with an equal pair: how many arrangements repeat one of the same join, and how many repeat one of
/// another join only.
fn report(suite: &str, plans: impl Iterator<Item = (usize, Option<Plan>)>) -> String {
    let (mut views, mut total, mut within, mut across) = (0, 0, 0, 0);
    let mut lines = String::new();
    for (q, plan) in plans {
        let Some(all) = plan.and_then(|p| listed(&p, &format!("{suite} q{q}"), &Rows)) else {
            continue;
        };
        views += 1;
        total += all.len();
        let mut joins: HashMap<&ArrangementIdentity, Vec<u32>> = HashMap::new();
        let (mut same_join, mut other_join) = (0, 0);
        for a in &all {
            let seen = joins.entry(&a.identity).or_default();
            if seen.contains(&a.join) {
                same_join += 1;
            } else if !seen.is_empty() {
                other_join += 1;
            }
            seen.push(a.join);
        }
        if same_join + other_join > 0 {
            writeln!(
                lines,
                "{suite} q{q}: {} arrangements, {same_join} repeat one of the same join, {other_join} of another",
                all.len()
            )
            .unwrap();
        }
        within += same_join;
        across += other_join;
    }
    format!(
        "{suite}: {views} incremental, {total} arrangements, {within} repeat one of the same join, {across} of another\n{lines}"
    )
}

#[test]
fn a_null_safe_key_of_a_join_below_is_not_one_of_the_join_above() {
    let sql = "SELECT x.c, y.c, u.a FROM t x JOIN t y ON x.a = y.a AND x.b <=> y.b LEFT JOIN u ON x.b = u.d";
    // The outer join stays above the one with `<=>`.
    let all = listed(&crate::as_of::resolve(sql), sql, &NoStatistics).unwrap();
    let mut flags: Vec<_> = all
        .iter()
        .map(|a| (a.join, a.identity.null_safe.clone()))
        .collect();
    flags.sort();
    let (top, below) = (flags[0].0, flags[3].0);
    let want = [
        (top, vec![false]),
        (top, vec![false]),
        (below, vec![false, true]),
        (below, vec![false, true]),
    ];
    assert_eq!(flags, want, "{all:?}");
    assert_ne!(top, below);
}

/// The three inputs are one join on one key (`*` keeps `x.b`, so no projection parts the joins): its `=` finds no
/// NULL, so `<=>` does not either.
#[test]
fn a_key_with_both_equalities_is_not_null_safe() {
    let sql = "SELECT * FROM t x JOIN t y ON x.b <=> y.b JOIN t z ON y.b = z.b";
    let all = listed(&crate::as_of::resolve(sql), sql, &NoStatistics).unwrap();
    let flags: Vec<_> = all.iter().map(|a| a.identity.null_safe.clone()).collect();
    assert_eq!(flags, vec![vec![false]; 3], "{all:?}");
    assert!(all.iter().all(|a| a.join == all[0].join), "{all:?}");
}

#[test]
fn equal_arrangements_over_tpch_and_tpcds() {
    let tpch = report(
        "tpch",
        (1..=22).map(|q| {
            let plan = support::resolve(&support::tpch_sql(q), &support::ctx());
            (q, Some(plan))
        }),
    );
    let ctx = support::ctx_over(crate::tpcds::catalog());
    let tpcds = report(
        "tpcds",
        (1..=99).map(|q| (q, support::try_resolve(&crate::tpcds::sql(q), &ctx))),
    );
    insta::assert_snapshot!("ivm_equal_arrangements", format!("{tpch}\n{tpcds}"));
}
