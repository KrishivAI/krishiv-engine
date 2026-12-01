// SPDX-License-Identifier: Apache-2.0
//! `SemiJoinThroughJoin` (`krishiv.optimizer.semiJoinThroughJoin`, perf lever EA1): a semi or
//! anti join whose condition reads one input of the inner joins below it moves to that input
//! when statistics say it holds at most half the rows; with the key off, without statistics, when
//! the input is larger (TPC-H q21), when a crossed join equates its key (TPC-H q18), under an
//! `INTERSECT`'s distinct or when the condition may raise it stays. Every arm returns the
//! rows the plan as written returns, and the plans are fixed points.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_optimizer::{Statistics, optimize_with_udfs};
use krishiv_plan::{JoinKind, LogicalPlan, Plan, PlanNode};
use krishiv_udf_sdk::UdfLibrary;

use crate::support::{self, eval};

fn run(plan: &Plan, stats: &dyn Statistics, on: bool) -> Plan {
    let mut config = Config::new();
    config
        .set(
            "krishiv.optimizer.semiJoinThroughJoin",
            if on { "true" } else { "false" },
        )
        .unwrap();
    optimize_with_udfs(plan, stats, &UdfLibrary::new(), &config).unwrap()
}

/// The scans (table names, sorted) under the left input of every semi or anti join of `p` whose
/// right input does not scan `left_has` (subquery plans not entered), one list per join.
fn semi_lefts(p: &Arc<LogicalPlan>) -> Vec<(JoinKind, Vec<String>)> {
    fn tables(p: &Arc<LogicalPlan>, out: &mut Vec<String>) {
        if let PlanNode::Scan(_) = &p.node {
            let s = p.to_string();
            let name = s.split_whitespace().nth(1).unwrap_or_default();
            let name = name.rsplit('.').next().unwrap_or_default().to_owned();
            if !out.contains(&name) {
                out.push(name);
            }
        }
        p.for_each_child(&mut |c| tables(c, out));
    }
    let mut found = Vec::new();
    let mut todo = vec![Arc::clone(p)];
    let mut seen = std::collections::HashSet::new();
    while let Some(n) = todo.pop() {
        if !seen.insert(Arc::as_ptr(&n)) {
            continue;
        }
        if let PlanNode::Join {
            kind: kind @ (JoinKind::LeftSemi | JoinKind::LeftAnti),
            left,
            ..
        } = &n.node
        {
            let mut t = Vec::new();
            tables(left, &mut t);
            t.sort();
            found.push((*kind, t));
        }
        n.for_each_child(&mut |c| todo.push(Arc::clone(c)));
    }
    found.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    found
}

/// The data's statistics with the fact tables 1,000 times their rows, as at scale (the synthetic
/// data has about as many sales as stores; distinct counts are the data's).
#[derive(Debug)]
struct AtScale(crate::qerror::DataStats);

impl Statistics for AtScale {
    fn table(&self, scan: &krishiv_plan::Scan) -> Option<krishiv_optimizer::TableStats> {
        let mut t = self.0.table(scan)?;
        let fact = match &scan.source {
            krishiv_plan::ReadSource::Table { name, .. } => {
                name.last().is_some_and(|t| t.ends_with("_sales"))
            }
            _ => false,
        };
        if fact {
            t.rows = t.rows.saturating_mul(1000);
        }
        Some(t)
    }
}

struct Ds {
    db: eval::Db,
    stats: AtScale,
    ctx: krishiv_plan::analyzer::AnalysisContext,
}

fn ds() -> Ds {
    let schemas = crate::qerror::tpcds_schemas();
    let db = crate::qerror::synthetic_tpcds(&schemas, 11, 2 * crate::qerror::scale());
    let stats = AtScale(crate::qerror::stats_of(&db));
    let ctx = support::ctx_over(crate::tpcds::catalog());
    Ds { db, stats, ctx }
}

/// Optimizes `sql` with the key on and off: the plans, after checking that both are fixed points
/// and return the rows of the plan as written.
fn both(d: &Ds, sql: &str) -> (Plan, Plan) {
    let (on, off, plan) = planned(d, sql);
    let want = eval::rows(&d.db, plan.root());
    assert_eq!(eval::rows(&d.db, on.root()), want, "on:\n{on}");
    assert_eq!(eval::rows(&d.db, off.root()), want, "off:\n{off}");
    (on, off)
}

/// As [`both`] without running the plans: the key on, off, and the plan as written.
fn planned(d: &Ds, sql: &str) -> (Plan, Plan, Plan) {
    let plan = support::resolve(sql, &d.ctx);
    let on = run(&plan, &d.stats, true);
    let off = run(&plan, &d.stats, false);
    for (arm, p, key) in [("on", &on, true), ("off", &off, false)] {
        let again = run(p, &d.stats, key);
        assert!(
            again.structurally_eq(p),
            "{arm}: not a fixed point:\n{p}\n{again}"
        );
    }
    (on, off, plan)
}

/// TPC-DS q70: the `s_state IN (...)` semi join runs on `store`, not on the sales rows joined to
/// it (Spark 4.2.0 places it there too).
#[test]
fn q70_runs_its_semi_join_on_store() {
    let d = ds();
    // The reference interpreter runs no `rank`: q70's plans are checked, a q70-shaped query
    // without the ranking (below) is run.
    let (on, off, _) = planned(&d, &crate::tpcds::sql(70));
    let outer = |p: &Plan| {
        semi_lefts(p.root())
            .into_iter()
            .find(|(k, _)| *k == JoinKind::LeftSemi)
            .map(|(_, t)| t)
    };
    assert_eq!(
        outer(&off),
        Some(vec![
            "date_dim".into(),
            "store".into(),
            "store_sales".into()
        ]),
        "as written:\n{off}"
    );
    assert_eq!(outer(&on), Some(vec!["store".into()]), "{on}");
}

/// q70's shape without its windows: the semi join moves to `store` and the rows stay the same.
#[test]
fn a_q70_shaped_query_returns_the_same_rows() {
    let d = ds();
    let sql = "SELECT s_state, s_county, sum(ss_net_profit) FROM store_sales, date_dim, store \
               WHERE d_month_seq BETWEEN 1200 AND 1211 AND d_date_sk = ss_sold_date_sk \
               AND s_store_sk = ss_store_sk \
               AND s_state IN (SELECT s_state FROM store_sales, store, date_dim \
                               WHERE d_month_seq BETWEEN 1200 AND 1211 \
                               AND d_date_sk = ss_sold_date_sk AND s_store_sk = ss_store_sk \
                               GROUP BY s_state HAVING sum(ss_net_profit) > 0) \
               GROUP BY s_state, s_county";
    let (on, _) = both(&d, sql);
    assert!(
        semi_lefts(on.root())
            .iter()
            .any(|(k, t)| *k == JoinKind::LeftSemi && t == &["store".to_owned()]),
        "{on}"
    );
}

/// A null-aware `NOT IN` moves like `IN` (Spark 4.2.0 runs it on the dimension too).
#[test]
fn a_not_in_moves_to_the_dimension() {
    let d = ds();
    let sql = "SELECT s_state, sum(ss_net_profit) FROM store_sales, store \
               WHERE ss_store_sk = s_store_sk \
               AND s_state NOT IN (SELECT ca_state FROM customer_address WHERE ca_gmt_offset < -6) \
               GROUP BY s_state";
    let (on, _) = both(&d, sql);
    assert_eq!(
        semi_lefts(on.root()),
        [(JoinKind::LeftAnti, vec!["store".to_owned()])],
        "{on}"
    );
}

/// Under a `LEFT OUTER JOIN` the join moves to the preserved side only; a condition on the
/// null-supplying side stays above it (a `NOT EXISTS`: an `EXISTS` would make the join inner).
#[test]
fn an_outer_join_passes_it_to_its_preserved_side_only() {
    let d = ds();
    let preserved = "SELECT count(*) FROM store LEFT JOIN store_sales ON ss_store_sk = s_store_sk \
                     WHERE s_state IN (SELECT ca_state FROM customer_address WHERE ca_gmt_offset < -6)";
    let (on, off) = both(&d, preserved);
    let over_sales = |p: &Plan| {
        semi_lefts(p.root())
            .iter()
            .any(|(_, t)| t.contains(&"store_sales".to_owned()))
    };
    assert!(over_sales(&off), "as written:\n{off}");
    assert!(!over_sales(&on), "{on}");
    let supplied = "SELECT count(*) FROM store_sales LEFT JOIN store ON ss_store_sk = s_store_sk \
                    WHERE NOT EXISTS (SELECT 1 FROM customer_address WHERE ca_state = s_state)";
    let (on, off) = both(&d, supplied);
    assert!(on.structurally_eq(&off), "{on}");
}

/// A condition that may raise under ANSI stays where it is written: below the joins it would see
/// rows they drop.
#[test]
fn a_condition_that_may_raise_stays() {
    let d = ds();
    let sql = "SELECT s_state, sum(ss_net_profit) FROM store_sales, store \
               WHERE ss_store_sk = s_store_sk \
               AND EXISTS (SELECT 1 FROM customer_address \
                           WHERE ca_state = s_state AND ca_gmt_offset div s_floor_space > 0) \
               GROUP BY s_state";
    let (on, off) = both(&d, sql);
    assert!(on.structurally_eq(&off), "{on}");
}

/// TPC-H q21: its `EXISTS` and `NOT EXISTS` read `lineitem`, which holds more rows than the joins
/// above leave, so they stay above them.
#[test]
fn q21_keeps_its_semi_joins_above_the_joins_that_reduce_them() {
    let plan = support::resolve(&support::tpch_sql(21), &support::ctx());
    let stats = crate::join_order::fixture();
    let on = run(&plan, &stats, true);
    let off = run(&plan, &stats, false);
    assert!(on.structurally_eq(&off), "{on}");
}

/// TPC-H q18: `o_orderkey IN (...)` reads the key `lineitem` joins `orders` on, so the semi join
/// stays above that join, where its runtime filter reaches both scans through the equality.
#[test]
fn q18_keeps_its_semi_join_above_the_join_on_its_key() {
    let plan = support::resolve(&support::tpch_sql(18), &support::ctx());
    let stats = crate::join_order::fixture();
    let on = run(&plan, &stats, true);
    let off = run(&plan, &stats, false);
    assert!(on.structurally_eq(&off), "{on}");
}

/// An `INTERSECT` whose semi join reads `store` alone stays under its distinct, which eager
/// aggregation runs on both inputs (K5) instead.
#[test]
fn an_intersect_stays_for_the_distinct_split() {
    let d = ds();
    let sql = "SELECT s_state FROM store_sales, store WHERE ss_store_sk = s_store_sk \
               INTERSECT SELECT ca_state FROM customer_address WHERE ca_gmt_offset < -6";
    let (on, off) = both(&d, sql);
    assert!(on.structurally_eq(&off), "{on}");
}

/// Without statistics nothing moves.
#[test]
fn without_statistics_nothing_moves() {
    let d = ds();
    let plan = support::resolve(&crate::tpcds::sql(70), &d.ctx);
    let on = run(&plan, &krishiv_optimizer::NoStatistics, true);
    let off = run(&plan, &krishiv_optimizer::NoStatistics, false);
    assert!(on.structurally_eq(&off), "{on}");
}
