// SPDX-License-Identifier: Apache-2.0
//! `ivm::refresh_cost`: a large change makes a full refresh cheaper, a small one does not, and what is unknown is
//! no estimate (design `0.4-ivm-shared-state-cost.md` S1).

use krishiv_optimizer::NoStatistics;
use krishiv_optimizer::ivm::{CostEstimate, CostThresholds, SourceDelta, refresh_cost};
use krishiv_plan::{ReadSource, Scan};

use crate::ivm_classify::Rows;

const THRESHOLDS: CostThresholds = CostThresholds {
    mixed: 0.3,
    dimension: 0.8,
};

/// The estimate for `sql` with a change per table.
fn estimate(sql: &str, tables: &[(&str, SourceDelta)]) -> Option<CostEstimate> {
    let plan = crate::as_of::resolve(sql);
    let source_of = |scan: &Scan| {
        let ReadSource::Table { name, .. } = &scan.source else {
            return None;
        };
        let name = name.last()?;
        tables.iter().position(|(t, _)| *t == name.as_str())
    };
    let sources: Vec<_> = tables.iter().map(|(_, d)| *d).collect();
    refresh_cost(plan.root(), &sources, &source_of, &Rows, THRESHOLDS)
}

fn reached(sql: &str, tables: &[(&str, SourceDelta)]) -> f64 {
    estimate(sql, tables).unwrap().reached
}

fn assert_near(got: f64, want: f64) {
    assert!((got - want).abs() < 1e-9, "{got}, not {want}");
}

/// A change of `changed` of 1,000 rows, each updated.
fn updated(changed: u64) -> SourceDelta {
    SourceDelta::new(changed, changed, 1_000)
}

#[test]
fn cost_choose_incremental_small_delta() {
    let sql = "SELECT b, count(*) FROM t WHERE a > 1 GROUP BY b";
    let cost = estimate(sql, &[("t", updated(10))]).unwrap();
    assert_near(cost.reached, 0.01);
    assert!(!cost.full_is_cheaper());
}

#[test]
fn cost_choose_full_large_delta() {
    let sql = "SELECT b, count(*) FROM t WHERE a > 1 GROUP BY b";
    let cost = estimate(sql, &[("t", updated(301))]).unwrap();
    assert!(cost.full_is_cheaper(), "{cost:?}");
    assert!(
        !estimate(sql, &[("t", updated(300))])
            .unwrap()
            .full_is_cheaper()
    );
    // Every row deleted, and a first load.
    for delta in [SourceDelta::new(0, 50, 0), SourceDelta::new(50, 0, 50)] {
        assert_near(reached(sql, &[("t", delta)]), 0.5);
    }
    // Never more than the whole.
    let twice = SourceDelta::new(3_000, 3_000, 1_000);
    assert_near(reached(sql, &[("t", twice)]), 1.0);
}

#[test]
fn a_join_is_reached_from_both_sides() {
    let sql = "SELECT t.c, u.a FROM t JOIN u ON t.b = u.d";
    assert_near(
        reached(sql, &[("t", updated(200)), ("u", updated(500))]),
        1.0 - 0.8 * 0.5,
    );
}

#[test]
fn a_change_of_dimensions_only_has_its_own_threshold() {
    let sql = "SELECT t.c, u.a FROM t JOIN u ON t.b = u.d";
    let fact = SourceDelta::new(0, 0, 1_000_000);
    let threshold = |fact, dimension| {
        estimate(sql, &[("t", fact), ("u", dimension)])
            .unwrap()
            .threshold
    };
    assert_near(threshold(fact, updated(500)), 0.8);
    assert_near(
        threshold(SourceDelta::new(1, 0, 1_000_000), updated(1)),
        0.3,
    );
    // Of two equally large ones, the one that changed counts.
    assert_near(threshold(SourceDelta::new(0, 0, 1_000), updated(1)), 0.3);
}

#[test]
fn a_union_weighs_its_inputs_by_their_rows() {
    // 1,000,000 rows of `t` and 10,000 of `u`.
    let sql = "SELECT a FROM t UNION ALL SELECT a FROM u";
    let whole_u = [("t", updated(0)), ("u", updated(1_000))];
    assert_near(reached(sql, &whole_u), 10_000.0 / 1_010_000.0);
}

#[test]
fn what_is_unknown_is_no_estimate() {
    let sql = "SELECT t.c, u.a FROM t JOIN u ON t.b = u.d";
    // A scan of no source, and a source no scan reads.
    assert_eq!(estimate(sql, &[("t", updated(1))]), None);
    assert_eq!(
        estimate("SELECT a FROM t", &[("t", updated(1)), ("u", updated(1))]),
        None
    );
}

#[test]
fn a_view_without_sources_has_no_estimate() {
    let plan = crate::as_of::resolve("SELECT 1");
    let none = refresh_cost(plan.root(), &[], &|_| None, &NoStatistics, THRESHOLDS);
    assert_eq!(none, None);
}
