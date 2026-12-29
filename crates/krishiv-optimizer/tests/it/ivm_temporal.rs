// SPDX-License-Identifier: Apache-2.0
//! `ivm::temporal_filter`: the bounds of filters over the clock, and the forms that have none.

use std::sync::Arc;

use krishiv_optimizer::ivm::{BoundUnit, TemporalBound, TemporalFilter, temporal_filter};
use krishiv_plan::{Expr, LogicalPlan, PlanNode};

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// `Asia/Kolkata`, whose offset is the same at all times.
const INDIA: i64 = 5 * HOUR + HOUR / 2;

fn filter_of(plan: &LogicalPlan) -> Arc<Expr> {
    if let PlanNode::Filter { predicate, .. } = &plan.node {
        return Arc::clone(predicate);
    }
    let mut found = None;
    plan.for_each_child(&mut |c| found = Some(filter_of(c)));
    found.unwrap_or_else(|| panic!("no filter in the plan"))
}

fn bounds(predicate: &str, zone: Option<i64>) -> Option<TemporalFilter> {
    let plan = crate::as_of::resolve(&format!("SELECT i FROM n WHERE {predicate}"));
    temporal_filter(&filter_of(plan.root()), zone)
}

fn ends(b: &[TemporalBound]) -> Vec<(BoundUnit, i64)> {
    b.iter().map(|b| (b.unit, b.offset_us)).collect()
}

#[track_caller]
fn check(predicate: &str, zone: Option<i64>, from: &[i64], until: &[i64], residual: bool) {
    let f = bounds(predicate, zone).unwrap_or_else(|| panic!("{predicate}: no bounds"));
    let unit = |v: &[i64]| -> Vec<(BoundUnit, i64)> {
        v.iter().map(|o| (BoundUnit::Micros, *o)).collect()
    };
    assert_eq!(ends(&f.from), unit(from), "{predicate}: from");
    assert_eq!(ends(&f.until), unit(until), "{predicate}: until");
    assert_eq!(f.residual.is_some(), residual, "{predicate}: residual");
}

#[test]
fn timestamps_against_the_clock() {
    for zone in [Some(0), None] {
        check("ts > current_timestamp()", zone, &[], &[0], false);
        check("ts >= now()", zone, &[], &[1], false);
        check("ts <= current_timestamp()", zone, &[0], &[], false);
        check("ts < current_timestamp()", zone, &[1], &[], false);
        check("ts = current_timestamp()", zone, &[0], &[1], false);
        // The clock on the left.
        check("current_timestamp() < ts", zone, &[], &[0], false);
        check("current_timestamp() >= ts", zone, &[0], &[], false);
        check(
            "ts > current_timestamp() - INTERVAL '1' HOUR",
            zone,
            &[],
            &[HOUR],
            false,
        );
        check(
            "ts <= current_timestamp() + INTERVAL '2' HOUR AND i > 3",
            zone,
            &[-2 * HOUR],
            &[],
            true,
        );
        check(
            "ts BETWEEN now() - INTERVAL '1' HOUR AND now()",
            zone,
            &[0],
            &[HOUR + 1],
            false,
        );
    }
}

#[test]
fn whole_days_need_a_zone_with_one_offset() {
    let days = "ts > current_timestamp() - INTERVAL '7' DAY";
    check(days, Some(INDIA), &[], &[7 * DAY], false);
    assert!(bounds(days, None).is_none());
    // Shifts add up: 23 hours twice is a whole day and more.
    let twice = "ts > current_timestamp() - INTERVAL '23' HOUR - INTERVAL '23' HOUR";
    check(twice, Some(0), &[], &[46 * HOUR], false);
    assert!(bounds(twice, None).is_none());
}

/// The bounds of a filter over `current_date()` against the comparison itself, at every hour around
/// the days it changes on.
#[test]
fn dates_against_the_clock() {
    type Op = fn(i64, i64) -> bool;
    let cases: [(&str, i64, Op); 8] = [
        ("CAST(ts AS DATE) > current_date()", 0, |v, c| v > c),
        ("CAST(ts AS DATE) >= current_date() - 7", -7, |v, c| v >= c),
        ("CAST(ts AS DATE) <= curdate()", 0, |v, c| v <= c),
        (
            "CAST(ts AS DATE) < date_add(current_date(), 2)",
            2,
            |v, c| v < c,
        ),
        (
            "CAST(ts AS DATE) = date_sub(current_date(), 3)",
            -3,
            |v, c| v == c,
        ),
        ("current_date() + 1 > CAST(ts AS DATE)", 1, |v, c| c > v),
        (
            "CAST(ts AS DATE) > current_date() - INTERVAL '2' DAY",
            -2,
            |v, c| v > c,
        ),
        ("CAST(ts AS DATE) <=> current_date()", 0, |v, c| v == c),
    ];
    for (predicate, shift, op) in cases {
        for zone in [0, INDIA, -9 * HOUR] {
            let f = bounds(predicate, Some(zone)).unwrap_or_else(|| panic!("{predicate}"));
            let value = 20_000;
            for step in -24 * 12..24 * 12 {
                for near in [-1, 0, 1] {
                    let t = value * DAY + step * (HOUR / 2) + near;
                    let today = (t + zone).div_euclid(DAY);
                    let visible = f.from.iter().all(|b| b.at(value) <= t)
                        && f.until.iter().all(|b| t < b.at(value));
                    assert_eq!(visible, op(value, today + shift), "{predicate} {zone} {t}");
                }
            }
        }
        assert!(bounds(predicate, None).is_none(), "{predicate}");
    }
}

#[test]
fn bounds_saturate() {
    let f = bounds("CAST(ts AS DATE) >= current_date()", Some(0)).unwrap();
    assert_eq!(f.until[0].at(i64::MAX), i64::MAX);
    assert_eq!(f.until[0].at(i64::MIN), i64::MIN);
    // The first day whose start is before `i64::MIN`: its end is not.
    let day = i64::MIN / DAY - 1;
    let end = i128::from(day + 1) * i128::from(DAY);
    assert_eq!(i128::from(f.until[0].at(day)), end);
}

#[test]
fn forms_without_bounds() {
    for predicate in [
        // No clock at all.
        "i > 3",
        // The clock inside another function, a disjunction or both sides.
        "i > 3 OR ts > current_timestamp()",
        "NOT (ts > current_timestamp() AND i > 3)",
        "year(ts) = year(current_date())",
        "current_timestamp() > current_timestamp() - INTERVAL '1' HOUR",
        "ts > current_timestamp() AND year(current_date()) = 2025",
        // Never equal is two intervals.
        "ts <> current_timestamp()",
        // Months have no fixed length.
        "ts > current_timestamp() - INTERVAL '1' MONTH",
        // The shift is not constant.
        "ts > current_timestamp() - make_dt_interval(i)",
        // The local clock and the clock as seconds.
        "CAST(ts AS TIMESTAMP_NTZ) > localtimestamp()",
        "unix_timestamp(ts) > unix_timestamp()",
        // Not deterministic.
        "timestamp_micros(CAST(rand() * 10 AS BIGINT)) > current_timestamp()",
    ] {
        assert!(bounds(predicate, Some(0)).is_none(), "{predicate}");
    }
}
