// SPDX-License-Identifier: Apache-2.0
//! The tracker against Spark 4.2.0's observed watermarks and its invariants.

use std::collections::BTreeMap;

use krishiv_types::stream::{WatermarkId, WatermarkView};
use proptest::prelude::*;
use serde_json::Value;

use super::{START_WATERMARK_US, WatermarkPolicy, WatermarkTracker, floor_to_ms};
use crate::ack::EventTimeStats;

const W0: WatermarkId = WatermarkId(0);
const W1: WatermarkId = WatermarkId(1);
const SEC: i64 = 1_000_000;

pub(crate) fn stats(event_us: &[i64]) -> EventTimeStats {
    let mut s = EventTimeStats::EMPTY;
    for e in event_us {
        s.add(*e);
    }
    s
}

#[test]
fn floor_to_ms_rounds_down_before_1970() {
    assert_eq!(floor_to_ms(10_123_456), 10_123_000);
    assert_eq!(floor_to_ms(-1), -1_000);
    assert_eq!(floor_to_ms(-1_000), -1_000);
    assert_eq!(floor_to_ms(i64::MIN), i64::MIN);
}

#[test]
fn policy_reads_min_and_max_in_any_case() {
    assert_eq!(
        WatermarkPolicy::from_conf("min"),
        Some(WatermarkPolicy::Min)
    );
    assert_eq!(
        WatermarkPolicy::from_conf("MAX"),
        Some(WatermarkPolicy::Max)
    );
    assert_eq!(
        WatermarkPolicy::from_conf("Max"),
        Some(WatermarkPolicy::Max)
    );
    assert_eq!(WatermarkPolicy::from_conf("foo"), None);
    assert_eq!(WatermarkPolicy::from_conf(""), None);
    assert_eq!(WatermarkPolicy::default(), WatermarkPolicy::Min);
}

#[test]
fn starts_at_zero_and_views_lag_one_epoch() {
    let mut t = WatermarkTracker::new(WatermarkPolicy::Min, [(W0, 10_000)]);
    assert_eq!(t.global_us(), START_WATERMARK_US);
    assert_eq!(t.next_view(), WatermarkView::both(0));
    assert!(t.observe(&[(W0, stats(&[5 * SEC, 12 * SEC]))]).unwrap());
    assert_eq!(t.global_us(), 2 * SEC);
    assert_eq!(
        t.next_view(),
        WatermarkView {
            for_late_events_us: 0,
            for_eviction_us: 2 * SEC
        }
    );
    assert!(!t.observe(&[]).unwrap());
    assert_eq!(t.next_view(), WatermarkView::both(2 * SEC));
}

#[test]
fn an_operator_without_rows_holds_min_at_zero_but_not_max() {
    let ops = [(W0, 10_000), (W1, 5_000)];
    let mut min = WatermarkTracker::new(WatermarkPolicy::Min, ops);
    let mut max = WatermarkTracker::new(WatermarkPolicy::Max, ops);
    let only_w0 = [(W0, stats(&[20 * SEC]))];
    assert!(!min.observe(&only_w0).unwrap());
    assert!(max.observe(&only_w0).unwrap());
    assert_eq!((min.global_us(), max.global_us()), (0, 10 * SEC));
    assert_eq!(min.values_us(), BTreeMap::from([(W0, 10 * SEC)]));
}

#[test]
fn stats_of_one_operator_from_several_tasks_merge() {
    let mut t = WatermarkTracker::new(WatermarkPolicy::Min, [(W0, 0)]);
    t.observe(&[
        (W0, stats(&[3 * SEC])),
        (W0, stats(&[7 * SEC])),
        (W0, EventTimeStats::EMPTY),
    ])
    .unwrap();
    assert_eq!(t.global_us(), 7 * SEC);
}

#[test]
fn a_negative_operator_value_leaves_the_global_value_at_zero() {
    let mut t = WatermarkTracker::new(WatermarkPolicy::Max, [(W0, 0)]);
    assert!(!t.observe(&[(W0, stats(&[-3_600 * SEC]))]).unwrap());
    assert_eq!(t.global_us(), 0);
    assert_eq!(t.values_us(), BTreeMap::from([(W0, -3_600 * SEC)]));
}

#[test]
fn an_unknown_operator_is_an_internal_error() {
    let mut t = WatermarkTracker::new(WatermarkPolicy::Min, [(W0, 0)]);
    let err = t.observe(&[(W1, stats(&[SEC]))]).unwrap_err();
    assert!(err.to_string().contains("watermark operator 1"), "{err}");
}

#[test]
fn restore_keeps_the_global_value_and_forgets_operator_values() {
    let ops = [(W0, 1_000), (W1, 0)];
    let mut a = WatermarkTracker::new(WatermarkPolicy::Min, ops);
    a.observe(&[(W0, stats(&[9 * SEC])), (W1, stats(&[4 * SEC]))])
        .unwrap();
    assert_eq!(a.global_us(), 4 * SEC);
    let mut b = WatermarkTracker::restore(WatermarkPolicy::Min, ops, a.global_us());
    assert_eq!(b.values_us(), BTreeMap::new());
    assert_eq!(b.next_view(), WatermarkView::both(4 * SEC));
    // Without a restart W0 keeps 8 s and the minimum moves to 8 s; after one W0 counts as 0.
    let next = [(W1, stats(&[20 * SEC]))];
    assert!(a.observe(&next).unwrap());
    assert!(!b.observe(&next).unwrap());
    assert_eq!((a.global_us(), b.global_us()), (8 * SEC, 4 * SEC));
    // A pre-1970 or unfloored checkpoint value is read as Spark would hold it.
    assert_eq!(
        WatermarkTracker::restore(WatermarkPolicy::Min, ops, -5).global_us(),
        0
    );
    assert_eq!(
        WatermarkTracker::restore(WatermarkPolicy::Min, ops, 1_999).global_us(),
        1_000
    );
}

proptest! {
    /// The global value never goes down, is a whole millisecond, is never below 0, and each view
    /// starts where the previous one evicted.
    #[test]
    fn global_value_is_monotone_and_views_chain(
        max_policy in any::<bool>(),
        delays in proptest::collection::vec(0_i64..100_000, 1..4),
        epochs in proptest::collection::vec(
            proptest::collection::vec((0_u32..4, -100_000_000_i64..100_000_000), 0..6),
            1..12,
        ),
    ) {
        let policy = if max_policy { WatermarkPolicy::Max } else { WatermarkPolicy::Min };
        let n = u32::try_from(delays.len()).unwrap();
        let mut t = WatermarkTracker::new(
            policy,
            delays.iter().enumerate().map(|(i, d)| (WatermarkId(u32::try_from(i).unwrap()), *d)),
        );
        let mut prev_view = t.next_view();
        for epoch in epochs {
            let before = t.global_us();
            let acks: Vec<_> =
                epoch.iter().map(|(id, us)| (WatermarkId(id % n), stats(&[*us]))).collect();
            let moved = t.observe(&acks).unwrap();
            prop_assert!(t.global_us() >= before);
            prop_assert_eq!(moved, t.global_us() > before);
            prop_assert!(t.global_us() >= 0);
            prop_assert_eq!(t.global_us() % 1_000, 0);
            let view = t.next_view();
            prop_assert_eq!(view.for_late_events_us, prev_view.for_eviction_us);
            prop_assert_eq!(view.for_eviction_us, t.global_us());
            prev_view = view;
        }
    }
}

// ---- Spark 4.2.0 goldens --------------------------------------------------------------------

/// Microseconds since 1970 of `YYYY-MM-DD[ T]HH:MM:SS[.ffffff][Z]` (UTC).
pub(crate) fn parse_ts(s: &str) -> i64 {
    let s = s.trim_end_matches('Z');
    let (date, time) = s.split_at(10);
    let d: Vec<i64> = date.split('-').map(|p| p.parse().unwrap()).collect();
    let time = &time[1..];
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let t: Vec<i64> = hms.split(':').map(|p| p.parse().unwrap()).collect();
    let frac_us = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}")[..6].parse::<i64>().unwrap()
    };
    // Days from civil (Howard Hinnant's algorithm).
    let (y, m) = if d[1] <= 2 {
        (d[0] - 1, d[1] + 9)
    } else {
        (d[0], d[1] - 3)
    };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * m + 2) / 5 + d[2] - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    ((days * 86_400 + t[0] * 3_600 + t[1] * 60 + t[2]) * SEC) + frac_us
}

#[test]
fn parse_ts_matches_known_values() {
    assert_eq!(parse_ts("1970-01-01T00:00:00.000Z"), 0);
    assert_eq!(parse_ts("1969-12-31 23:59:59.999"), -1_000);
    assert_eq!(parse_ts("2026-01-01 00:00:05"), 1_767_225_605 * SEC);
    assert_eq!(
        parse_ts("2026-01-01 00:00:10.123456"),
        1_767_225_610 * SEC + 123_456
    );
}

pub(crate) fn delay_ms(text: &str) -> i64 {
    let (n, unit) = text.split_once(' ').unwrap();
    assert_eq!(unit, "seconds", "delay {text}");
    n.parse::<i64>().unwrap() * 1_000
}

/// The watermark golden file of every recorded Spark version, with the version.
pub(crate) fn watermark_goldens() -> Vec<(&'static str, Value)> {
    ["4.2.0", "4.3.0"]
        .into_iter()
        .map(|version| {
            let path = format!(
                "{}/../../tests/spark-golden/streaming/watermark/spark-{version}.json",
                env!("CARGO_MANIFEST_DIR")
            );
            let golden: Value =
                serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            assert_eq!(golden["spark_version"], version);
            (version, golden)
        })
        .collect()
}

/// Every scripted run of the golden files: before each batch the tracker's global value equals
/// the watermark Spark reported for that batch. Each step's input is one epoch, and each step is
/// a restart (one `availableNow` run), so the tracker is restored from the global value first.
#[test]
fn tracker_matches_spark_watermarks() {
    for (version, golden) in watermark_goldens() {
        println!("Spark {version}");
        check_tracker(&golden);
    }
}

fn check_tracker(golden: &Value) {
    let mut checked = 0;
    for run in golden["runs"].as_array().unwrap() {
        let id = run["id"].as_str().unwrap();
        let observed = &run["observed"];
        if observed["kind"] != "steps" {
            continue;
        }
        let delays: Vec<i64> = if run["shape"] == "union_window_count_wm" {
            vec![10_000, 5_000]
        } else {
            vec![delay_ms(
                run["shape_args"]["delay"].as_str().unwrap_or("10 seconds"),
            )]
        };
        let policy = run["conf"]["spark.sql.streaming.multipleWatermarkPolicy"]
            .as_str()
            .map_or(WatermarkPolicy::Min, |p| {
                WatermarkPolicy::from_conf(p).unwrap()
            });
        let ops = (0..delays.len()).map(|i| (WatermarkId(u32::try_from(i).unwrap()), delays[i]));
        let mut t = WatermarkTracker::new(policy, ops);
        for (n, step) in observed["steps"].as_array().unwrap().iter().enumerate() {
            let ops =
                (0..delays.len()).map(|i| (WatermarkId(u32::try_from(i).unwrap()), delays[i]));
            t = WatermarkTracker::restore(policy, ops, t.global_us());
            let batches = step["batches"].as_array().unwrap();
            let mut epoch: Vec<(WatermarkId, EventTimeStats)> = Vec::new();
            for (stream, rows) in step["input"].as_array().unwrap().iter().enumerate() {
                let times: Vec<i64> = rows
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| parse_ts(r["ts"].as_str().unwrap()))
                    .collect();
                epoch.push((WatermarkId(u32::try_from(stream).unwrap()), stats(&times)));
            }
            for (b, batch) in batches.iter().enumerate() {
                let spark = parse_ts(batch["eventTime"]["watermark"].as_str().unwrap());
                assert_eq!(
                    t.global_us(),
                    spark,
                    "{id} step {n} batch {}",
                    batch["batchId"]
                );
                checked += 1;
                if b == 0 {
                    t.observe(&epoch).unwrap();
                }
            }
        }
    }
    assert!(checked >= 60, "only {checked} batches checked");
}
