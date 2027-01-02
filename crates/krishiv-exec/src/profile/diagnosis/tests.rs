// SPDX-License-Identifier: Apache-2.0
//! The diagnosis of synthetic profiles, one per advisor rule, and of saved ones.

#![expect(
    clippy::disallowed_methods,
    reason = "test: reads a saved profile, not on an async worker"
)]

use std::sync::Arc;

use super::*;
use crate::metrics::OperatorEntry;
use crate::planner::{FilterGap, FilterGapReason, InputFacts, NodeFacts};
use crate::profile::ProfileNode;

const MB: u64 = 1 << 20;

fn millis(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A profile of one plan node with these operators on it.
fn profile(
    name: &str,
    facts: Option<NodeFacts>,
    ops: Vec<(&'static str, OperatorMetrics)>,
) -> QueryProfile {
    let mut metrics = QueryMetrics {
        wall_time: millis(2_000),
        ..QueryMetrics::default()
    };
    metrics.memory.peak_reserved = 100 * MB;
    for (id, (name, m)) in (1..).zip(ops) {
        metrics.operators.insert(
            OperatorId(id),
            OperatorEntry {
                name: name.into(),
                node: Some(0),
                metrics: m,
                ..OperatorEntry::default()
            },
        );
    }
    QueryProfile {
        plan: ProfileNode {
            id: Some(0),
            name: name.to_owned(),
            detail: String::new(),
            children: vec![],
            facts: facts.map(Arc::new),
        },
        metrics,
        detailed: true,
        planning: None,
        trace: None,
        identity: None,
        scans: vec![],
        hints: vec![],
        planning_ns: None,
        memory_estimate: None,
    }
}

fn spilling() -> OperatorMetrics {
    OperatorMetrics {
        drivers: 1,
        compute_time: millis(300),
        spill_write_bytes: 200 * MB,
        spilled_bytes: 210 * MB,
        spill_time: millis(700),
        ..OperatorMetrics::default()
    }
}

fn waiting_for_memory() -> OperatorMetrics {
    OperatorMetrics {
        drivers: 1,
        compute_time: millis(100),
        blocked_on_memory: millis(900),
        ..OperatorMetrics::default()
    }
}

fn skewed() -> OperatorMetrics {
    OperatorMetrics {
        drivers: 4,
        compute_time: millis(1_300),
        max_driver_compute_time: millis(1_000),
        ..OperatorMetrics::default()
    }
}

fn join(rows_in: u64, rows_out: u64) -> OperatorMetrics {
    OperatorMetrics {
        drivers: 1,
        rows_in,
        rows_out,
        compute_time: millis(400),
        ..OperatorMetrics::default()
    }
}

fn without_statistics(table: &str) -> QueryProfile {
    let input = |rows, statistics, tables: &[&str]| InputFacts {
        estimated_rows: rows,
        statistics,
        tables_without_stats: tables.iter().map(|t| (*t).to_owned()).collect(),
    };
    profile(
        "HashJoin",
        Some(NodeFacts {
            inputs: vec![input(1.0e6, true, &[]), input(1.0e6, false, &[table])],
            ..NodeFacts::default()
        }),
        vec![
            ("HashJoinProbe", join(5_000_000, 5_000_000)),
            ("HashJoinBuild", join(1_000, 0)),
        ],
    )
}

fn without_filter(reason: FilterGapReason) -> QueryProfile {
    profile(
        "HashJoin",
        Some(NodeFacts {
            filter_gaps: vec![FilterGap {
                key: 0,
                probe_key: "k".to_owned(),
                reason,
            }],
            ..NodeFacts::default()
        }),
        vec![
            ("HashJoinProbe", join(5_000_000, 1_000)),
            ("HashJoinBuild", join(10, 0)),
        ],
    )
}

fn only_finding(p: &QueryProfile) -> Finding {
    let mut d = diagnose(p, &HintSettings::default());
    assert_eq!(d.findings.len(), 1, "{d}");
    d.findings.remove(0)
}

/// Every rule's message splits into a cause without the remedy and the remedy, with the time it is about.
#[test]
fn every_rule_gives_a_cause_evidence_and_a_fix() {
    let cases = [
        (
            profile("HashAggregate", None, vec![("HashAggregate", spilling())]),
            HintCode::Spill,
            "peak memory).",
            "Raise krishiv.memory.limit, or reduce the rows it holds at once (filter or aggregate earlier).",
            700,
            &[
                ("peak_reserved_bytes", 100 * MB),
                ("spill_write_bytes", 200 * MB),
                ("spilled_bytes", 210 * MB),
            ][..],
        ),
        (
            profile("Sort", None, vec![("Sort", waiting_for_memory())]),
            HintCode::MemoryWait,
            "computed for 100 ms.",
            "Raise krishiv.memory.limit or run fewer queries at once.",
            900,
            &[
                ("blocked_on_memory_ns", 900_000_000),
                ("compute_time_ns", 100_000_000),
            ][..],
        ),
        (
            profile("Window", None, vec![("Window", skewed())]),
            HintCode::Skew,
            "of the work.",
            "Salting the key or filtering the hot values may help.",
            // 1,000 ms against a mean of 100 ms for the other three.
            900,
            &[
                ("compute_time_ns", 1_300_000_000),
                ("drivers", 4),
                ("max_driver_compute_time_ns", 1_000_000_000),
                ("max_driver_rows_out", 0),
                ("rows_out", 0),
            ][..],
        ),
        (
            without_statistics("sales"),
            HintCode::MissingStatistics,
            "it had 1,000.",
            "Run ANALYZE TABLE sales COMPUTE STATISTICS, or store it as Parquet.",
            800,
            &[("actual_rows", 1_000), ("estimated_rows", 1_000_000)][..],
        ),
        (
            without_statistics("csv files"),
            HintCode::MissingStatistics,
            "it had 1,000.",
            "Register it as a table and run ANALYZE TABLE ... COMPUTE STATISTICS, or store it as Parquet.",
            800,
            &[("actual_rows", 1_000), ("estimated_rows", 1_000_000)][..],
        ),
        (
            without_filter(FilterGapReason::Disabled),
            HintCode::RuntimeFilterOpportunity,
            "could have skipped them at the scan.",
            "Set krishiv.runtimeFilter.enabled to true.",
            800,
            &[
                ("key", 0),
                ("probe_rows_in", 5_000_000),
                ("probe_rows_out", 1_000),
            ][..],
        ),
        (
            without_filter(FilterGapReason::NoScanColumn),
            HintCode::RuntimeFilterOpportunity,
            "compare the column itself.",
            "Join on the column itself instead of an expression over it.",
            800,
            &[
                ("key", 0),
                ("probe_rows_in", 5_000_000),
                ("probe_rows_out", 1_000),
            ][..],
        ),
        (
            without_filter(FilterGapReason::Blocked),
            HintCode::RuntimeFilterOpportunity,
            "stops a filter on join key #1.",
            "Filter the probe side before the operator that stops the filter, if the result allows it.",
            800,
            &[
                ("key", 0),
                ("probe_rows_in", 5_000_000),
                ("probe_rows_out", 1_000),
            ][..],
        ),
    ];
    for (p, code, cause_ends, fix, time, evidence) in cases {
        let f = only_finding(&p);
        assert_eq!(f.code, code);
        assert_eq!(f.node, Some(0));
        assert!(f.cause.ends_with(cause_ends), "{}", f.cause);
        assert_eq!(f.fix, fix);
        let found: Vec<(&str, u64)> = f.evidence.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        assert_eq!(found, evidence, "{code:?}");
        assert_eq!(f.time, millis(time), "{code:?}");
    }
}

#[test]
fn the_finding_with_the_most_driver_time_comes_first() {
    let p = profile(
        "Window",
        None,
        vec![("Window", spilling()), ("Window", waiting_for_memory())],
    );
    let d = diagnose(&p, &HintSettings::default());
    // The advisor lists SPILL first; the wait took longer.
    let codes: Vec<_> = d.findings.iter().map(|f| f.code).collect();
    assert_eq!(codes, [HintCode::MemoryWait, HintCode::Spill]);
    assert_eq!(d.time.total(), millis(2_000));
    assert_eq!(d.slowest.len(), 2);
}

/// The hints a profile was saved with are the ones explained, whatever the thresholds are now.
#[test]
fn saved_hints_are_used_as_they_are() {
    let saved = profile("HashAggregate", None, vec![("HashAggregate", spilling())])
        .with_hints(&HintSettings::default());
    let read = QueryProfile::from_json(&saved.to_json()).unwrap();
    let off = HintSettings {
        enabled: false,
        ..HintSettings::default()
    };
    assert_eq!(diagnose(&read, &off), diagnose(&saved, &off));
    assert_eq!(diagnose(&read, &off).findings.len(), 1);
}

#[test]
fn a_message_of_another_version_keeps_its_text_and_gets_the_general_fix() {
    let mut p = profile("HashAggregate", None, vec![("HashAggregate", spilling())]);
    p.hints = vec![Hint {
        code: HintCode::Spill,
        node: Some(0),
        operator: Some(OperatorId(99)),
        message: "The aggregate wrote 3 files.".to_owned(),
        evidence: vec![],
    }];
    let f = only_finding(&p);
    assert_eq!(f.cause, "The aggregate wrote 3 files.");
    assert_eq!(
        f.fix,
        "Raise krishiv.memory.limit, or reduce the rows held at once."
    );
    // An operator the metrics do not hold has no time to report.
    assert_eq!(f.time, Duration::ZERO);
}

/// A real saved profile (TPC-H Q9) on which no rule fires.
#[test]
fn no_hint_is_no_known_cause_and_says_where_the_time_went() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../python/tests/fixtures/q09-profile.json"
    );
    let p = QueryProfile::from_json(&std::fs::read_to_string(path).unwrap()).unwrap();
    let d = diagnose(&p, &HintSettings::default());
    assert!(d.findings.is_empty(), "{d}");
    assert_eq!(d.slowest.len(), SLOWEST);
    assert!(
        d.slowest
            .windows(2)
            .all(|w| w[0].time.total() >= w[1].time.total())
    );
    let text = d.to_string();
    assert!(text.contains("No known cause"), "{text}");
    assert!(text.contains(&d.slowest[0].name), "{text}");
}

#[test]
fn planning_longer_than_the_run_is_said() {
    let mut p = profile("Scan", None, vec![]);
    p.planning_ns = Some(3_000_000_000);
    let d = diagnose(&p, &HintSettings::default());
    assert!(d.planning_dominates());
    assert_eq!(
        d.to_string(),
        "The query ran for 2000 ms after 3000 ms of planning.\nPlanning took longer than the run.\n\
         No known cause: none of the advisor's rules fired.\n"
    );
}

#[test]
fn the_text_lists_cause_evidence_and_fix() {
    let p = profile("Sort", None, vec![("Sort", waiting_for_memory())]);
    assert_eq!(
        diagnose(&p, &HintSettings::default()).to_string(),
        "The query ran for 2000 ms.\n\
         1. [MEMORY_WAIT] Sort (node 0) waited 900 ms for memory and computed for 100 ms.\n   \
         Evidence: blocked_on_memory_ns=900000000, compute_time_ns=100000000\n   \
         Driver time involved: at most 900 ms\n   \
         Fix: Raise krishiv.memory.limit or run fewer queries at once.\n\
         Driver time, summed over drivers: compute 100 ms, waiting for I/O or other drivers 0 ms, \
         waiting for memory 900 ms, freeing memory 0 ms.\n\
         Most of it was in:\n\
         - Sort (node 0): compute 100 ms, waiting for I/O or other drivers 0 ms, waiting for memory 900 ms, \
         freeing memory 0 ms\n"
    );
}

/// A spill's time is given as recorded, also when none was; an operator that freed nothing is not marked.
#[test]
fn written_data_marks_its_operator_and_the_sum() {
    // Below the advisor's threshold, so no finding tells of it.
    let untimed = OperatorMetrics {
        spill_write_bytes: MB,
        spill_time: Duration::ZERO,
        blocked_on_memory: millis(900),
        ..spilling()
    };
    // Asked for memory, it had nothing to write.
    let asked = OperatorMetrics {
        spills: 1,
        ..skewed()
    };
    let operators = vec![
        ("Sort", untimed),
        ("HashAggregate", spilling()),
        ("Scan", asked),
    ];
    let d = diagnose(&profile("Sort", None, operators), &HintSettings::default());
    let marked: Vec<_> = d
        .slowest
        .iter()
        .map(|o| (o.name.as_str(), o.time.spill, o.time.spill_incomplete))
        .collect();
    let expected = [
        ("Scan", Duration::ZERO, false),
        ("Sort", Duration::ZERO, true),
        ("HashAggregate", millis(700), true),
    ];
    assert_eq!(marked, expected);
    assert!(d.time.spill_incomplete);
    let text = d.to_string();
    assert!(
        text.contains("Driver time spent freeing memory when asked: 700 ms"),
        "{text}"
    );
    assert!(text.contains("freeing memory 0 ms recorded"), "{text}");
    assert!(text.contains("freeing memory 700 ms recorded."), "{text}");
}

/// The oldest profiles count the spills and the freed bytes, but neither the written files nor the time.
#[test]
fn freed_memory_without_its_time_is_marked() {
    let oldest = OperatorMetrics {
        spills: 1,
        spill_files: 0,
        spill_write_bytes: 0,
        spill_time: Duration::ZERO,
        ..spilling()
    };
    let d = diagnose(
        &profile("HashAggregate", None, vec![("HashAggregate", oldest)]),
        &HintSettings::default(),
    );
    assert!(d.time.spill_incomplete);
    // With its time recorded and no file written, the time is complete.
    let dropped = OperatorMetrics {
        spill_write_bytes: 0,
        ..spilling()
    };
    let d = diagnose(
        &profile("HashAggregate", None, vec![("HashAggregate", dropped)]),
        &HintSettings::default(),
    );
    assert!(!d.time.spill_incomplete);
}
