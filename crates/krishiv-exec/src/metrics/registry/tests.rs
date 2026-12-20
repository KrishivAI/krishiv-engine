// SPDX-License-Identifier: Apache-2.0

//! Tests of the metrics registry: the catalogue, the fold, snapshots and the query-metric helpers.

use super::*;
use crate::context::OperatorId;
use crate::metrics::{OperatorEntry, OperatorMetrics, QueryMemory};

fn metrics_with(rows_out: u64, rows_in: u64, compute_ms: u64) -> QueryMetrics {
    let mut m = QueryMetrics::default();
    m.operators.insert(
        OperatorId(1),
        OperatorEntry {
            name: std::borrow::Cow::Borrowed("MemoryScan"),
            node: Some(0),
            role: OperatorRole::Source,
            pipelines: vec![0],
            metrics: OperatorMetrics {
                rows_out,
                batches_out: 1,
                ..OperatorMetrics::default()
            },
            extra: Vec::new(),
        },
    );
    m.operators.insert(
        OperatorId(2),
        OperatorEntry {
            name: std::borrow::Cow::Borrowed("Result"),
            node: None,
            role: OperatorRole::Sink,
            pipelines: vec![0],
            metrics: OperatorMetrics {
                rows_in,
                batches_in: 1,
                compute_time: std::time::Duration::from_millis(compute_ms),
                ..OperatorMetrics::default()
            },
            extra: Vec::new(),
        },
    );
    m.memory = QueryMemory {
        limit: Some(1 << 30),
        peak_reserved: 1 << 20,
        ..QueryMemory::default()
    };
    m
}

fn outcome<'a>(
    status: Status,
    error_class: Option<&'a str>,
    metrics: &'a QueryMetrics,
) -> QueryOutcome<'a> {
    QueryOutcome {
        class: WorkloadClass::Interactive,
        status,
        error_class,
        duration_secs: 0.25,
        metrics,
        arbitration_spills: 2,
        arbitration_aborts: 0,
        cache_hits: 3,
        cache_misses: 1,
        cancel_latency_secs: None,
    }
}

#[test]
fn fold_records_every_sourced_series() {
    let registry = MetricsRegistry::new();
    let m = metrics_with(600, 4, 120);
    registry.query_begin(WorkloadClass::Interactive);
    assert_eq!(registry.active_queries(WorkloadClass::Interactive), 1);
    registry.fold(&outcome(Status::Succeeded, None, &m));
    assert_eq!(registry.active_queries(WorkloadClass::Interactive), 0);
    assert_eq!(registry.fold_count(), 1);
    let snap = registry.snapshot();
    assert_eq!(
        snap.counter(
            "krishiv.query.count",
            &[("status", "succeeded"), ("class", "interactive")]
        ),
        Some(1.0)
    );
    assert_eq!(
        snap.counter("krishiv.query.cpu.time", &[("class", "interactive")]),
        Some(0.12)
    );
    assert_eq!(snap.counter("krishiv.query.scan.rows", &[]), Some(600.0));
    assert_eq!(snap.counter("krishiv.query.output.rows", &[]), Some(4.0));
    assert_eq!(
        snap.counter("krishiv.memory.arbitration.spills", &[]),
        Some(2.0)
    );
    assert_eq!(
        snap.counter("krishiv.cache.hits", &[("cache", "metadata")]),
        Some(3.0)
    );
    assert_eq!(
        snap.counter("krishiv.cache.misses", &[("cache", "metadata")]),
        Some(1.0)
    );
    let duration = snap
        .histograms
        .iter()
        .find(|h| h.name == "krishiv.query.duration")
        .unwrap();
    assert_eq!(duration.count, 1);
    assert_eq!(duration.sum, 0.25);
    // 0.25 lands in the 0.25 bucket and every bucket above it.
    let at = |le: f64| {
        duration
            .buckets
            .iter()
            .find(|b| b.le == le)
            .map(|b| b.count)
            .unwrap()
    };
    assert_eq!(at(0.1), 0);
    assert_eq!(at(0.25), 1);
    assert_eq!(at(300.0), 1);
    let peak = snap
        .histograms
        .iter()
        .find(|h| h.name == "krishiv.query.memory.peak")
        .unwrap();
    assert_eq!(peak.count, 1);
    assert_eq!(peak.sum, f64::from(1 << 20));
    // A 1 MiB peak exceeds the largest bound: only the overflow holds it.
    assert!(peak.buckets.iter().all(|b| b.count == 0));
    // Entries without a source emit nothing.
    for name in [
        "krishiv.query.scan.bytes",
        "krishiv.cache.evictions",
        "krishiv.io.requests",
        "krishiv.io.bytes.read",
    ] {
        assert!(
            snap.counters.iter().all(|c| c.name != name),
            "{name} emitted without a source"
        );
    }
    assert!(
        snap.histograms
            .iter()
            .all(|h| h.name != "krishiv.io.request.duration")
    );
}

#[test]
fn failures_carry_error_class_and_denials_map() {
    use krishiv_common::error::{KrishivError, OperationCanceled};
    let registry = MetricsRegistry::new();
    let m = QueryMetrics::default();
    let (status, class) = Status::from_error(None);
    assert_eq!((status, class), (Status::Succeeded, None));
    let cancelled: KrishivError = OperationCanceled {}.into();
    assert_eq!(
        Status::from_error(Some(&cancelled)),
        (Status::Cancelled, None)
    );
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Interactive,
        status: Status::Failed,
        error_class: Some("DIVIDE_BY_ZERO"),
        duration_secs: 0.0,
        metrics: &m,
        arbitration_spills: 0,
        arbitration_aborts: 0,
        cache_hits: 0,
        cache_misses: 0,
        cancel_latency_secs: None,
    });
    // Denied queries keep their class too.
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Interactive,
        status: Status::Denied,
        error_class: Some("KRISHIV_INSUFFICIENT_PERMISSIONS"),
        duration_secs: 0.0,
        metrics: &m,
        arbitration_spills: 0,
        arbitration_aborts: 0,
        cache_hits: 0,
        cache_misses: 0,
        cancel_latency_secs: None,
    });
    let snap = registry.snapshot();
    assert_eq!(
        snap.counter(
            "krishiv.query.count",
            &[
                ("status", "failed"),
                ("class", "interactive"),
                ("error_class", "DIVIDE_BY_ZERO"),
            ]
        ),
        Some(1.0)
    );
    assert_eq!(
        snap.counter(
            "krishiv.query.count",
            &[
                ("status", "denied"),
                ("class", "interactive"),
                ("error_class", "KRISHIV_INSUFFICIENT_PERMISSIONS"),
            ]
        ),
        Some(1.0)
    );
    // Succeeded and cancelled series carry no error_class.
    registry.fold(&outcome(Status::Cancelled, None, &m));
    assert_eq!(
        snap.counter(
            "krishiv.query.count",
            &[("status", "succeeded"), ("class", "interactive")]
        ),
        None
    );
    let snap = registry.snapshot();
    assert_eq!(
        snap.counter(
            "krishiv.query.count",
            &[("status", "cancelled"), ("class", "interactive")]
        ),
        Some(1.0)
    );
}

#[test]
fn error_classes_are_capped_but_counts_are_exact() {
    let registry = MetricsRegistry::new();
    let m = QueryMetrics::default();
    let classes: Vec<String> = (0..250)
        .map(|n| format!("SYNTHETIC_CLASS_{n:03}"))
        .collect();
    for class in &classes {
        registry.fold(&QueryOutcome {
            class: WorkloadClass::Interactive,
            status: Status::Failed,
            error_class: Some(class.as_str()),
            duration_secs: 0.0,
            metrics: &m,
            arbitration_spills: 0,
            arbitration_aborts: 0,
            cache_hits: 0,
            cache_misses: 0,
            cancel_latency_secs: None,
        });
    }
    let snap = registry.snapshot();
    let failed: Vec<_> = snap
        .counters
        .iter()
        .filter(|c| {
            c.name == "krishiv.query.count"
                && c.labels.iter().any(|(n, v)| n == "status" && v == "failed")
        })
        .collect();
    let named: Vec<_> = failed
        .iter()
        .filter(|c| {
            c.labels
                .iter()
                .any(|(n, v)| n == "error_class" && v != OTHER_ERROR_CLASS)
        })
        .collect();
    assert_eq!(named.len(), MAX_ERROR_CLASS_VALUES);
    let total: f64 = failed.iter().map(|c| c.value).sum();
    assert_eq!(total, 250.0);
    let overflow = snap.counter(
        "krishiv.query.count",
        &[
            ("status", "failed"),
            ("class", "interactive"),
            ("error_class", OTHER_ERROR_CLASS),
        ],
    );
    assert_eq!(overflow, Some(50.0));
}

#[test]
fn snapshot_merge_adds_counters_and_histograms() {
    let m = metrics_with(10, 2, 10);
    let first = MetricsRegistry::new();
    first.fold(&outcome(Status::Succeeded, None, &m));
    let second = MetricsRegistry::new();
    second.fold(&outcome(Status::Succeeded, None, &m));
    second.fold(&outcome(Status::Failed, Some("DIVIDE_BY_ZERO"), &m));
    let mut merged = first.snapshot();
    let before = merged.clone();
    merged.merge(&second.snapshot());
    // Associative: folding both orders gives the same snapshot.
    let mut other = second.snapshot();
    other.merge(&before);
    assert_eq!(merged, other);
    assert_eq!(
        merged.counter(
            "krishiv.query.count",
            &[("status", "succeeded"), ("class", "interactive")]
        ),
        Some(2.0)
    );
    assert_eq!(merged.counter("krishiv.query.scan.rows", &[]), Some(30.0));
    let duration = merged
        .histograms
        .iter()
        .find(|h| {
            h.name == "krishiv.query.duration"
                && h.labels
                    == vec![
                        ("status".to_owned(), "succeeded".to_owned()),
                        ("class".to_owned(), "interactive".to_owned()),
                    ]
        })
        .unwrap();
    assert_eq!(duration.count, 2);
    assert_eq!(duration.sum, 0.5);
}

#[test]
fn snapshot_merge_keeps_gauges_per_worker() {
    let registry = MetricsRegistry::new();
    registry
        .add_gauge("krishiv.memory.reserved", vec![], || Some(100))
        .unwrap();
    let mut a = registry.snapshot();
    let mut b = registry.snapshot();
    // Another worker's sample survives the merge, keyed by worker.
    b.gauges.push(GaugeSample {
        name: "krishiv.memory.reserved",
        unit: "By",
        labels: Vec::new(),
        worker_id: "other".to_owned(),
        value: 50.0,
    });
    a.merge(&b);
    assert_eq!(a.gauges.len(), 2);
    // Same worker: the merged snapshot wins.
    let mut c = registry.snapshot();
    c.gauges[0].value = 7.0;
    a.merge(&c);
    assert_eq!(a.gauges.len(), 2);
    let here = a
        .gauges
        .iter()
        .find(|g| g.worker_id == worker_id())
        .unwrap();
    assert_eq!(here.value, 7.0);
}

#[test]
fn gauges_evaluate_at_scrape_time_and_skip_absent() {
    let registry = MetricsRegistry::new();
    let cell = std::sync::Arc::new(AtomicU64::new(3));
    let read_cell = std::sync::Arc::clone(&cell);
    registry
        .add_gauge("krishiv.spill.disk.used", vec![], move || {
            Some(read_cell.load(Ordering::Relaxed))
        })
        .unwrap();
    registry
        .add_gauge("krishiv.memory.limit", vec![], || None)
        .unwrap();
    assert_eq!(registry.snapshot().gauges.len(), 1);
    cell.store(9, Ordering::Relaxed);
    // Never pushed: the scrape reads the current value.
    assert_eq!(registry.snapshot().gauges[0].value, 9.0);
    assert_eq!(registry.snapshot().gauges[0].worker_id, worker_id());
}

#[test]
fn add_gauge_rejects_unknown_metrics_and_bad_labels() {
    let registry = MetricsRegistry::new();
    assert!(
        registry
            .add_gauge("krishiv.nope", vec![], || Some(1))
            .is_err()
    );
    assert!(
        registry
            .add_gauge("krishiv.query.count", vec![], || Some(1))
            .is_err()
    );
    assert!(
        registry
            .add_gauge(
                "krishiv.cache.size",
                vec![("cache".to_owned(), "nope".to_owned())],
                || Some(1)
            )
            .is_err()
    );
    assert!(
        registry
            .add_gauge(
                "krishiv.cache.size",
                vec![("cache".to_owned(), "metadata".to_owned())],
                || Some(1)
            )
            .is_ok()
    );
}

#[test]
fn catalogue_is_stable_and_prometheus_names_collide_nowhere() {
    assert!(!CATALOGUE.is_empty());
    let mut names = HashSet::new();
    for def in CATALOGUE {
        assert!(def.name.starts_with("krishiv."), "{}", def.name);
        assert!(!def.description.is_empty(), "{}", def.name);
        assert!(!def.since.is_empty(), "{}", def.name);
        assert!(names.insert(def.name), "duplicate {}", def.name);
        for label in def.labels {
            assert!(
                LABEL_ALLOWLIST.contains(&label.name),
                "{} labels {}",
                def.name,
                label.name
            );
        }
        if def.source == MetricSource::NoSource {
            assert!(
                def.description.starts_with("No source yet:"),
                "{}",
                def.name
            );
        }
    }
    // The mechanical Prometheus rendering collides nowhere.
    let mut prom = HashSet::new();
    for def in CATALOGUE {
        let rendered = def.prometheus_name();
        assert!(!rendered.contains('.'), "{rendered}");
        assert!(prom.insert(rendered.clone()), "collision on {rendered}");
    }
    assert_eq!(CATALOGUE[0].prometheus_name(), "krishiv_query_count_total");
    assert_eq!(
        CATALOGUE
            .iter()
            .find(|d| d.name == "krishiv.query.duration")
            .unwrap()
            .prometheus_name(),
        "krishiv_query_duration_seconds"
    );
}

#[test]
fn report_lists_every_definition_for_the_snapshot_test() {
    // The insta snapshot guards names, units, kinds, labels and both
    // renderings; `cargo insta` updates it with the catalogue.
    let mut report = String::new();
    for def in CATALOGUE {
        let labels = def
            .labels
            .iter()
            .map(|l| {
                if l.values.is_empty() {
                    l.name.to_owned()
                } else {
                    format!("{}={}", l.name, l.values.join("|"))
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        report.push_str(&format!(
            "{} {} {} [{}] -> {}\n",
            def.name,
            def.kind.as_str(),
            def.unit,
            labels,
            def.prometheus_name()
        ));
    }
    insta::assert_snapshot!(report);
}

#[test]
fn dicts_shape_matches_the_python_contract() {
    let registry = MetricsRegistry::new();
    let m = metrics_with(8, 1, 5);
    registry.fold(&outcome(Status::Succeeded, None, &m));
    registry
        .add_gauge("krishiv.memory.reserved", vec![], || Some(2))
        .unwrap();
    let snap = registry.snapshot();
    for d in snap.dicts() {
        assert!(!d.name.is_empty());
        assert!(!d.unit.is_empty());
        match d.kind {
            "counter" | "gauge" => {
                assert!(d.value.is_some());
                assert!(d.buckets.is_none());
            }
            "histogram" => {
                assert!(d.value.is_none());
                let buckets = d.buckets.as_ref().unwrap();
                assert_eq!(buckets.len(), BUCKETS.len());
                assert!(d.count.is_some() && d.sum.is_some());
            }
            kind => panic!("unknown kind {kind}"),
        }
    }
    let histogram = snap
        .dicts()
        .into_iter()
        .find(|d| d.kind == "histogram")
        .unwrap();
    // Cumulative: no bucket exceeds the observation count.
    assert!(
        histogram
            .buckets
            .as_ref()
            .unwrap()
            .iter()
            .all(|(_, c)| *c <= histogram.count.unwrap())
    );
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test reads the committed reference page; no worker runs here"
)]
fn the_reference_matches_the_generated_catalogue() {
    // `docs/reference/metrics-v1.md` is generated by
    // `cargo xtask docs-metrics`; regenerate it with the catalogue.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/metrics-v1.md");
    let committed = std::fs::read_to_string(&path).unwrap();
    assert_eq!(committed, MetricsRegistry::catalogue_markdown());
}

#[test]
fn totals_derive_from_the_query_metrics() {
    let m = metrics_with(600, 4, 120);
    assert_eq!(scan_rows(&m), 600);
    assert_eq!(output_rows(&m), 4);
    assert_eq!(cpu_secs(&m), 0.12);
    assert_eq!(spill_bytes(&QueryMetrics::default()), 0);
    assert_eq!(spill_files(&QueryMetrics::default()), 0);
    // Breaker output sides are sources but not scans.
    let mut mixed = m;
    mixed.operators.insert(
        OperatorId(3),
        OperatorEntry {
            name: std::borrow::Cow::Borrowed("HashAggregate"),
            node: Some(1),
            role: OperatorRole::Source,
            pipelines: vec![0],
            metrics: OperatorMetrics {
                rows_out: 4,
                batches_out: 1,
                ..OperatorMetrics::default()
            },
            extra: Vec::new(),
        },
    );
    assert_eq!(scan_rows(&mixed), 600);
}

/// Every `krishiv_*` identifier in `text`.
fn prometheus_names_in(text: &str) -> HashSet<String> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| word.starts_with("krishiv_"))
        .map(str::to_owned)
        .collect()
}

#[expect(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "a test helper reads a committed example file; no worker runs here, and a missing file fails the test"
)]
fn monitoring_file(name: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/monitoring/streaming")
        .join(name);
    std::fs::read_to_string(path).unwrap()
}

fn emitted_names() -> HashSet<String> {
    CATALOGUE
        .iter()
        .filter(|def| def.source != MetricSource::NoSource)
        .map(MetricDef::prometheus_name)
        .collect()
}

fn stream_names() -> HashSet<String> {
    CATALOGUE
        .iter()
        .filter(|def| def.name.starts_with("krishiv.stream."))
        .map(MetricDef::prometheus_name)
        .collect()
}

#[test]
fn no_stream_metric_is_labelled_by_anything_but_state() {
    for def in CATALOGUE {
        let labels: Vec<&str> = def.labels.iter().map(|l| l.name).collect();
        if def.name == "krishiv.stream.queries" {
            assert_eq!(labels, ["state"]);
        } else if def.name.starts_with("krishiv.stream.") {
            assert!(labels.is_empty(), "{} labels {labels:?}", def.name);
        }
    }
}

#[test]
fn the_streaming_dashboard_queries_only_metrics_the_engine_emits() {
    let text = monitoring_file("grafana-dashboard.json");
    let dashboard: serde_json::Value = serde_json::from_str(&text).unwrap();
    let mut queried = HashSet::new();
    let panels = dashboard["panels"].as_array().unwrap();
    assert!(!panels.is_empty());
    for panel in panels {
        let targets = panel["targets"].as_array().unwrap();
        assert!(!targets.is_empty(), "{}", panel["title"]);
        for target in targets {
            let names = prometheus_names_in(target["expr"].as_str().unwrap());
            assert!(!names.is_empty(), "{}", panel["title"]);
            queried.extend(names);
        }
    }
    // Every query reads an emitted metric, and every stream gauge has a panel.
    assert_eq!(queried, stream_names());
    let variable = dashboard["templating"]["list"][1]["query"]
        .as_str()
        .unwrap();
    assert!(prometheus_names_in(variable).is_subset(&emitted_names()));
}

#[test]
fn the_streaming_alerts_read_only_metrics_the_engine_emits() {
    let text = monitoring_file("alerts.yml");
    let rules: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .collect();
    let names = prometheus_names_in(&rules.join("\n"));
    assert!(!names.is_empty());
    let emitted = stream_names();
    let unknown: Vec<&String> = names.difference(&emitted).collect();
    assert!(unknown.is_empty(), "alerts read {unknown:?}");
}
