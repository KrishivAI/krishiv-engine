// SPDX-License-Identifier: Apache-2.0
//! Integration test (feature `metrics-prometheus`): `GET /metrics` serves
//! the registry snapshot as Prometheus text, is absent when disabled, and
//! never changes a counter.
#![cfg(feature = "metrics-prometheus")]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_exec::{
    BUCKETS, CATALOGUE, MetricDef, MetricKind, MetricSource, MetricsRegistry, QueryOutcome, Status,
    WorkloadClass,
};
use krishiv_server::metrics::{SnapshotProvider, router_with_metrics, router_with_metrics_auth};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn full_registry() -> Arc<MetricsRegistry> {
    let registry = Arc::new(MetricsRegistry::new());
    registry.query_begin(WorkloadClass::Interactive);
    registry.observe_queue_wait(WorkloadClass::Interactive, 0.01);
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Interactive,
        status: Status::Succeeded,
        error_class: None,
        duration_secs: 0.25,
        metrics: &krishiv_exec::QueryMetrics::default(),
        arbitration_spills: 2,
        arbitration_aborts: 1,
        cache_hits: 3,
        cache_misses: 1,
        cancel_latency_secs: None,
    });
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Batch,
        status: Status::Failed,
        error_class: Some("DIVIDE_BY_ZERO"),
        duration_secs: 0.5,
        metrics: &krishiv_exec::QueryMetrics::default(),
        arbitration_spills: 0,
        arbitration_aborts: 0,
        cache_hits: 0,
        cache_misses: 0,
        cancel_latency_secs: None,
    });
    // A cancelled query with a reason: the cancel-latency histogram's sample.
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Interactive,
        status: Status::Cancelled,
        error_class: Some("OPERATION_CANCELED"),
        duration_secs: 0.1,
        metrics: &krishiv_exec::QueryMetrics::default(),
        arbitration_spills: 0,
        arbitration_aborts: 0,
        cache_hits: 0,
        cache_misses: 0,
        cancel_latency_secs: Some(0.01),
    });
    for class in ["interactive", "batch", "background", "agent"] {
        registry
            .add_gauge(
                "krishiv.query.active",
                vec![("class".to_owned(), class.to_owned())],
                || Some(0),
            )
            .unwrap();
    }
    registry
        .add_gauge("krishiv.history.write_failures", Vec::new(), || Some(2))
        .unwrap();
    // The Delta gauges, as a runtime built with the session's `delta` feature registers them,
    // so the exporter's text for them is checked in every build.
    for (name, value) in [
        ("krishiv.iceberg.signer.calls", 4),
        ("krishiv.delta.log_pool.wait_ms", 5),
        ("krishiv.delta.snapshot_cache.hits", 3),
        ("krishiv.delta.snapshot_cache.misses", 1),
    ] {
        registry
            .add_gauge(name, Vec::new(), move || Some(value))
            .unwrap();
    }
    for name in ["krishiv.events.dropped", "krishiv.events.queue_depth"] {
        registry.add_gauge(name, Vec::new(), || Some(0)).unwrap();
    }
    // The stream gauges, as the session's stream registry registers them.
    for state in ["starting", "running", "stopped", "failed"] {
        registry
            .add_gauge(
                "krishiv.stream.queries",
                vec![("state".to_owned(), state.to_owned())],
                || Some(0),
            )
            .unwrap();
    }
    for def in CATALOGUE {
        if def.name.starts_with("krishiv.stream.") && def.labels.is_empty() {
            registry
                .add_gauge(def.name, Vec::new(), || Some(0))
                .unwrap();
        }
    }
    registry
        .add_gauge("krishiv.memory.reserved", Vec::new(), || Some(8))
        .unwrap();
    registry
        .add_gauge("krishiv.memory.limit", Vec::new(), || Some(16))
        .unwrap();
    registry
        .add_gauge("krishiv.python.workers.resident", Vec::new(), || Some(32))
        .unwrap();
    registry
        .add_gauge("krishiv.spill.disk.used", Vec::new(), || Some(0))
        .unwrap();
    registry
        .add_gauge(
            "krishiv.cache.size",
            vec![("cache".to_owned(), "metadata".to_owned())],
            || Some(4),
        )
        .unwrap();
    registry
        .add_gauge(
            "krishiv.build.info",
            vec![
                ("version".to_owned(), "0.1.0".to_owned()),
                ("git_sha".to_owned(), "abc".to_owned()),
            ],
            || Some(1),
        )
        .unwrap();
    registry
}

fn provider(registry: &Arc<MetricsRegistry>) -> SnapshotProvider {
    let registry = Arc::clone(registry);
    Arc::new(move || registry.snapshot())
}

async fn serve(router: axum::Router) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });
    addr
}

async fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(10), s.read_to_end(&mut out))
        .await
        .expect("read timed out")
        .unwrap();
    String::from_utf8(out).unwrap()
}

fn body(response: &str) -> &str {
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or("")
}

/// One parsed sample line.
#[derive(Debug)]
struct Sample {
    name: String,
    labels: Vec<(String, String)>,
    value: f64,
}

/// One parsed metric: HELP/TYPE lines plus samples.
#[derive(Debug, Default)]
struct Metric {
    help: bool,
    type_line: Option<String>,
    samples: Vec<Sample>,
}

/// Strictly parses what the route emits: HELP/TYPE/sample lines only, no
/// timestamps, no other comments.
fn parse(text: &str) -> Result<BTreeMap<String, Metric>, String> {
    let mut metrics: BTreeMap<String, Metric> = BTreeMap::new();
    for (index, line) in text.lines().enumerate() {
        let line_no = index + 1;
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, _) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {line_no}: HELP without text"))?;
            metrics.entry(base_of(name)).or_default().help = true;
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {line_no}: TYPE without kind"))?;
            if !matches!(kind, "counter" | "gauge" | "histogram") {
                return Err(format!("line {line_no}: bad TYPE {kind:?}"));
            }
            let entry = metrics.entry(base_of(name)).or_default();
            if entry.type_line.replace(kind.to_owned()).is_some() {
                return Err(format!("line {line_no}: duplicate TYPE for {name}"));
            }
        } else if line.starts_with('#') {
            return Err(format!("line {line_no}: unexpected comment"));
        } else {
            let sample = parse_sample(line, line_no)?;
            metrics
                .entry(base_of(&sample.name))
                .or_default()
                .samples
                .push(sample);
        }
    }
    Ok(metrics)
}

fn base_of(name: &str) -> String {
    for suffix in ["_bucket", "_count", "_sum"] {
        if let Some(base) = name.strip_suffix(suffix) {
            return base.to_owned();
        }
    }
    name.to_owned()
}

fn parse_sample(line: &str, line_no: usize) -> Result<Sample, String> {
    let bad = |why: &str| format!("line {line_no}: {why} in {line:?}");
    let at = line.find(['{', ' ']).ok_or_else(|| bad("no value"))?;
    let (name, rest) = line.split_at(at);
    let (labels, value) = if let Some(braced) = rest.strip_prefix('{') {
        // The closing brace is the first `}` outside a quoted value:
        // values may hold `,`/`}`/`=` themselves.
        let end = labels_end(braced).ok_or_else(|| bad("unclosed labels"))?;
        let value = braced[end + 1..].trim_start_matches(' ');
        if value.is_empty() || value.contains(' ') {
            return Err(bad("bad value"));
        }
        (parse_labels(&braced[..end], line_no)?, value)
    } else {
        let value = rest.trim_start_matches(' ');
        if value.is_empty() || value.contains(' ') {
            return Err(bad("bad value"));
        }
        (Vec::new(), value)
    };
    Ok(Sample {
        name: name.to_owned(),
        labels,
        value: value
            .parse::<f64>()
            .map_err(|_| bad("value is not a float"))?,
    })
}

/// The index of the `}` closing a label set: the first `}` outside a
/// quoted value (quotes honor backslash escapes).
fn labels_end(braced: &str) -> Option<usize> {
    let mut in_quotes = false;
    let mut escaped = false;
    for (index, c) in braced.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_quotes = false;
            }
        } else if c == '"' {
            in_quotes = true;
        } else if c == '}' {
            return Some(index);
        }
    }
    None
}

fn parse_labels(text: &str, line_no: usize) -> Result<Vec<(String, String)>, String> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for pair in split_labels(text) {
        let (name, quoted) = pair
            .split_once('=')
            .ok_or_else(|| format!("line {line_no}: bad label {pair:?}"))?;
        let value = quoted
            .strip_prefix('"')
            .and_then(|q| q.strip_suffix('"'))
            .ok_or_else(|| format!("line {line_no}: label {name} is not quoted"))?;
        out.push((name.to_owned(), unescape(value, line_no)?));
    }
    Ok(out)
}

/// Splits a label set on top-level commas: values may hold commas.
fn split_labels(text: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;
    for (index, c) in text.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_quotes = false;
            }
        } else if c == '"' {
            in_quotes = true;
        } else if c == ',' {
            parts.push(&text[start..index]);
            start = index + 1;
        }
    }
    parts.push(&text[start..]);
    parts
}

fn unescape(value: &str, line_no: usize) -> Result<String, String> {
    let mut out = String::new();
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('"') => out.push('"'),
            Some('n') => out.push('\n'),
            other => return Err(format!("line {line_no}: bad escape \\{other:?}")),
        }
    }
    Ok(out)
}

fn label<'a>(sample: &'a Sample, name: &str) -> Option<&'a str> {
    sample
        .labels
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

#[tokio::test]
async fn metrics_serves_every_sourced_catalogue_metric() {
    // `krishiv server` merges its authentication counters into the engine's snapshot
    // (`ServerAuth::metrics`); a sample of each stands in for them here.
    let registry = full_registry();
    let with_auth: SnapshotProvider = Arc::new(move || {
        let mut snapshot = registry.snapshot();
        let sample = |name: &'static str, second: (&str, &str)| krishiv_exec::CounterSample {
            name,
            unit: "{request}",
            labels: vec![
                ("surface".to_owned(), "metrics".to_owned()),
                (second.0.to_owned(), second.1.to_owned()),
            ],
            value: 1.0,
        };
        snapshot.merge(&krishiv_exec::MetricsSnapshot {
            counters: vec![
                sample("krishiv.auth.failed", ("method", "none")),
                sample("krishiv.auth.denied", ("privilege", "MONITOR")),
                // `krishiv server` merges the Flight SQL request counter
                // (`FlightSqlServer::metrics`) the same way.
                krishiv_exec::CounterSample {
                    name: "krishiv.flight_sql.requests",
                    unit: "{request}",
                    labels: vec![
                        ("command".to_owned(), "statement_query".to_owned()),
                        ("outcome".to_owned(), "ok".to_owned()),
                    ],
                    value: 1.0,
                },
            ],
            ..krishiv_exec::MetricsSnapshot::default()
        });
        snapshot
    });
    let addr = serve(router_with_metrics(true, with_auth)).await;
    let response = get(addr, "/metrics").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response
            .to_lowercase()
            .contains("content-type: text/plain; version=0.0.4"),
        "{response}"
    );
    let parsed = parse(body(&response)).unwrap();
    for def in CATALOGUE {
        if def.source == MetricSource::NoSource {
            assert!(
                !parsed.contains_key(&def.prometheus_name()),
                "{} emits without a source",
                def.name
            );
            continue;
        }
        let metric = parsed.get(&def.prometheus_name()).unwrap_or_else(|| {
            panic!(
                "{} ({}) missing from:\n{}",
                def.name,
                def.prometheus_name(),
                body(&response)
            )
        });
        assert!(metric.help, "{} has no HELP", def.name);
        assert_eq!(
            metric.type_line.as_deref(),
            Some(def.kind.as_str()),
            "{} has a bad TYPE",
            def.name
        );
        assert!(!metric.samples.is_empty(), "{} has no samples", def.name);
    }
    // Histogram buckets are cumulative and end in +Inf.
    let duration = &parsed["krishiv_query_duration_seconds"];
    let buckets: Vec<&Sample> = duration
        .samples
        .iter()
        .filter(|s| {
            s.name == "krishiv_query_duration_seconds_bucket"
                && label(s, "status") == Some("succeeded")
        })
        .collect();
    assert_eq!(buckets.len(), BUCKETS.len() + 1);
    let mut previous = 0.0;
    for sample in &buckets {
        assert!(sample.value >= previous, "buckets are not cumulative");
        previous = sample.value;
    }
    assert_eq!(label(buckets[buckets.len() - 1], "le"), Some("+Inf"));
    let count = duration
        .samples
        .iter()
        .find(|s| {
            s.name == "krishiv_query_duration_seconds_count"
                && label(s, "status") == Some("succeeded")
        })
        .unwrap();
    assert_eq!(buckets[buckets.len() - 1].value, count.value);
    assert!(duration.samples.iter().any(|s| {
        s.name == "krishiv_query_duration_seconds_sum" && label(s, "status") == Some("succeeded")
    }));
    // Counters use the OpenMetrics `_total` name.
    assert!(parsed.contains_key("krishiv_query_count_total"));
    // The Delta gauges report the fixture's fixed values.
    for (metric, value) in [
        ("krishiv.iceberg.signer.calls", 4.0),
        ("krishiv.delta.log_pool.wait_ms", 5.0),
        ("krishiv.delta.snapshot_cache.hits", 3.0),
        ("krishiv.delta.snapshot_cache.misses", 1.0),
    ] {
        let name = CATALOGUE
            .iter()
            .find(|d| d.name == metric)
            .map(MetricDef::prometheus_name)
            .unwrap_or_else(|| panic!("{metric} is not in the catalogue"));
        let gauge = &parsed[&name];
        assert_eq!(gauge.samples.len(), 1, "{name}: {:?}", gauge.samples);
        assert_eq!(gauge.samples[0].value, value, "{name}");
    }
    // The history write-failure gauge reports the 2 the fixture's source returns; the exporter adds the worker_id label
    // to every gauge and nothing else.
    let failures = &parsed["krishiv_history_write_failures"];
    assert_eq!(failures.samples.len(), 1, "{:?}", failures.samples);
    assert_eq!(failures.samples[0].name, "krishiv_history_write_failures");
    let label_names: Vec<&str> = failures.samples[0]
        .labels
        .iter()
        .map(|(k, _)| k.as_str())
        .collect();
    assert_eq!(
        label_names,
        ["worker_id"],
        "{:?}",
        failures.samples[0].labels
    );
    assert_eq!(failures.samples[0].value, 2.0);
    // The base routes still serve beside /metrics.
    let version = get(addr, "/api/v1/version").await;
    assert!(version.starts_with("HTTP/1.1 200"), "{version}");
}

#[tokio::test]
async fn metrics_is_absent_when_disabled() {
    let addr = serve(router_with_metrics(false, provider(&full_registry()))).await;
    let response = get(addr, "/metrics").await;
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    assert!(
        response
            .to_lowercase()
            .contains("content-type: application/json"),
        "{response}"
    );
    assert!(!body(&response).contains("# HELP"), "{response}");
}

#[tokio::test]
async fn scraping_does_not_change_counters() {
    let registry = full_registry();
    let before = registry.snapshot();
    let addr = serve(router_with_metrics(true, provider(&registry))).await;
    let first = get(addr, "/metrics").await;
    let second = get(addr, "/metrics").await;
    assert!(first.starts_with("HTTP/1.1 200"), "{first}");
    assert_eq!(body(&first), body(&second));
    assert_eq!(registry.snapshot(), before);
    assert_eq!(registry.fold_count(), 3);
}

#[tokio::test]
async fn label_values_escape() {
    // Quotes, backslashes, newlines, commas, braces and `=`: every
    // separator the text format gives meaning.
    let nasty = "Q\"U\\OTE\nX,A=B}C{D";
    let registry = Arc::new(MetricsRegistry::new());
    registry.fold(&QueryOutcome {
        class: WorkloadClass::Interactive,
        status: Status::Failed,
        error_class: Some(nasty),
        duration_secs: 0.0,
        metrics: &krishiv_exec::QueryMetrics::default(),
        arbitration_spills: 0,
        arbitration_aborts: 0,
        cache_hits: 0,
        cache_misses: 0,
        cancel_latency_secs: None,
    });
    let addr = serve(router_with_metrics(true, provider(&registry))).await;
    let response = get(addr, "/metrics").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let text = body(&response).to_owned();
    assert!(text.contains("Q\\\"U\\\\OTE\\nX,A=B}C{D"), "{text}");
    let parsed = parse(&text).unwrap();
    let count = &parsed["krishiv_query_count_total"];
    let failed = count
        .samples
        .iter()
        .find(|s| label(s, "status") == Some("failed"))
        .unwrap();
    assert_eq!(label(failed, "error_class"), Some(nasty));
    assert_eq!(
        parsed["krishiv_query_duration_seconds"]
            .type_line
            .as_deref(),
        Some(MetricKind::Histogram.as_str())
    );
}

/// `GET path` carrying `Authorization: <authorization>` when given.
async fn get_authorized(
    addr: std::net::SocketAddr,
    path: &str,
    authorization: Option<&str>,
) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let header = authorization.map_or_else(String::new, |a| format!("Authorization: {a}\r\n"));
    let req =
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{header}Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(10), s.read_to_end(&mut out))
        .await
        .expect("read timed out")
        .unwrap();
    String::from_utf8(out).unwrap()
}

#[tokio::test]
async fn metrics_with_a_token_needs_the_bearer_header() {
    let registry = full_registry();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted: SnapshotProvider = {
        let (registry, calls) = (Arc::clone(&registry), Arc::clone(&calls));
        Arc::new(move || {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            registry.snapshot()
        })
    };
    let addr = serve(router_with_metrics_auth(
        true,
        counted,
        Some("s3cret-token"),
    ))
    .await;
    for bad in [
        None,
        Some("Bearer wrong"),
        Some("Bearer s3cret-toke"),
        Some("Basic s3cret-token"),
    ] {
        let r = get_authorized(addr, "/metrics", bad).await;
        assert!(r.starts_with("HTTP/1.1 401"), "{bad:?}: {r}");
        assert!(r.to_lowercase().contains("www-authenticate: bearer"), "{r}");
        assert_eq!(body(&r), "{\"error\":\"unauthorized\"}");
    }
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a refused scrape takes no snapshot"
    );
    let ok = get_authorized(addr, "/metrics", Some("Bearer s3cret-token")).await;
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");
    assert!(
        body(&ok).contains("krishiv_query_duration_seconds"),
        "{}",
        body(&ok)
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn metrics_without_a_token_is_unchanged_and_disabled_is_404_for_everyone() {
    let registry = full_registry();
    let open = serve(router_with_metrics_auth(true, provider(&registry), None)).await;
    let r = get_authorized(open, "/metrics", None).await;
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    // Disabled: a 404 with or without a token configured, with or without credentials.
    for token in [None, Some("s3cret-token")] {
        let off = serve(router_with_metrics_auth(false, provider(&registry), token)).await;
        for auth in [None, Some("Bearer s3cret-token")] {
            let r = get_authorized(off, "/metrics", auth).await;
            assert!(r.starts_with("HTTP/1.1 404"), "{token:?} {auth:?}: {r}");
        }
    }
    // An empty token refuses everyone rather than admitting an empty credential.
    let bad = serve(router_with_metrics_auth(
        true,
        provider(&registry),
        Some(""),
    ))
    .await;
    for auth in [None, Some("Bearer "), Some("Bearer x")] {
        let r = get_authorized(bad, "/metrics", auth).await;
        assert!(r.starts_with("HTTP/1.1 401"), "{auth:?}: {r}");
    }
}
