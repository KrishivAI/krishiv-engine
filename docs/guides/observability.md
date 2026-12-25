---
description: "Turn on JSON logs and OTLP trace export from a Rust application, and scrape Krishiv's metrics."
---

# Observability from Rust

Krishiv's JSON logs and OTLP export are library APIs in the `krishiv-session` crate. Nothing starts them for you: an
application installs them into its own [`tracing`](https://docs.rs/tracing) subscriber. The `krishiv` command line
installs the JSON logs when `KRISHIV_LOG=json` is set.

## JSON logs

Enable the `telemetry-logs` feature and call `install_json_logs`:

```toml
[dependencies]
krishiv-session = { version = "0.3", features = ["telemetry-logs"] }
```

```rust
// Not compiled as a doc test: it needs the `telemetry-logs` feature.
// Writes one JSON object per event to standard error, at INFO and above,
// at most 20 events per call site per second.
krishiv_session::logging::install_json_logs(20)?;
```

Each line has `timestamp`, `level`, `fields`, `target` and the span list, with the query and session ids on the
`krishiv.query` span. Statement text is sanitized, and the planner's warnings (which can quote literals) are never
written. To send the logs elsewhere or combine them with other layers, use `logging::json_layer(per_second, writer)`
on your own `tracing_subscriber::registry()`. `install_json_logs` returns an error if a global subscriber is already set.

## OTLP traces

Enable `telemetry-otlp`. Spans go to an OTLP/HTTP collector (protobuf bodies, rustls); the endpoint is the
collector's base URL and `/v1/traces` is appended.

```toml
krishiv-session = { version = "0.3", features = ["telemetry-otlp"] }
tracing-subscriber = "0.3"
```

```rust
// Not compiled as a doc test: it needs the `telemetry-otlp` feature and a collector.
use krishiv_session::otlp::{OtlpConfig, OtlpTracing};
use tracing_subscriber::prelude::*;

let mut config = OtlpConfig::new("http://localhost:4318");
config.service_name = "my-app".into();
let tracing = OtlpTracing::new(&config)?;
tracing_subscriber::registry().with(tracing.layer()).init();

// ... run queries: each one is a `krishiv.query` span ...

tracing.flush()?; // before the process exits
```

`OtlpConfig` also takes `headers` (for an API key) and a timeout. `otlp::OtlpMetrics` pushes the session's metrics
snapshot to the collector on an interval. The module exposes OpenTelemetry types, so it is not covered by semver.

## Trace ids on errors

When a Spark Connect or Flight SQL request to `krishiv server` carries a valid W3C `traceparent` and fails, the
answer names the trace: the
`x-krishiv-trace-id` header (or trailer, next to `grpc-status`) holds the 32-hex trace id, and a Spark Connect
error also has it as `traceId` in its `ErrorInfo` metadata. Quote it to find the request in your traces. A request
without `traceparent` is answered as before; the server does not make up an id. Errors of the SQL statement API
and the admin API do not carry it yet.

## Debug logs for one session or tenant

On a `krishiv server` that writes JSON logs (`KRISHIV_LOG=json`), a caller with `manage` on the cluster can raise
one session or one tenant to DEBUG without a restart:

```sh
curl -X PUT "$ADMIN/api/admin/v1/logLevels" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"sessionId": "...", "durationSeconds": 900}'
```

Name either `sessionId` or `tenant`. The raise ends by itself after at most 2 hours; `durationSeconds` 0 ends it at
once. Raised records go to stderr as JSON lines. So that they never hold statement values, every text field is
written as `?` except ids and error class names. Records written outside a query's span, for example by a background
task, are not attributed to a session and are not raised. The raise is held in memory by the server that took the
call.

## Diagnostic bundle for one query

To report a problem with a query, fetch its diagnostic bundle by query id:

```sh
curl "$ADMIN/api/admin/v1/queries/$QUERY_ID/diagnostics" -H "Authorization: Bearer $TOKEN"
```

The `bundle` field is a JSON document with the server version, the query's state, timings, error class, statement and
stored profile. It holds no rows and no error message, and every literal in the statement and the plan is masked.
The profile is there only when the server keeps history (`krishiv.history.path`); otherwise `profile_absent` says
why. You can fetch the bundle of your own query. A caller with `monitor` can fetch anyone's, and also gets the
server's configuration, with sensitive values withheld. The configuration is the server's, not the overrides one
session set. Table and column names, tags and the user name stay readable, so look through the document before you
send it on.

## Metrics

Metric names, labels and units are in [metrics v1](../reference/metrics-v1.md). Query-level numbers are in
[EXPLAIN ANALYZE](../reference/explain-analyze.md).
