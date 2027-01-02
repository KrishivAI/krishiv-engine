---
description: "Export traces and metrics from krishiv server over OTLP, turn on JSON logs and OTLP export from a Rust application, and find Krishiv's metrics."
---

# Observability

`krishiv server` exports traces and metrics over OTLP when you [give it a collector](#otlp-export-from-krishiv-server).
In a Rust application, the JSON logs and the OTLP export are library APIs in the `krishiv-session` crate: nothing
starts them for you, the application installs them into its own [`tracing`](https://docs.rs/tracing) subscriber. The
`krishiv` command line writes the JSON logs when `KRISHIV_LOG=json` is set.

## OTLP export from `krishiv server`

The exporter is behind the cargo feature `telemetry-otlp`, which the released binaries, wheels and container image do
not include. Build the command line with it:

```sh
cargo build --release -p krishiv-cli --features server,telemetry-otlp
```

Then name the collector's base URL (OTLP/HTTP, `http://` or `https://`):

```sh
krishiv server --conf krishiv.telemetry.otlp.endpoint=http://localhost:4318
```

Query spans go to `/v1/traces` as they end, and the engine's metrics to `/v1/metrics` every 60 seconds. Without the
endpoint nothing is exported, whatever `OTEL_*` variables are set. A build without the feature does not start when the
endpoint is set. These settings are read once, at startup.

| Setting | Meaning |
|---|---|
| `krishiv.telemetry.otlp.endpoint` | The collector's base URL. |
| `krishiv.telemetry.otlp.headersFile` | A file of HTTP headers to send, for example an API key. |
| `krishiv.telemetry.otlp.queryText` | `true` puts the sanitized query text on spans (`db.query.text`). Default `false`. |

The headers file has one `Name: value` per line; blank lines and lines starting with `#` are skipped. A line of another
shape stops the server at startup, with an error that gives the line number and not its content:

```text
# collector credentials
Authorization: Bearer <token>
```

By default spans carry the query summary (`db.query.summary`) and not the query text, and error status messages are
left empty.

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

`OtlpConfig` also takes `headers` (for an API key), a timeout and `query_text` (default `false`: spans do not carry the
query text). Neither exporter follows a redirect, so the headers go only to the configured endpoint.
`otlp::OtlpMetrics` pushes the session's metrics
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
[EXPLAIN ANALYZE](../reference/explain-analyze.md). For streaming queries, see
[Monitor streaming queries](../guides/streaming-monitoring.md).
