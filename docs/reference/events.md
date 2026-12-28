---
description: "The query event stream: kinds, the krishiv.event.v1 JSON schema, usage records and delivery guarantees."
---

# Query events (`krishiv.event.v1`)

The engine emits one event for every transition of a query, from one choke point: the rows of `system.queries`.
A consumer subscribes with a sink: the JSON-lines file sink (`krishiv.events.file.path`) or a sink a host links
with `EngineRuntimeBuilder::event_sink`. The runtime has one sink of its own, `records`, which keeps the rows of
[`system.query_history`](system-tables.md#systemquery_history) and [`system.usage`](system-tables.md#systemusage); its drops count in `krishiv.events.dropped` like those
of any other sink.

## Kinds

| `kind` | When | Extra members |
|---|---|---|
| `submitted` | the statement was recorded (a refused one too) | `statement_class`, `text` (always literal-masked, whatever `krishiv.system.queryText.literals` says; cut to `krishiv.events.textMaxBytes`) |
| `queued` | admission holds the query in its queue | |
| `started` | admission let it run | `resource_group`, `queued_ns` |
| `progress` | it is running: sent every `krishiv.events.progressInterval` (default `10s`; `0` sends none; otherwise at least `1s`) | `usage` so far |
| `finished` | it ended: `state` is `finished`, `failed` or `denied` | `state`, `usage`, `error_class`, `statement_class`, `result_cache_hit`, `plan_shape` |
| `cancelled` | it was cancelled | `reason`, `usage` |

A write whose commit fails after its result stream ended gets a second `finished` (state `failed`) with a higher
`seq`: keep the highest. Error messages are never carried, only the error class; no credential is.
Every event has `schema` (`krishiv.event.v1`), `minor`, `seq` (bus-wide: one counter per runtime, so interleaved queries see gaps and a reused operation id never repeats a `seq`; order the events of a query by `seq`), `emitted_at_ms`, `kind` and
`query` (`query_id`, `session_id`, `principal`, `delegated_by`, `actor`, `compute_id`, `trace_id`, `client_trace_id`, `client_span_id`, `tags`, and `stage_id`, `task_id`,
`attempt`, `worker_id`: always null in 0.3, where every event is about the whole query and comes from one process).
Consumers ignore unknown members and unknown kinds: minor versions only add (minor 1: `usage.planning_ns`; minor 2: `actor` in `query` and `usage`, the agent that runs the query for the principal, null without one; minor 3: `progress` events and `usage.bytes_by_location`; minor 4: `plan_shape`, and `client_trace_id` and `client_span_id` in `query`).

## Usage record

`plan_shape` is a fingerprint of the plan the query ran, 32 hex digits, for grouping repeated queries. Literals in
expressions count by their type only, so one statement run with other constants has one fingerprint. Everything
else in the plan still counts and is hashed: table and column names, subquery aliases, CTE names, file paths, read
options that are not secrets (a JDBC `query` option holds SQL text), `VERSION AS OF` and `TIMESTAMP AS OF` values,
sample fractions and decimal precision and scale. The hash has no key: someone who can guess such a value can check
the guess against it, so give events the access you give query metadata. It is `null` when no plan was made to
run (a refused statement, a command that runs no query); a command that reads rows to write them (`DELETE`, `UPDATE`,
`MERGE`) reports the fingerprint of a query it planned for that. It is a grouping key within one engine version:
another version may compute another value for the same statement.

`usage` is cumulative since the query started and keyed by `record_id`, an object with `session_id`, `query_id`,
`worker_id` (null in 0.3) and `seq` (a caller's operation id is unique only per session). To fold records: per
`session_id`, `query_id` and `worker_id`, keep the one with the highest `seq` (`seq` is per emitting runtime, so it
compares only within one `worker_id`). Then combine those records (in 0.3 one, with `worker_id` null) member by member:
sum the counters `cpu_ns`, `bytes_scanned`, `rows_read`, `files_read`, `bytes_written`, `rows_written`, `files_written`,
`spill_bytes` and `spill_files`; take the maximum of `peak_memory_bytes`, `wall_ns` and `queued_ns` (a peak and two
times of the whole query, which workers' records overlap); take the minimum of `window_start_ms` and the maximum of
`window_end_ms`; `record_id` is per record (the query's key is `session_id` and `query_id`), and every other member
is the same in all of a query's records. A null member counts as absent. The end figures are the usage of the
`finished` or `cancelled` event. The event schema is experimental until the design note's review findings are
settled; do not treat `record_id` as a billing-grade key yet. Members: `kind` (`progress` or `final`), `fidelity` (`sampled` for `progress`, `exact` for `final`), `principal`, `delegated_by`, `actor`, `session_id`,
`compute_id`, `workload_class`, `resource_group`, `statement_class`, `window_start_ms`, `window_end_ms`,
`wall_ns` (queue time excluded for a query that started; a query cancelled before it started reports the time since its submission), `queued_ns`, `planning_ns` (the parse, analysis, optimization and physical planning before the run, outside `wall_ns` and the queue; null for a query that never ran or was answered from the result cache; for a write, the analysis and planning of the query it runs; minor 1), `cpu_ns`, `bytes_scanned`, `rows_read`, `files_read`, `bytes_written`,
`rows_written`, `files_written`, `spill_bytes`, `spill_files`, `peak_memory_bytes`, `result_cache_hit`,
`bytes_by_location`.

`bytes_by_location` splits `bytes_scanned` and `bytes_written` by store, so that transfer can be priced: entries of
`{"location", "cloud", "region", "bytes_read", "bytes_written"}`. `location` is the store as paths print it, without
credentials (`s3://bucket`; `file://` for local files). `cloud` is `aws`, `azure`, `gcp`, `local` or `other`; an S3
store with its own endpoint is `other`. `region` is the configured region, null when none is (it is never guessed).
At most 32 stores are named; the rest add up in one entry with a null `location`. A block-cache hit is not a transfer
and shuffle is not included. When `bytes_scanned` is null, every `bytes_read` is null and stores that were only read
are left out. When combining records, add up entries with the same `location`, `cloud` and `region`.
It is not a column of `system.query_history`.
The figures of a `final` record are the `system.queries` row's.

A `progress` record carries what is counted while the query runs: `wall_ns` since execution started (null before),
`cpu_ns`, `bytes_scanned`, `bytes_written`, `bytes_by_location`, `files_written`, `spill_bytes`, `spill_files` and `peak_memory_bytes`.
`rows_read`, `files_read` and `rows_written` are counted when operators end, so they are null: not known, not zero.
A query that waits in the admission queue gets no `progress` event.

## Delivery

Each sink has a bounded queue (`krishiv.events.queueCapacity`) and its own thread; emitting never blocks and never
fails a query. A full queue drops `progress` events first, then the oldest non-terminal event, and a terminal event
only when nothing else can go; drops are counted (`krishiv.events.dropped`, gauge `krishiv.events.queue_depth`). A sink's `accept` filter runs on its own thread after dequeue, so the queue and these counts include kinds the sink would reject.
`krishiv.events.dropped` counts queue drops (a full queue, a queue closed because its thread did not start, a queue not drained at shutdown). A sink's reported write failures are counted there too (`EventSink::lost`: the JSON-lines sink counts the events of a batch it could not write, less those already flushed); a failed write cuts the segment back to its last flushed whole line and moves the sink to a new segment. The contract is: never blocks a query, every queue loss is counted, the final usage is recoverable from
`system.queries` while the row is held. Dropping a runtime waits up to 5 s per sink for its queue to drain.

## Sending the event file over HTTP (experimental)

A build with the `events-http` feature can post the event file to an HTTP endpoint. The contract may change before
the keys are promoted. The sender follows the segments of `krishiv.events.file.path` (so that key is required), which
means a receiver that is down, or an engine restart, loses nothing that is still on disk.

| Key (cluster, startup) | Default | |
|---|---|---|
| `krishiv.experimental.events.http` | `false` | The gate. On without the feature, startup fails. |
| `krishiv.events.http.endpoint` | none | Full URL. `https`, or `http` to a loopback address; a URL with user-info is refused. |
| `krishiv.events.http.tokenFile` | none | A file holding the bearer token, read again for each request. |
| `krishiv.events.http.caFile` | none | PEM roots; when set, only these are trusted. |
| `krishiv.events.http.kinds` | `usage` | `usage`: `finished`, `cancelled`, `progress`; `all`: every event. |

Each request is a `POST` of `application/x-ndjson`: the file's lines as they are, at most 500 events or 4 MiB, with
`Krishiv-Ring`, `Krishiv-From` and `Krishiv-To` (`segment:offset` of the first byte and past the last byte of the
batch) and an `Idempotency-Key`. A batch at or below the position a receiver holds for the ring is a repeat. Delivery is
at least once. `2xx` accepts. `400`, `413` and `422` halve the batch; a single refused line is skipped only after the
receiver has accepted a batch, and at most three in a row. Every other answer, a wrong endpoint included, is retried
with the cursor held (1 s doubling to 60 s, `Retry-After` honoured up to 10 min). No redirect is followed and proxy
settings are ignored. Gauges: `krishiv.events.http.sent`, `.rejected`, `.lost_segments`, `.lag_bytes` and
`.last_success` (alert on this one).

The token is good for records ingest of this one compute and nothing else; code that runs as the engine process or its
user can read the token file, so a receiver treats these records as the compute's own claim.

Not built yet: audit events, an OTLP logs sink.
