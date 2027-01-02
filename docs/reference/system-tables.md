---
description: "The system catalog: tables that show a session's queries, sessions, caches, memory, metrics and resource groups, and the capabilities of the server."
---

# System tables

`system` is Krishiv's own catalog of introspection tables. Query them with SQL, for example
`SELECT * FROM system.queries`. `SHOW CATALOGS` lists it next to `spark_catalog`; Spark has no such catalog (see
[known differences](../concepts/known-differences.md)).

Stability: experimental since 0.3 for the tables and their columns. A minor release may add or rename a column.
`system.queries` and `system.sessions` are the candidates to become stable in 0.4. The exception is
[`system.capabilities`](#systemcapabilities), below.

| Table | Rows |
|---|---|
| `system.queries` | one per query: its session, principal, tags, state, text, timings and usage |
| `system.query_history` | one per ended statement, kept longer than `system.queries` ([below](#systemquery_history)) |
| `system.usage` | what each statement used: CPU time, bytes, rows, files, spill and memory ([below](#systemusage)) |
| `system.sessions` | one per client session, with its principal, client type, state and running queries |
| `system.streams` | one per streaming query: its principal, state, delivery guarantee, source and watermark lag, input rate, epoch latency, checkpoint time, size and alignment, backpressure, state size, late rows dropped, freshness, backfill progress and advice about operator state; a metric not measured yet is NULL. Experimental, as the other tables |
| `system.ingest_streams` | one per push ingest call: its table, stream id, principal, state (`open`, `closed` or `failed`), last committed offset, rows, bytes and commits, the time of the oldest row not committed yet, and the error that ended it. A runtime remembers 1,000 calls; only ended ones are forgotten |
| `system.operators` | one per operator of a query, with its metrics |
| `system.catalogs` | the catalogs the caller may see |
| `system.memory` | the memory pool and its reservations |
| `system.metrics` | the engine's metrics, as rows |
| `system.caches` | cached relations and checkpoints of the session |
| `system.resource_groups` | each resource group's limits and current load ([Resource groups](../deploy/resource-groups.md)) |
| `system.partition_advice` | the partition column the query history suggests for each table |
| `system.ai.calls` | one per request to an AI model ([below](#systemaicalls)) |
| `system.pipelines` | one per deployed pipeline: owner, state, deployed version, member counts and last run; the owner sees their own, `MANAGE` on the cluster sees all ([Declarative pipelines](../guides/pipelines.md#manage-a-pipeline)) |
| `system.pipeline_runs` | one per pipeline run: trigger, refresh selection, status, error class and per-member outcome; the same visibility |
| `system.materialized_views` | one per materialized view: state, last refresh and why, freshness, sources and last error; the owner sees their own, `MANAGE` on the cluster sees all ([below](#systemmaterialized_views-and-systemmv_refreshes)) |
| `system.mv_refreshes` | one per kept refresh of a materialized view, newest first; the same visibility |
| `system.capabilities` | what this build and server offer |
| `system.materialized_view_checks` | one per drift check of a materialized view (`krishiv.ivm.driftCheckInterval`): its outcome (`clean`, `drifted`, `not_checked`, `failed`), the rows missing and extra, and the table version of the repair; your own views' unless you may see every query |

Run `DESCRIBE system.<table>` for the columns of your version.

In `system.queries`, `system.sessions`, `system.query_history` and `system.usage`, `delegated_by` names the service that
acted for the principal and `actor` the agent or token it acted for them with, as the platform named it. Both are null when the principal connected directly.
In `system.queries` and `system.sessions`, `acting_app` names the app the session belongs to, when its login token was
made for one, and is null otherwise.

## `system.query_history`

Stability: experimental since 0.4. New columns are added at the end.

One row per ended statement: who ran it, its masked text, its outcome and what it used. The outcome is `finished`,
`failed`, `denied` or `cancelled`. A statement that is still running is in `system.queries` only.

```sql
SELECT principal, outcome, count(*) AS statements, sum(cpu_ns) / 1e9 AS cpu_seconds
FROM system.query_history
GROUP BY principal, outcome;
```

- **Rows arrive a moment after the statement ends.** The query event stream writes them in the background, so a
  statement never waits for its row.
- **You see your own rows.** A principal with `MONITOR` on `system` sees every row, as for `system.queries`.
- **A value that was not measured is NULL, never 0.** `reads` and `writes`, the tables a statement read and wrote, are
  always NULL in this version.
- **`query_id` can repeat.** A Spark Connect client may use an operation id again, and each execution has its row;
  `submitted_at` tells them apart. When the outcome of an execution changes after it ended (a write whose commit
  failed), its row is replaced.
- **Never stored:** literals in the text, error messages, configuration values and results. `error_class` holds the
  error's class.
- **The history is in memory.** The runtime keeps the newest 10,000 rows, or fewer when they and those of
  `system.usage` exceed 64 MiB, and loses them when it stops. To keep every statement, use the [query event file](../deploy/query-events.md).

## `system.usage`

Stability: experimental since 0.4. New columns are added at the end.

What each statement used, with who ran it and its tags, workload class and resource group. Add `WHERE is_latest`
whenever you sum:

```sql
SELECT principal, sum(cpu_ns) / 1e9 AS cpu_seconds, sum(bytes_scanned) AS bytes_scanned
FROM system.usage
WHERE is_latest
GROUP BY principal;
```

- **The figures are cumulative.** Each row counts from the start of its execution (`window_start`) to `window_end`, so
  the rows of one execution must not be added up. `is_latest` marks the one row to count for each execution and
  worker.
- **`record_kind` is `final` or `progress`.** A `final` row has the exact figures at the end (`fidelity` is `exact`).
  A `progress` row is a sample of a running statement (`sampled`); one is kept per hour. Samples
  are taken only where a query event sink such as `krishiv.events.file.path` is set, every
  `krishiv.events.progressInterval`; otherwise a statement has its `final` rows only.
- **An execution can have two `final` rows** when its outcome changed after it ended. The older one is not
  `is_latest`.
- **A value that was not measured is NULL, never 0.** `sum` skips it.
- **You see your own rows**, or every row with `MONITOR` on `system`. Rows arrive a moment after the statement ends.
- **The rows are in memory**, with the same limits as [`system.query_history`](#systemquery_history). They are not a
  billing record: a dropped event or a full table loses rows.

`client_trace_id` and `client_span_id` in `system.queries` are the trace and span of the `traceparent` header the
client sent with the request, or else of the trace set for its session; `trace_id` holds the same trace id. All three
are null when there is neither.

## `system.ai.calls`

Experimental since 0.4. What the [AI functions](../guides/ai-functions.md) sent to models. There is a row for each
request, also one that failed or was sent again, and a row for the inputs of a batch that were answered without a
request. The server keeps the newest 10,000 rows in memory. When they are full, the user with the most rows loses the
oldest one. A restart empties the table.

A user sees their own rows. The `MONITOR` privilege shows the rows of all users. No row holds an input, an answer or an
option of the call.

| Column | Type | Meaning |
|---|---|---|
| `query_id` | STRING | the query that made the call |
| `principal` | STRING | the user who ran it |
| `function` | STRING | the function in the query, for example `ai_complete` |
| `model` | STRING | the declared name of the model |
| `provider` | STRING | the provider that serves it |
| `template_version` | INT | the version of the prompt template of the function |
| `started_at` | TIMESTAMP | when the request was sent |
| `latency_ms` | BIGINT | how long the provider took |
| `rows` | BIGINT | the inputs in the request, or the inputs answered without one |
| `tokens_in`, `tokens_out` | BIGINT | the tokens the provider reported, else NULL |
| `cached` | BOOLEAN | true when no request was sent |
| `cost` | DOUBLE | the cost at the declared prices; NULL without a price or without reported tokens |
| `error` | STRING | why the request, or the first input in it that failed, failed; else NULL |

## `system.materialized_views` and `system.mv_refreshes`

A caller sees the materialized views they own; MANAGE on the cluster sees all. A definer's statement sees
none. Both tables are empty in a build without the `delta` feature.

`system.materialized_views` has `name`, `pipeline`, `state` (`failed` when the newest refresh failed,
`fresh` once a refresh defined the view, else `stale`), `refresh_mode`, `last_refresh_at`,
`last_refresh_kind`, `last_refresh_reason`, `last_refresh_reason_text`, `freshness_lag_ms`, `sources`,
`row_count`, `size_bytes`, `error_class`, `error`, `primary_key` and `serving_index`. `pipeline`,
`freshness_lag_ms`, `size_bytes`, `error` and `serving_index` are null for now. A source that is the table of
another view the caller sees is given by that view's `name`; any other source is the store and the root of its
table.

- `refresh_mode` is how the next refresh runs: `incremental` when the view has saved state to go on from, else
  `full`. A refresh can still find that it must recompute the view.
- `last_refresh_kind`, and `kind` below, is `full` when the refresh recomputed the view, with the reason next to it.
  It is `incremental` when the refresh applied the changes of the sources, or found none.
- `row_count` is the number of rows a full refresh wrote. It is null once another commit has changed the view, and after
  a full refresh that also applied newer changes because it finished an interrupted one.

`system.mv_refreshes` lists the refreshes the view store keeps, newest first: `mv_name`, `refresh_id`,
`started_at`, `finished_at`, `kind`, `reason`, `reason_text`, `rows_inserted`, `rows_deleted`,
`duration_ms`, `error_class` and `error`. A failed refresh shows its error class only; `rows_inserted`,
`rows_deleted` and `error` are null for now.

## `system.capabilities`

Stability: stable since 0.3 for the row shape and the `surface` rows. The `format` rows and the `version` and
`replaces_since` rows are experimental since 0.4. The set of `feature` row names is experimental, because it follows the build's Cargo features.

Every row is `(kind, name, value, detail)`, all text:

- `build` rows say what is running. `version` is the exact version, to compare or match on. `replaces_since` is the
  earliest version this build replaces with no change of a default or of a documented behaviour; when it equals
  `version`, the build makes no such claim about any other version, so read the release notes before you upgrade.
- `format` rows name a stored format, the version this build writes (`value`) and what it reads (`detail`), so you can
  check that a build can open what another one wrote, before an upgrade or a rollback. See [below](#stored-formats).
- `surface` rows name an interface the server offers and the revision it speaks, for example `system_tables` and the
  admin API ([Admin API](admin-api.md)). A client reads these to find out which interfaces it can use.
- `feature` rows name a compiled-in feature (for example `cloud`) and whether it is on.

The admin API's `GetCapabilities` returns the same rows.

### Stored formats

`detail` is `reads=<oldest>-<newest>`, the versions (for `query_profile`, the major versions) this build reads. A row
with no `detail` is a format the engine only writes.

| `name` | What it is |
|---|---|
| `catalog_sqlite` | the file of a SQLite catalog; an older file is upgraded when it is opened, and a build that reads only the older version then refuses it. Only in a `krishiv` binary built with that catalog |
| `event` | [query events and usage records](../deploy/query-events.md), as `major.minor` |
| `explain_verbose` | the JSON of a verbose `EXPLAIN` |
| `grants` | the grant store file |
| `plan` | an encoded query plan. `detail` is `epoch=<written>;reads_epochs=<oldest>-<newest>` |
| `plan_features` | the plan features this build knows: how many, and their ids separated by commas. A plan that uses a feature missing from the list is refused |
| `query_history` | the query history files |
| `query_profile` | [query profile JSON](explain-analyze.md#the-json-document), as `major.minor` |

To see whether an older build can open the files after a rollback, compare the `value` of the newer build with the
range of the older one:

```sql
SELECT name, value, detail FROM system.capabilities WHERE kind = 'format' ORDER BY name;
```
