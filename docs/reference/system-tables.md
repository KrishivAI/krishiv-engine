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
| `system.sessions` | one per client session, with its principal, client type, state and running queries |
| `system.streams` | one per streaming query: its principal, state, delivery guarantee, source and watermark lag, input rate, epoch latency, checkpoint time, size and alignment, backpressure, state size and late rows dropped; a metric not measured yet is NULL. Experimental, as the other tables |
| `system.operators` | one per operator of a query, with its metrics |
| `system.catalogs` | the catalogs the caller may see |
| `system.memory` | the memory pool and its reservations |
| `system.metrics` | the engine's metrics, as rows |
| `system.caches` | cached relations and checkpoints of the session |
| `system.resource_groups` | each resource group's limits and current load ([Resource groups](../guides/resource-groups.md)) |
| `system.partition_advice` | the partition column the query history suggests for each table |
| `system.ai.calls` | one per request to an AI model ([below](#systemaicalls)) |
| `system.capabilities` | what this build and server offer |

Run `DESCRIBE system.<table>` for the columns of your version.

In `system.queries` and `system.sessions`, `delegated_by` names the service that acted for the principal and `actor` the
agent or token it acted for them with, as the platform named it. Both are null when the principal connected directly.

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

## `system.capabilities`

Stability: stable since 0.3 for the row shape and the `surface` rows. The set of `feature` row names is experimental, because it follows the build's Cargo features.

Every row is `(kind, name, value, detail)`, all text:

- `surface` rows name an interface the server offers and the revision it speaks, for example `system_tables` and the
  admin API ([Admin API](admin-api.md)). A client reads these to find out which interfaces it can use.
- `feature` rows name a compiled-in feature (for example `cloud`) and whether it is on.

The admin API's `GetCapabilities` returns the same rows.
