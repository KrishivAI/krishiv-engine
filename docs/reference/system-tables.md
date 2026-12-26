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
| `system.pipelines` | one per deployed pipeline: owner, state, deployed version, member counts and last run; the owner sees their own, `MANAGE` on the cluster sees all ([Deploying pipelines](../guides/deploy.md)) |
| `system.pipeline_runs` | one per pipeline run: trigger, refresh selection, status, error class and per-member outcome; the same visibility |
| `system.materialized_views` | one per materialized view: state, last refresh and why, freshness, sources and last error; the owner sees their own, `MANAGE` on the cluster sees all ([below](#systemmaterialized_views-and-systemmv_refreshes)) |
| `system.mv_refreshes` | one per kept refresh of a materialized view, newest first; the same visibility |
| `system.capabilities` | what this build and server offer |

Run `DESCRIBE system.<table>` for the columns of your version.

In `system.queries` and `system.sessions`, `delegated_by` names the service that acted for the principal and `actor` the
agent or token it acted for them with, as the platform named it. Both are null when the principal connected directly.

## `system.materialized_views` and `system.mv_refreshes`

A caller sees the materialized views they own; MANAGE on the cluster sees all. A definer's statement sees
none. Both tables are empty in a build without the `delta` feature.

`system.materialized_views` has `name`, `pipeline`, `state` (`failed` when the newest refresh failed,
`fresh` once a refresh defined the view, else `stale`), `refresh_mode` (`full`), `last_refresh_at`,
`last_refresh_kind`, `last_refresh_reason`, `last_refresh_reason_text`, `freshness_lag_ms`, `sources`,
`row_count`, `size_bytes`, `error_class`, `error`, `primary_key` and `serving_index`. `pipeline`,
`freshness_lag_ms`, `size_bytes`, `error` and `serving_index` are null for now.

`system.mv_refreshes` lists the refreshes the view store keeps, newest first: `mv_name`, `refresh_id`,
`started_at`, `finished_at`, `kind`, `reason`, `reason_text`, `rows_inserted`, `rows_deleted`,
`duration_ms`, `error_class` and `error`. A failed refresh shows its error class only; `rows_inserted`,
`rows_deleted` and `error` are null for now.

## `system.capabilities`

Stability: stable since 0.3 for the row shape and the `surface` rows. The set of `feature` row names is experimental, because it follows the build's Cargo features.

Every row is `(kind, name, value, detail)`, all text:

- `surface` rows name an interface the server offers and the revision it speaks, for example `system_tables` and the
  admin API ([Admin API](admin-api.md)). A client reads these to find out which interfaces it can use.
- `feature` rows name a compiled-in feature (for example `cloud`) and whether it is on.

The admin API's `GetCapabilities` returns the same rows.
