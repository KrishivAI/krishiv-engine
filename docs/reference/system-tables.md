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
| `event` | [query events and usage records](../guides/query-events.md), as `major.minor` |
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
