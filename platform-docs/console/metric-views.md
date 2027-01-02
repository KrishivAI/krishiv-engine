---
description: "Metric views in a workspace: what they are, who may create, read, query and drop one, and what does not work yet."
---

# Metric views

> **Draft.** Metric views in a workspace need an engine of 0.4.0 or later, which is not released yet. With an older
> engine `CREATE VIEW ... WITH METRICS` in a workspace catalog is refused, so a workspace has none to show.

A metric view defines measures, such as revenue, and the dimensions to group them by, so that every query of a
metric uses the same definition. You query it by wrapping each measure in `measure()`. The syntax is Spark 4.2's
`CREATE VIEW ... WITH METRICS`: see the engine's
[metric views guide](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/metric-views.md).

## What a compute needs

- An engine of 0.4.0 or later. For local computes, set `KRISHIV_COMPUTES_LOCAL_ENGINE_CATALOGS` and
  `KRISHIV_COMPUTES_LOCAL_ENGINE_METRIC_VIEWS` to `true` (see [Settings](../reference/settings.md)); a compute that is
  already running takes the change when it next starts. Do not set the second one for an older engine: its computes
  then do not start. Computes on Kubernetes do not keep metric views yet.
- For local computes, also `KRISHIV_LISTEN_COMPUTE_INTERNAL` (a loopback address, such as `127.0.0.1:8472`) and
  `KRISHIV_STORAGE_ROOT` (a `file://` folder). Without either, computes get no workspace catalogs at all, and only a
  line in the platform's log says so.
- A session of Spark 4.2 or later. The SQL editor has one; a PySpark client gets the Spark version it was made for, so
  PySpark 4.1 or older cannot run `CREATE VIEW ... WITH METRICS`.

To change a definition, use `CREATE OR REPLACE VIEW`: `ALTER VIEW ... AS` is refused for a metric view.

## Read a definition

**Catalog** in the console lists metric views with the other objects of a schema. What the **Definition** tab shows is
described under [Metric views](catalog.md#metric-views) on the catalog page.

## Access

| To | You need |
| --- | --- |
| Create one | `CREATE VIEW` on the schema, and to see each table and view it names as its source |
| Replace or drop one | `MANAGE` on the metric view |
| See its definition | `READ` on the metric view |
| Query it | `READ` on the metric view, and access to read its source |

A metric view does not lend its creator's access: each person who queries it reads the source with their own.

A dropped metric view goes to the trash for 7 days. See
[Bring back something that was dropped](catalog.md#bring-back-something-that-was-dropped).
