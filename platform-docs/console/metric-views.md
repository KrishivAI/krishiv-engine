---
description: "Metric views in a workspace: what they are, who may create, read, query and drop one, and what does not work yet."
---

# Metric views

> **Draft.** A compute cannot yet create a metric view in the platform's catalog, so a workspace has none to show.
> The catalog's side is merged; the engine does not call it yet.

A metric view defines measures, such as revenue, and the dimensions to group them by, so that every query of a
metric uses the same definition. You query it by wrapping each measure in `measure()`. The syntax is Spark 4.2's
`CREATE VIEW ... WITH METRICS`: see the engine's
[metric views guide](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/metric-views.md).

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
