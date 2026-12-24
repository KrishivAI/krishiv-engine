---
description: "The system.lineage.tables table: one row per run, table read and table written, its columns, who may read it and what it does not record."
---

# `system.lineage.tables`

> **Draft.** This table is the design: SQL cannot read it yet. The platform already records its rows, for the
> writers that report their lineage.

One row per run, table read (the source) and table written (the target). A run that reads two tables and writes one
has two rows. What a row says never changes after it is written. It keeps the names the tables had
then: renaming or dropping a table does not change its old rows.

| Column | Type | |
|---|---|---|
| `workspace_id` | STRING | |
| `event_time` | TIMESTAMP | When the run ended. |
| `source_table_id` | STRING | The id of what was read. Can be null: an outside object and a path have no id. |
| `source_table_name` | STRING | Its name at the time. For an outside object `connection:<connection>/<remote name>`, for a path its address. |
| `target_table_id` | STRING | The id of what was written. Can be null, as for the source. |
| `target_table_name` | STRING | Its name at the time, as for the source. |
| `compute_id` | STRING | Can be null: an ingest or a sync has no compute. |
| `session_id` | STRING | Can be null, as for the compute. |
| `query_id` | STRING | Joins `system.query.history`. Can be null, as for the compute. |
| `principal_id` | STRING | Whom the run ran as. |
| `principal_kind` | STRING | `person`, `service` or `agent`. |
| `job_id` | STRING | When a job ran it. Can be null. |
| `job_run_id` | STRING | The job's run. Can be null. |
| `event_date` | DATE | The day of `event_time`, in UTC. |
| `edge_kind` | STRING | `query`, `pipeline`, `refresh`, `ingest` or `sync`. |
| `pipeline_id` | STRING | Can be null. |

Workspace admins can read it.

## What it does not record

Only a writer that reports its lineage has rows. A missing row does not show that nothing read or wrote a table: the
writer may not report yet, or may have started to report later than the run.

What a view reads is not a run, so it has no rows here.
