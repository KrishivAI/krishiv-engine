---
description: "Define streaming tables and materialized views in SQL files, check what a change does with a dry run, and manage the pipeline from Python or Rust."
---

# Declarative pipelines

A pipeline is a set of datasets defined by queries: streaming tables, materialized views and temporary views. You
write the definitions; Krishiv works out the order, compares them with what is deployed and says what a run changes.
The project layout, the SQL statements and the Python decorators are those of Spark Declarative Pipelines.

## What works today

- Members defined in SQL files, in the embedded engine and over Spark Connect.
- `dry_run`: every check and the full plan, without writing anything.
- Deployment, status, run history, stop, pause and resume.

Two limits apply:

- **A run cannot refresh datasets yet.** `run` records the deployment, then fails with
  `KRISHIV_UNSUPPORTED_FEATURE` when a dataset has to be refreshed.
- **Members defined by Python functions are refused.** The decorators exist with PySpark's signatures and register
  the definition, but the engine does not run the function.

## A project

```text
sales/
  spark-pipeline.yml
  transformations/
    01_events.sql
    02_views.sql
```

`spark-pipeline.yml` names the pipeline, its storage folder and its definition files:

```yaml
name: sales
storage: file:///data/pipelines/sales
libraries:
  - glob:
      include: transformations/**
```

`transformations/01_events.sql`:

<!-- no-run: a file of a pipeline project, not a statement for spark.sql -->
```sql
CREATE STREAMING TABLE events AS SELECT k, v FROM STREAM raw_events;
```

`transformations/02_views.sql`:

<!-- no-run: a file of a pipeline project, not a statement for spark.sql -->
```sql
CREATE TEMPORARY VIEW keyed AS SELECT k, v FROM events WHERE k IS NOT NULL;

CREATE MATERIALIZED VIEW counts AS SELECT k, count(*) AS n FROM keyed GROUP BY k;
```

## Check a change

`load` looks for the specification in the folder you give and then in the folders above it.

<!-- no-run: needs the pipeline project on disk -->
```python
pipeline = spark.pipelines.load("sales")
plan = pipeline.dry_run()
for member in plan.members:
    print(member.name, member.change, member.effect)
```

`change` says how the definition differs from the deployed one (`added`, `unchanged`, `definition_changed`, ...).
`effect` says what a run does to the stored data: `none`, `initial`, `full` or `keep`.

A pipeline can also be defined in code:

```python
pipeline = spark.pipelines.define(storage="file:///data/pipelines/sales", name="sales")
pipeline.sql("CREATE MATERIALIZED VIEW counts AS SELECT k, count(*) AS n FROM events GROUP BY k")
```

## Choose what a run updates

| Call | Updates |
|---|---|
| `run()` | Every dataset, from where the last run stopped |
| `run(refresh=["counts"])` | `counts` and every dataset that reads it |
| `run(full_refresh=["counts"])` | `counts`, reset and recomputed, and every dataset that reads it |
| `run(full_refresh_all=True)` | Every dataset, reset and recomputed |

Spark updates only the datasets you name. Krishiv also updates the ones downstream, so the tables of a pipeline always
agree with each other. Those have `downstream` set in the plan of `dry_run` and in the members of the run's record:

<!-- no-run: needs the project's events table -->
```python
plan = pipeline.dry_run(refresh=["counts"])
[member.name for member in plan.members if member.downstream]
```

## Manage a pipeline

Name the pipeline by exactly one of `name`, `storage` and `pipeline_id`.

<!-- no-run: needs the deployed pipeline -->
```python
spark.pipelines.list()
spark.pipelines.status(name="sales")
spark.pipelines.runs(name="sales", limit=5)
spark.pipelines.pause(name="sales")
spark.pipelines.resume(name="sales")
```

In Rust the same calls are on `Session::pipelines()`.
