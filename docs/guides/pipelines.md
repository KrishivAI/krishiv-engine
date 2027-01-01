---
description: "Define streaming tables and materialized views in SQL files, check what a change does with a dry run, and manage the pipeline from Python, JavaScript, Rust, the command line or the admin API."
---

# Declarative pipelines

A pipeline is a set of datasets defined by queries: streaming tables, materialized views and temporary views. You
write the definitions; Krishiv works out the order, compares them with what is deployed and says what a run changes.
The project layout, the SQL statements and the Python decorators are those of Spark Declarative Pipelines.

## What works today

- Members defined in SQL files, in the embedded engine and over Spark Connect.
- `dry_run`: every check and the full plan, without writing anything.
- Deployment, status, run history, stop, pause and resume.

Three limits apply:

- **A run cannot refresh datasets yet.** `run` records the deployment, then fails with
  `KRISHIV_UNSUPPORTED_FEATURE` when a dataset has to be refreshed.
- **Members defined by Python functions are refused.** The decorators exist with PySpark's signatures and register
  the definition, but the engine does not run the function.
- **Auto CDC flows are checked, not run.** With Spark 4.3 selected, `CREATE STREAMING TABLE ... FLOW AUTO CDC` and
  `CREATE FLOW ... AS AUTO CDC INTO` are parsed and validated, then refused with `KRISHIV_UNSUPPORTED_FEATURE`.
  Python's `create_auto_cdc_flow` is refused too.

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
A run's record says what each dataset's refresh was, in `refresh_kind` (`initial`, `incremental` or `full`), and why in
`refresh_reasons`: in Python, in the CLI's `--json` and, as `refreshKind` and `refreshReasons`, in Node.js. The admin API
leaves them out. A refresh that recomputed a dataset the run planned as incremental is `full`, with the reason
`full_recompute_only`.

A run refreshes a materialized view from what changed in its sources since the last run, when its query allows it, and
computes it again otherwise. [Incremental views](incremental-views.md) lists the queries and the reasons. The sources may
be Iceberg or Delta tables. This needs a build with the `delta` and `streaming-state` features; the released packages do
not have `streaming-state` and compute every view again in full. Some cases to know:

- The saved state lives in the folder `_krishiv_state` under the pipeline's `storage`. A pipeline without a storage
  folder computes its views again in every run.
- A source that was rolled back or made again, or whose last read snapshot expired, is read in full once, with the
  reason `expired_source_snapshot`. Keep the snapshots of a source at least as long as the time between two runs.
- A view that reads another view of the same pipeline reads what this run wrote. A view of another pipeline is read
  at its newest version.
- When another writer changes the table of a view between its refresh and that of a view that reads it, the run may
  fail and ask to be run again: the second view never mixes both versions.
- A change of an Iceberg source's columns alone makes no snapshot, so the next run that finds changed rows sees it.

If a table with a dataset's name already exists and no pipeline has written it, the pipeline adopts it, as Spark does.
You need `MODIFY` on it. The deploy leaves the table as it is, and the plan says so in `lints`: **the first run replaces
its rows**. A view, or a table of another pipeline, is refused with `KRISHIV_PIPELINE_TARGET_EXISTS` or
`KRISHIV_PIPELINE_DATASET_OWNED`.

The plan also says what a dataset runs and uses, so that a tool can decide on a deploy before it happens:

| Field | Says |
|---|---|
| `user_code` | It runs a function or a data source a user wrote, directly or in a view it reads |
| `auto_cdc` | An AUTO CDC flow writes it |
| `check_actions` | The actions of the checks it declares: `warn`, `drop`, `fail`, `quarantine` |
| `connections` | What it uses outside the catalog: the format of files read by path, the format of a sink, the scopes of secrets |

A check is a pair of table properties, `krishiv.check.<name>.expr` and `krishiv.check.<name>.action`. A deploy refuses a
check with a missing half or an unknown action. **Checks are not evaluated yet**: the plan lists them, a lint says so,
and no row is tested.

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

## From JavaScript

`session.pipelines` has the same calls in an embedded session. A remote session refuses them with
`KRISHIV_UNSUPPORTED_FEATURE`.

```ts
const sales = await session.pipelines.load("sales"); // the folder or its spark-pipeline.yml
const plan = await sales.dryRun(); // writes nothing
const { runId } = await sales.run({ refresh: ["counts"] });

await session.pipelines.status({ name: "sales" }); // or { storage } or { id }
await session.pipelines.pause({ name: "sales" });
```

`session.pipelines.define` takes the SQL as text instead of files. `run` resolves when the run has ended, also when it failed (check `status`); an aborted
`signal` cancels it.

## From the command line

`krishiv pipeline` runs a project's SQL files on the embedded engine, as `krishiv sql` does for a query. It looks for
`spark-pipeline.yml` in this folder and then in the nearest parent; `--spec FILE` names another one.

```bash
krishiv pipeline run -n                       # check everything, print the plan, write nothing
krishiv pipeline run                          # update every dataset
krishiv pipeline run --refresh counts         # counts and every dataset that reads it
krishiv pipeline run --full-refresh counts    # asks first; --yes answers for a script
krishiv pipeline list                         # also show, runs, stop, pause and resume, with an id, storage or name
```

`--json` prints any answer with the field names of the Python API; progress goes to the error output. The command exits
with 1 when the run fails.

The embedded catalog is in memory, so a pipeline and its run history last only as long as one command: `list` is empty
in the next one, and `show`, `runs`, `stop`, `pause` and `resume` answer `KRISHIV_PIPELINE_NOT_FOUND`. For pipelines
that stay, start `krishiv server` and use Spark's own command against it:

```bash
spark-pipelines run --remote sc://localhost:15002
```

## From the admin API

The [admin API](../reference/admin-api.md) of `krishiv server` lists the deployed pipelines and runs, stops, pauses and
resumes them, and gives them to another owner. It does not create or change a definition.

A caller sees the pipelines they own; `Manage` on the cluster shows all of them. Any other pipeline answers
`KRISHIV_PIPELINE_NOT_FOUND`, exactly as one that does not exist.

`POST /api/admin/v1/pipelines/{pipeline_id}:run` queues a run and returns its `runId` at once. Read
`GET /api/admin/v1/pipelines/{pipeline_id}/runs/{run_id}` until the run has ended. The body is optional in every field:

```json
{"refresh": ["counts"], "requestId": "nightly-2026-12-25"}
```

`fullRefresh` names datasets to rebuild and `fullRefreshAll` rebuilds every one. A repeated call with the same
`requestId` answers with the first run, so a client can retry safely. The run uses the rights of the pipeline's owner,
whoever asked for it. A paused or stopped pipeline answers `KRISHIV_PIPELINE_PAUSED` until it is resumed.

`POST /api/admin/v1/pipelines/{pipeline_id}:transfer` gives a pipeline to another owner:

```json
{"ownerKind": "service", "ownerName": "etl"}
```

It needs `Manage` on the cluster; owning the pipeline is not enough. The current run ends, and nothing starts until the
new owner resumes or runs the pipeline, as its runs then use the new owner's rights. An administrator cannot do that
for them. The call does not check that the new owner exists, and it changes no grant.
