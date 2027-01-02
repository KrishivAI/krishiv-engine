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

- Runs that refresh materialized views kept as Iceberg tables of a declared catalog. Other materialized views fail with
  `KRISHIV_UNSUPPORTED_FEATURE`.

Three limits apply:

- **Streaming tables deploy, but a run cannot read a table as a stream yet.** `STREAM t` in a flow is checked at the
  deploy; the run then fails with `KRISHIV_UNSUPPORTED_FEATURE`. A flow may only project and filter one stream;
  aggregates, joins and `DISTINCT` are refused at the deploy.
- **Members defined by Python functions are refused.** The decorators exist with PySpark's signatures and register
  the definition, but the engine does not run the function.
- **Auto CDC flows deploy**, but a run fails like that of any flow over `STREAM t`. See
  [Apply a change feed](#apply-a-change-feed).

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

If a table with a dataset's name already exists and no pipeline has written it, the pipeline adopts it, as Spark does.
You need `MODIFY` on it. The deploy leaves the table as it is, and the plan says so in `lints`: **the first run replaces
its rows**. A view, or a table of another pipeline, is refused with `KRISHIV_PIPELINE_TARGET_EXISTS` or
`KRISHIV_PIPELINE_DATASET_OWNED`.

The plan also says what a dataset runs and uses, so that a tool can decide on a deploy before it happens:

| Field | Says |
|---|---|
| `user_code` | It runs a function or a data source a user wrote, directly or in a view it reads |
| `auto_cdc` | An AUTO CDC flow writes it |
| `auto_cdc_flow` | That flow: `scd_type` (1 or 2), `helper_table`, `keys` and the SQL text of `sequence_by` if it was given as text |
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

## Keep a pipeline running

A run normally reads what its sources have and ends. A continuous run starts the flows of the streaming tables and sinks
and keeps them running. It is a property of the run, not of the pipeline: in Rust, set `continuous` on the
`RunRequest`. The other APIs do not have it yet.

- It needs `krishiv.pipeline.catalogLocation`, and the run may not select a materialized view. Both are refused with
  `KRISHIV_UNSUPPORTED_FEATURE`.
- Each flow has a checkpoint below the pipeline's storage, and every later run goes on from it, continuous or not. A full
  refresh empties the streaming table and starts a new checkpoint.
- An option `checkpointLocation` of a sink has no effect. Spark would use it in place of the pipeline's checkpoint.
- A flow that fails is started again after 1 second, then after twice as long each time, at most five times in a row.
  The next failure fails the run.
- `stop` ends the run as `cancelled`. Other runs of the pipeline wait until then; only a run with a newer writer token
  takes over at once.
- After a restart, a server without authentication starts the runs again that its end cut off. It leaves alone a
  pipeline that is stopped or paused, and a run that an orchestrator started with a writer token. **A server with
  authentication starts none itself**: the owner has to start the run again.

## Apply a change feed

With Spark 4.3 selected, an AUTO CDC flow applies a feed of changes to a streaming table. Stored as SCD type 1, the table
has one row per key: the newest by `SEQUENCE BY`. Stored as [SCD type 2](#keep-the-history), it has every version.

<!-- no-run: a run cannot read a table as a stream yet -->
```sql
CREATE STREAMING TABLE customers;
CREATE FLOW customers_cdc AS AUTO CDC INTO customers
FROM STREAM customer_changes
KEYS (id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY changed_at
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 1;
```

- Changes may arrive late or twice. A change older than the stored one is dropped; so is one older than the key's
  last delete.
- A null key or a null sequence fails the run. The sequence needs a type that has an order.
- The target must be an Iceberg table of a declared catalog. It gets the column `__spark_autocdc_metadata`, as in
  Spark, and `SELECT *` shows it.
- The deletes are kept in a second table, `__spark_autocdc_aux_state_<target>`, in the same namespace. The pipeline's
  owner needs the right to create, read and modify it. Its table properties `krishiv.pipeline.id` and
  `krishiv.pipeline.member` name the pipeline and the target. It has no retention: it holds one row for each deleted key until
  the key is written again. Dropping the pipeline leaves it; a full refresh makes it anew. If it is missing, run a full
  refresh.
- Every batch merges into both tables and rewrites the data files it touches, so a longer trigger interval costs less.
- The source must be able to send the same rows again after a failure. Other sources are refused.
- A writer token is checked before each batch, not inside the two merges, so a batch that a replaced run already started
  can still be written.
- An AUTO CDC flow is written in SQL. `create_auto_cdc_flow` in Python is refused for now. So are subqueries and
  case-sensitive names, and a sequence or a delete condition that is not deterministic, such as `rand()`.
- A table that already has the name of the second table but is not this flow's is never replaced: the deploy and the run
  fail with `KRISHIV_PIPELINE_TARGET_EXISTS`. This is also the case when a new pipeline takes over the target of a
  dropped one: drop the old second table first.

### Keep the history

`STORED AS SCD TYPE 2` keeps a row for each version of a key. `__START_AT` is the sequence the version begins at and
`__END_AT` the one it ends at; the current version has a null `__END_AT`.

<!-- no-run: a run cannot read a table as a stream yet -->
```sql
CREATE STREAMING TABLE customer_history;
CREATE FLOW customer_history_cdc AS AUTO CDC INTO customer_history
FROM STREAM customer_changes
KEYS (id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY changed_at
COLUMNS * EXCEPT (op)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (last_seen);
```

- `TRACK HISTORY ON` names the columns whose change begins a new version. A change of only the other columns updates the
  version in place. Without it, every column counts. Key columns cannot be named.
- A delete ends the current version and adds no row. A late change splits the version it falls into.
- The points above about the target, the second table, null keys and sequences, and the source hold here too. The second
  table also keeps rows that changed no tracked column, so that a late change gives the right history.
- If one batch has two rows of a key with the same sequence, a delete wins over an upsert. Of two upserts, always the same one
  wins, whatever their order. Give every change of a key its own sequence.
- `SEQUENCE BY struct(a, b)` works. Spark 4.3.0 fails on it for type 2.
- After a column is added to the target by hand, or `TRACK HISTORY ON` changes, run a full refresh.
- Do not change the rows of the two tables by hand. A current version without its metadata fails the next batch that has its
  key; Spark passes over it and can leave two current versions.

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

## Keep pipelines across restarts

A server keeps its pipelines in memory unless `krishiv.pipeline.catalogLocation` names a folder or an object store
path. With it, pipeline ids, deployed versions and run history are still there after a restart, and a deploy to
the same `storage` goes on with the same pipeline:

```properties
krishiv.pipeline.catalogLocation  s3://my-bucket/krishiv/pipelines
```

- The setting is read when the server starts. The server uses its own `fs.*` settings to reach the location, and no
  session can read or write it, an administrator's included. Keep it apart from your data: a path above it is refused
  too, and so is a link that leads into it. A glob is refused when such a link lies anywhere below the folder that its
  fixed part names.
- A folder works on Unix only. On another system the server cannot keep sessions out of it and does not start: use an
  object store there.
- The object store must support creating an object only when none has its name. The server does not start on one that
  does not.
- **One server uses a location at a time.** A server started on it takes over. The one before notices it within
  some seconds. From then on it answers every pipeline call with `KRISHIV_PIPELINE_CATALOG_REPLACED`, and its
  `system.pipelines` and `system.pipeline_runs` are empty, until it is restarted.
- Runs that were open when a server stopped are closed as failed, with `KRISHIV_PIPELINE_RUN_ABANDONED`, by the next
  start. What such a run may have refreshed, and everything that reads it, is refreshed again by the next run, also by
  one that names other datasets only.
- While the store cannot be written, deploys and starts fail with `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` and change
  nothing. A run that is under way goes on, and what it refreshed is recorded once the store is back. When the store is
  still down at the end of the run, the run fails with the same error. What it refreshed is still recorded once the
  store is back, and the next run goes on from there.
- A missing, damaged or newer file stops the start, and the error names the file. Restore it from a backup; the files
  are not meant to be edited.
- The files hold the pipelines' definitions as written. Give only the server access to them.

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

The embedded catalog is in memory by default, so a pipeline and its run history last only as long as one command: `list` is empty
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
