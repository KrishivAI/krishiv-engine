---
description: "The console's Pipelines pages: write a pipeline's files, check them with a dry run, deploy them, run them by hand or on a schedule, and read the graph, the runs and the saved versions."
---

# Pipelines

> **Draft.** The menu has no **Pipelines** entry yet: a deploy needs an engine later than the one this release is built
> against, and answers `KRISHIV_PIPELINE_DEPLOY_UNAVAILABLE` until then. The pages open by address, for example
> `/w/sales/pipelines` for the workspace `sales`.

A pipeline is a set of files that define datasets, such as materialized views and streaming tables, and what each one
reads. You save the files as a **version**, check a version with a **dry run**, and **deploy** it so that the engine
keeps its tables.

## Find a pipeline

**Pipelines** lists the pipelines you can see, with the owner, the last change and the saved version. Search by name, or
set **Owner** to **You**. **Show: Deleted** lists the deleted pipelines, and **Restore** in the menu of a row brings one
back. A pipeline made by a project's deploy is marked **Managed by a project**: change it in the project's files and
deploy the project again, not here.

## Create a pipeline

1. Select **New pipeline** and enter a name, and a description if you want one.
2. The editor opens with one file, `spark-pipeline.yml`. It is Spark's project file:

   | Key | What it holds |
   |---|---|
   | `name` | The pipeline's name in Spark. Required. |
   | `storage` | The folder for the pipeline's own state. It cannot change later. Left out, the workspace's folder is used. |
   | `catalog`, `database` | Where a dataset goes when its name has no catalog or schema. `schema` means the same as `database`. |
   | `configuration` | Spark settings, one value for each. |
   | `libraries` | The files that belong to the pipeline: a list of `glob` entries, each with an `include`. |

3. Add your files with **New file**. A new pipeline includes everything under `transformations/`, for example
   `transformations/orders.sql`. A path ends in `.sql`, `.py`, `.yml` or `.yaml`.
4. Select **Save**, or press Ctrl+S. Each save makes a new version. A version holds at most 1,000 files and 10 MiB.

If somebody else saved while you were typing, the editor says so and keeps your text. **See version N** shows theirs;
**Keep my text** saves your files over it.

## Check it with a dry run

**Check** asks the engine what the saved files define, without changing a table. With unsaved changes the button is
**Save and check**. **Problems** then lists what is wrong, and an entry with a known place opens the file at that line.
**Datasets** lists what the files define and the tables they read from outside the pipeline. Open one to see what
changes, what it reads and what reads it; a table that exists has a link to the catalog.

**Dataset graph** shows the same as cards with a line from each table to what reads it, or as a table. A card opens its
dataset. Press the button again, or open a file, to go back to the text. The graph is of the last check, so it is there
once a check has found no problems.

## Deploy it

**Deploy** in the editor shows what would change against the deployed version. Where a change can affect the data a table
already has, you choose for each table. Nothing is chosen for you:

| Choice | What happens |
|---|---|
| **Keep the data** | The rows stay. The new definition applies to new data only. |
| **Rebuild from the start** | The table is emptied and filled again from its sources. Rows that the sources no longer hold are lost. |

The dialog offers only the choices that the change allows. Closing it does not stop a deploy. It also tells you when:

- **the pipeline changed after the check**: select **Check again**, then choose for what is there now;
- **the tables were changed outside this pipeline**: tick **Deploy over those changes** to go on;
- **an earlier deploy stopped half-way**: select **Resume** to finish that one first;
- **another deploy of the pipeline is in progress**: wait for it to end, then select **Try again**;
- **a table with the same name is in the way**: the dialog lists the tables. Rename the dataset, or rename or drop the
  table, then check again;
- **you may not deploy it, or the engine cannot run a part of it**: the dialog says which part, and offers no deploy.

A pipeline runs with the rights of its owner, whoever deploys it. A pipeline with Python code can be deployed only by its
owner.

## See its datasets

The **Graph** tab opens first once a version is deployed. It shows the deployed datasets and the tables they read, each
with its state in the last run. **Table** shows the same as a list, and is what a phone shows.

Open a dataset to see what it reads, what reads it, how the last run brought it up to date and why, and which runs of
the last 30 days refreshed it. The panel has an address of its own, so you can send it to somebody. Datasets that you
may not see are left out, and the page says so. **Open in the catalog** goes to the table itself.

## Run it

**Run** on a pipeline's page brings the tables of the deployed version up to date, and opens the page of that run. A
pipeline that was never deployed has no **Run**. While a run waits, another **Run** joins it and starts no second one.
An engine that cannot run pipelines answers `KRISHIV_PIPELINE_RUN_UNAVAILABLE`.

The **Runs** tab lists the runs, newest first: when, the state, how long it worked, who started it and which datasets it
was asked for. The list and an open run refresh by themselves while a run is under way.

| State | Meaning |
|---|---|
| Queued, Waiting | It has not started. The run's page says what it waits for. |
| Starting, Preparing | The engine works out what each dataset needs |
| Running | Datasets are being brought up to date |
| Completed | Every dataset it was asked for is done |
| Failed | At least one dataset failed. The run's page names the first one, and how many were skipped because of it. |
| Cancelled | Somebody stopped it |

A run's page has three views. **Datasets** lists its datasets with the state, the method the engine used and the reason.
**Graph** shows the states in the graph of the version that is deployed now, and says so when the run used another one.
**Events** lists what happened, newest first, and is kept for 30 days. An error message is
shown only to those who may read every source of the pipeline. Two buttons act on the run:

- **Stop** cancels a run that has not started at once. A run under way ends after the dataset it is at. What it has
  written stays. A run that waits behind the one you stop is cancelled too.
- **Run again**, once it has ended, starts a new run of the same datasets.

## Run it on a schedule

The **Schedule** tab says what starts the pipeline without you. Each run brings all datasets up to date, with the rights
of the owner. A pipeline has at most 10 triggers:

- **Add schedule** starts it at set times, in a time zone you choose.
- **Add target lag** says how far the tables may be behind, from 1 minute to 31 days. Runs start as often as this needs.
  A pipeline has one target lag at most.

Nothing changes until you select **Save**. The schedule of a pipeline that a project manages is changed in the project.

## Pause it

**Pause** in the menu of a pipeline's page keeps anything from starting a run, until you select **Resume**. A pipeline
that got a new owner is **Waiting for its owner**: only that owner can resume it.

## Read the versions

The **Versions** tab of a pipeline's page lists its versions. Open one to read its files, or to compare it with the
version before. **Edit from this version** opens the editor with those files; nothing changes until you save.

| State | Meaning |
|---|---|
| Saved | Never deployed |
| Deploying | A deploy is in progress |
| Needs a decision | The deploy waits for a choice about a table's data |
| Deploy failed | The deploy ended with an error |
| Deployed | The version whose tables the engine keeps now |
| Replaced | A later version was deployed |
| Differs from the engine | The tables were changed outside the pipeline since the deploy |

## Triggered and continuous

A **triggered** pipeline runs when you start it or on its schedule, then stops. A **continuous** pipeline runs all the
time. Continuous runs are not available yet: **Settings** shows the choice, turned off.

A continuous pipeline will filter and reshape the rows of one source and append them to an Iceberg table. Counts,
deduplication (`DISTINCT`) and joins need a materialized view with a triggered run.

The page of a continuous run says since when it runs and how often the pipeline was started again in the last hour. When its
compute does not answer, the run waits until that compute is confirmed stopped, and whoever may stop the compute gets a
link to it.

## Check the data

A file under `checks/` states what the rows of a dataset should be. It is read when you deploy, and open Spark ignores
it.

```yaml
# checks/orders.yml
dataset: orders
checks:
  - name: amount_positive
    expr: "amount > 0"
    action: warn
```

- A name has 1 to 64 letters, digits and underscores, and is used once for each dataset. A dataset has at most 50 checks.
- `expr` is a condition on one row: columns of the dataset and literals, with comparisons, arithmetic, `AND`, `OR`,
  `NOT`, `IS NULL`, `IN`, `BETWEEN`, `LIKE` and `CASE`. It may use `CAST`, `DATE` and `TIMESTAMP` literals and a fixed set of built-in scalar
  functions, but no user-defined function, subquery, window or aggregate.
- A row for which the condition is not true fails the check, so a null fails. Write `amount IS NULL OR amount > 0` to
  let nulls pass.
- The only action is `warn`. A file with `drop`, `fail` or `quarantine` is refused at deploy with
  `KRISHIV_PIPELINE_CHECK_ACTION_UNSUPPORTED`.

When a run ends, the table of each dataset that it committed is read as the pipeline's owner, and the rows that pass and
fail are counted. One query counts all checks of a dataset; if it fails and there is more than one check, each check is
then counted with a query of its own, so that only the one that cannot be evaluated is left uncounted.
The counts are of **all rows in the table**, not only of the rows that run wrote. A failing check does not fail the run.
`GET /api/v1/w/{ws}/pipelines/{pipeline}/updates/{update}` answers the results in `checks`; the console does not show
them yet. Everyone who can see the run and the dataset sees the counts, also without `SELECT` on the table, and also if a
row filter or a column mask applies to them: a count can say something about rows that they cannot read. No row is kept.

| State | Meaning |
|---|---|
| `passed` | No row in the table failed |
| `failed` | At least one row failed |
| `pending` | The run is over and the rows are not counted yet |
| `not_measured` | The rows could not be counted. This is not a pass |

A check that is `not_measured` says why in `reason`:

| Reason | Meaning |
|---|---|
| `masked` | The owner reads the table under a row filter or a column mask, so a count would not be of all rows |
| `unavailable` | The table cannot be read now, or the owner may not read it |
| `compute_stopped` | No compute was running to read it |
| `timeout` | The read took too long |
| `error` | The engine could not evaluate the condition |
| `superseded` | A later run for this dataset had started, or was starting, before the counts were stored, so they may include its rows |
| `cancelled` | The run was cancelled |
| `interrupted` | The platform stopped before the rows were counted |

## Rename or delete it

**Settings** changes the name and the description, and shows the storage folder and whose rights the pipeline runs with.

Deleting a pipeline leaves its tables and their data in place, but nothing keeps them up to date any more. You can
restore it from the list of deleted pipelines.

## Who may do what

The owner of a pipeline may do all of this. Anyone else needs a privilege on it:

| To | You need |
|---|---|
| See it, its versions and their states | `READ` |
| See its files, check it | `WRITE` or `MANAGE` |
| Change its files, rename it | `WRITE` |
| Run it, stop its runs, pause and resume it, change its schedule | `WRITE` |
| Deploy, delete or restore it | `MANAGE` |

What each privilege holds is in the [access reference](../reference/identity/access.md).
