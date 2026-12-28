---
description: "The console's Pipelines pages: write a pipeline's files, check them with a dry run, deploy them, and read the saved versions."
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

## Read the versions

A pipeline's page lists its versions. Open one to read its files, or to compare it with the version before.
**Edit from this version** opens the editor with those files; nothing changes until you save.

| State | Meaning |
|---|---|
| Saved | Never deployed |
| Deploying | A deploy is in progress |
| Needs a decision | The deploy waits for a choice about a table's data |
| Deploy failed | The deploy ended with an error |
| Deployed | The version whose tables the engine keeps now |
| Replaced | A later version was deployed |
| Differs from the engine | The tables were changed outside the pipeline since the deploy |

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
| Deploy, delete or restore it | `MANAGE` |

What each privilege holds is in the [access reference](../reference/identity/access.md).
