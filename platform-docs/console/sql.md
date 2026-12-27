---
description: "Write and run SQL in the Krishiv console: the editor and its files, choosing a compute, reading results, and the history of queries."
---

# SQL editor and queries

The **SQL editor** runs statements on a compute of the workspace and shows their rows. **Queries** lists the
statements that ran, from the editor and from everywhere else.

The SQL itself is the engine's, which follows Spark SQL: see the
[Spark SQL reference](https://spark.apache.org/docs/latest/sql-ref.html).

## Write a query

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/sql/editor-dark.png">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/console/sql/editor-light.png" alt="The SQL editor. The Catalog pane is on the left. A query that counts customers by region is above its result of five rows, and the compute picker is beside Run.">
</picture>

- `Ctrl Enter` (`Cmd Enter` on a Mac) or **Run** runs the statement. With text selected, only the selection runs.
  While the list of computes is still loading, the statement waits and runs once it is there.
- The text is saved to **My files** two seconds after your last keystroke. A new query becomes `Untitled.sql`, or
  `Untitled 2.sql` and on while the name is taken.
- Each open file has a tab. `Alt Shift T` opens the tab you closed last.
- If someone else saved the file after you opened it, your text is not saved over theirs. Open their version, or save
  yours as a copy.
- The **Catalog** pane lists what you may use. Choosing a name puts it in the statement at the cursor. If a part of
  the catalog cannot be read, the pane says so, with **Retry** and, when there is one, a support id to give to
  whoever runs the install.

## Choose a compute

The picker beside **Run** lists the computes you may run queries on. It starts at the one you chose last in this
workspace, or at the workspace's default. With no compute shared with you, the editor is read-only: ask a
workspace admin for one.

A statement sent to a stopped compute starts it and waits. While it waits, the results area says what for:

| What you see | What it means |
|---|---|
| Starting | The compute is starting. The usual time shows when it is known |
| Waiting for the compute | The statement is queued |
| The compute failed and is restarting | The platform is starting it again. The statement waits |
| The compute failed | It could not start or it stopped. The reason is shown below, and the statement still waits. **Cancel** ends it, and you can run it on another compute |

> **Draft.** If a statement fails with `REQUIRES_SINGLE_PART_NAMESPACE` for a catalog that you can see, the catalog was
> probably made after the compute started. [Stop and start the compute](computes-and-cost.md#start-stop-and-delete), or
> ask someone with `MANAGE` on the compute.

## Read the result

Rows show while the statement still runs, and more are read as you scroll. **Cancel** stops the statement and keeps
the rows already read.

| Limit | Value |
|---|---|
| Rows the console holds | The first 100,000 |
| One page of rows | 10,000 rows or 16 MiB, whichever comes first |
| How long a result is kept | One hour after its last page was read |
| How many results are kept | Your 50 most recent on each compute |

A single row larger than 16 MiB is shown alone. When a result has expired, or newer statements have replaced it, run the statement again.

**Results** holds the rows, **Plan** the physical plan once the query's record is written, and **Messages** the
statement's steps with their times and figures. A failed statement shows its error and, when the engine gives one, the
line and column to go to.

A query goes on when you leave the page. When you come back, the results area offers your last query of the past 24
hours: **Show its result** while the result is kept, or **Open its text**, which opens it as a new file. The text has
its values masked, so put the values back before you run it.

## Queries

**Queries** lists what is running or queued, then the finished queries, from the SQL editor, notebooks, job runs, BI
tools and agents. You see your own. With **Monitor** on a compute you also see everyone's queries there.

- Filter by person, status, compute, source and time: the last hour, 24 hours, 7 days or 30 days.
- **Cancel** ends a running or queued query.
- The text of a query is kept with its values masked: `WHERE region = 'EMEA'` shows as `WHERE region = ?`. This holds
  for your own queries too. Comments are left out.
- **Run again** opens that text in the SQL editor. Put the values back before you run it.
- A query whose text was not recorded shows its id instead.
- Open a query for its time, memory, spill and data read, its profile and plan, and its error if it failed.
