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

Above the rows are their number and the statement's time. While the end of the result is not read yet, it gives
the rows read so far, for example **First 10,000 rows**, and says that there may be more: scroll down to read on.

| Limit | Value |
|---|---|
| Rows the console holds | The first 100,000 |
| One page of rows | 10,000 rows or 16 MiB, whichever comes first |
| How long a result is kept | One hour after its last page was read |
| How many results are kept | Your 50 most recent on each compute |

A single row larger than 16 MiB is shown alone. When a result has expired, or newer statements have replaced it, run the statement again.

### Download the result

Once a statement has succeeded, **Download** writes its whole result to one file, not only the rows the console holds.
The file is named after the query. If the server refuses the download, the browser shows it as failed, and the console
does not say why. Beside **Download all as CSV** it says what to do: run the statement again, and download the result
before you scroll.

| Format | What the file holds |
|---|---|
| CSV | UTF-8 text with a header row. `NULL` is an empty field, an empty string is `""` |
| Parquet | The columns with the engine's own types |

Download within an hour of reading the last page; a download reads the result too, so the hour starts again. The compute
keeps a large result (more than about 10 MiB) only from the last page read. After you scroll past its first page, or
download it once, a download is refused: run the statement again and download before you scroll. A download of such a
result also ends scrolling through it.

A result of more than 1,000,000 rows is refused unless a workspace
admin has raised `results.download_max_rows`. If the size becomes known only while the file is being written, the
transfer fails before the end: discard that partial file. A CSV value that starts with `=`, `+`, `-` or `@` is written
as it is, and a spreadsheet can run it as a formula: import such a column as text. Each download is recorded in the
audit log.

**Results** holds the rows, **Plan** the physical plan once the query's record is written, and **Messages** the
statement's steps with their times and figures. A failed statement shows its error and, when the engine gives one, the
line and column to go to.

A query goes on when you leave the page. When you come back, the results area offers your last query of the past 24
hours: **Show its result** while the result is kept, or **Open its text**, which opens it as a new file. The text has
its values masked, so put the values back before you run it.

## Share a result

**Share results** gives named people of the workspace a copy of the rows you see, without giving them the table. It is
there when a query has succeeded.

1. Choose **Share results**, and give the share a title.
2. Choose up to 20 people. They must be members of the workspace; teams and service principals cannot be chosen.
3. Choose when the share ends: one hour to 30 days from now. It is seven days if you change nothing.
4. The rows are copied, which goes on if you close the dialog. Then copy the link and send it: nobody is notified.

Before you share, know what the people get:

- **They see your rows.** The copy holds what your own filters and masks let you see, also for a person who would see
  more or less of the table.
- **They can keep what they see.** Ending the share closes the page. It takes nothing back that was read or copied.
- **The copy does not follow the table.** Later changes to the data, and to your own rights on it, do not change or end
  the share. End it yourself when it should not be read any more.
- They do not see the text of the query.

| Limit | Value |
|---|---|
| Rows | 100,000, or the workspace's `results.download_max_rows` if that is lower |
| Size of the copy | 64 MiB |
| Shares of one person at a time | 50 |
| Size of all shares of a workspace | 5 GiB |

A result over a limit is refused, never cut short: add a filter or a `LIMIT`, and run the query again.

A result is read from its start to its end once. If you scrolled past its first pages, sharing it may fail with
`KRISHIV_RESULT_SHARE_START_GONE`, and once it is shared, the grid may no longer load further rows
(`KRISHIV_STATEMENT_PAGE_GONE`). Run the query again in both cases.

The people find the rows in **Files**, **Shared with me**. Yours are in **Shared by me**, where **End now** ends one. A
share also ends when its time is over, when you leave the workspace, when nobody it is shared with is left, when the
workspace is closed or restored from a backup, and when an admin ends it or switches result sharing off. An admin can
see that a share exists, with its title and people, but not its rows. A share that ended stays ended, also when you
come back to the workspace or the workspace is restored.

Workspace admins switch result sharing off in the workspace's **Settings**. That ends every share there is, and
switching it on again brings none back.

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
