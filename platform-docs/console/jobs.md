---
description: "The console's Jobs pages: create a job, put it on a schedule, follow its runs, and repair a run that failed."
---

# Jobs

> **Draft.** The Jobs pages are merged or in review, but the menu has no **Jobs** entry yet: a job's SQL task needs an
> engine 0.4.0 or later, and this release is built against an earlier one. The pages open by address, for example
> `/w/sales/jobs` for the workspace `sales`. A run started on an older engine fails.

A job runs SQL tasks, in the order you give them, on a schedule or when somebody starts it. Each time it runs is a
**run**, and each saved change of the job is a **version**. How the statements of a task run, and what a retry repeats,
is in [SQL tasks](../reference/jobs/sql-tasks.md).

## Find a job

**Jobs** lists the jobs you can see, with the last ten runs of each, the last run, the next run and the owner. The filter
**Last run failed** keeps only the jobs whose last run failed, and the search keeps the jobs whose name starts with what
you type, in any case. **Compute** keeps the jobs set to run on one compute. A job made by a project's deploy is marked
**Managed by a project**: change it in the project's files and deploy again, not here.

The API's list, `GET /api/v1/w/{ws}/jobs`, narrows further than the page does:

| Parameter | Keeps |
|---|---|
| `q` | The jobs whose name starts with this text, in any case. |
| `paused` | `true`: only paused jobs. `false`: only the others. |
| `last_result` | The jobs whose latest ended run is `succeeded`, `failed`, `cancelled` or `timed_out`. Skipped runs do not count. |
| `shared=with_me` | The jobs of other owners that a grant lets you read. |
| `compute` | The jobs whose current version names exactly this compute, for example `shared:analytics`. |

Each job carries `next_run_at`, which is null when the job is paused or has no schedule.

**Schedule** shows the scheduled runs of the next seven days by day and hour, in the time zone the page names. A day on
which the clocks change is marked, and so is a paused job.

## Create a job

Choose **New job**. A job has a name, which no other job of the workspace has, and 1 to 100 tasks.

| Field of a task | What to enter |
|---|---|
| Key | The task's short name: a lowercase letter, then lowercase letters, digits or `_`, 64 characters at most. |
| Type | **SQL**, with one statement in each box. **Python** and **container** tasks are not run yet, and a job with one is not saved. |
| Runs after | The tasks that end before this one starts. The lists cannot make a loop. |
| Retries | 0 to 10. |
| Wait before a retry | 30 seconds when empty. Each later retry waits twice as long, up to 15 minutes. |
| Time limit | In minutes, for one attempt. 1 hour when empty. |

A **For each** task runs one SQL or Run job task once for each item of a list. It is created through the API: the
list (`items`, at most 1,000 strings, or a task value of a task that runs before it), how many run at once
(`concurrency`, 1 to 100, 1 when empty) and the task to run (`task`). A statement reads its item as `:item`. The
console shows such a task, and saving the job keeps it.
A repair that runs a For each task again runs every item again, also the items that succeeded. The job has no
parameter `item`, which is the item's name.

**Compute, time limit and parameters** holds the settings of the whole job:

- **Compute** is `auto`, `shared:<name>` for a compute of the workspace, or `job:<size>` for one made for each run.
- **Time limit of a run** counts for all tasks together.
- **Parameters** have a name and a default. A statement reads one as `:name`. The value is bound as a string, never
  pasted into the text.

**Create job** saves version 1. The runs use your permissions.

To check a definition without saving it, send `{"definition": {…}}` to `POST /api/v1/w/{ws}/job-definitions/check`. The
answer lists the definition's problems, and is empty when there are none. The jobs and volumes it names are not looked
up: a save checks those.

## Put it on a schedule

A job without a schedule runs only when somebody starts it. **Add a schedule** takes a cron expression of five fields
(minute, hour, day of the month, month, day of the week) and a time zone: `0 2 * * *` is every day at 02:00. A job has
at most 10 schedules.

The form shows the next five runs before you save. When the clocks go forward over a scheduled time, the run starts at
the first minute after the change.

**If the last run is still going** decides what happens at the next time:

| Choice | What happens |
|---|---|
| Skip this run | The run that is going continues, and this one is left out. |
| Queue it | This run starts when the other one ends. |
| Cancel the old run and start | The run that is going is cancelled, and this one takes its place. |

**Pause** on the job's page stops the schedules until **Resume**. **Run now** still works on a paused job. A job
pauses itself after five failed scheduled runs in a row.

## Change a job

**Edit** opens the same form, and **Save a new version** saves it. Runs that already started keep the version they
started with. A new name alone makes no new version.

- If the job runs as somebody else, the console asks before it saves. **Save and run as me** makes later runs use your
  permissions.
- If somebody saved the job while you were editing, nothing is overwritten. Your changes stay in the form: check them
  against the new version, then save again.

The job's page has a tab for each part: **Runs**, **Tasks**, **Triggers**, **Versions** (who saved which, and when),
**Code**, the definition as JSON to copy or download, and **Access**, see [Who may do what](#who-may-do-what).

## Follow a run

**Run now** starts a run. When the job has parameters, you can change their values for this run first, then choose
**Start the run**.

Open a run to see its state, who or what started it, its times, its parameters, and each attempt of each task with links
to its queries. The page updates itself while the run is going. A run that waits says for what, for example the
previous run, the workspace's quota or a compute.

When a run failed, the page starts with what failed: the task, its error, a link to the query and a link to the job's
editor. Below it are the order of the tasks, as a graph or a table, and a timeline of when each task ran.

Choose a task to see its attempts and the **log** of one of them: what each statement did, and the error that stopped it.
The log follows the task while it runs. The page's address keeps the task and the attempt, so a copied link opens the
same log.

A SQL task whose definition has `"capture_result": true` keeps the first rows of its last statement. Below the log, its
**output** gives the number of rows and their size. **Show rows** reads the rows: only the principal the attempt ran as
can do this, and each read is in the audit log.

For a job with more than one task, the **Runs** tab shows each task in the last 20 runs, or the last 8 on a phone. A cell
opens that run on that task.

**Cancel run** stops a run that is queued, waiting or running. Its running tasks are stopped first, so the state is
**Cancelling** until they have.

## Keep a query's result

A SQL task with `"capture_result": true` in its definition keeps the result of its last statement: the columns and
the first rows, at most 100 rows and 1 MiB. It is off by default, and only a definition sent to the API sets it.

`GET /api/v1/w/{ws}/runs/{run}/tasks/{task_key}/output` answers it, for the latest attempt or the one named by `pass`
and `attempt`. `state` is `captured`, `not_requested` or `unavailable`, with a `reason`. A result that was cut says
`truncated`.

The rows were read with the permissions the run had, so only the person the run runs as reads them, and each read is
recorded in the audit log. Anybody else who may read the run asks with `rows=false`, which answers the row count, the
size and `truncated`, without column names or rows. An output is removed with the task's log.

## Repair a failed run

**Repair** runs the unfinished part of a finished run again, in the same run. The dialog lists the tasks that will run:
those that did not succeed, and every task that runs after one of them. The other tasks keep their results. The run's
page then shows the new attempts as the next repair pass.

- If the job changed since the run started, choose the version to repair with: the current one, for example after you
  fixed a statement, or the one the run started with.
- A run that succeeded can be repaired only when the current version has tasks that never ran in it.
- If an earlier statement of the run may still be going, the repair is refused. **Repair without waiting** goes ahead,
  and then the earlier statement may still finish next to the repaired task. Use it only if running both does no harm.
- A run of a deleted job cannot be repaired.

For programs, `GET /api/v1/w/{ws}/runs/tasks?runs=<id>,<id>` answers the latest attempt of each task of up to 25 runs in
one call, in the order asked. Runs you may not read are left out.

## What a run cost

A run's page shows **Cost** when the operator has set a rate for each size that ran
([cost rates](../reference/settings.md#cost-rates)). It is at the rates set now, in the
currency's smallest unit (cents for euros).

`GET /api/v1/w/{ws}/runs` and `GET /api/v1/w/{ws}/runs/{run}` answer `cost` for each run: the whole running time of the
run's own job compute, and the run's queries' share of other computes, at the operator's rates of today. It is in the
smallest unit of the currency that `currency` names. Whoever may read the run sees it, including the part from a shared
compute.

`cost` grows until the usage hours are final. It is `null` when a size that ran has no rate, when nothing is charged to
the run yet, from 35 days after the run was queued, and in the answer to a change such as a cancel.

The queries of SQL tasks on a shared compute are not metered yet.

## Who may do what

| To | You need, on the job |
|---|---|
| Run it, cancel a run, repair a run | `RUN` |
| Edit it | `WRITE` |
| Pause, resume or delete it | `MANAGE` |

A workspace `operator` or `admin` holds `RUN` on every job of the workspace, and so does anybody granted `RUN` on the
workspace itself. It opens nothing alone: they still need `READ` on the job. An `operator` cannot edit, pause or delete
a job without a grant.

`READ` opens the job, its runs, their tasks and logs. The job's backfills follow the same verbs. Each verb is granted by
itself: without `READ` the job does not exist for you, even if you hold `RUN` or `WRITE` on it. The job's owner needs no
grant.

To share one job, somebody with `MANAGE` on it opens its **Access** tab, or selects **Share**, and chooses a person or
team and a level. The API does the same with `POST /api/v1/w/{ws}/grants`:

```json
{"object": "job/<job id>", "grantee": "<principal or team id>", "verbs": ["READ", "RUN"]}
```

Deleting a job removes its grants.

Deleting a job has no button yet. The API does it with `DELETE /api/v1/w/{ws}/jobs/{job}`, which refuses while a run is
active unless you add `cancel_runs=true`. The runs stay as history.
