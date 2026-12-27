---
description: "How a job's SQL task runs its statements: one session, at most one send per statement, what a retry repeats, and what to do when a statement's outcome is not known."
---

# SQL tasks

`platformd` runs jobs when computes are configured; without them a run stays `queued`. SQL tasks need engine 0.4.0 or
later. With an earlier engine every SQL task run fails, and the console does not offer Jobs.

The compute policy of a job's run-as principal limits the size of its job computes. A run that needs a new compute of a
size the policy does not allow ends `failed` with `KRISHIV_COMPUTE_POLICY_VIOLATION`; `auto` takes the smallest size,
so a policy that leaves that size out refuses `auto` too. A compute already made for a run is kept when the policy
changes. The policy's number of computes, profiles and idle stop do not apply to job computes.

A SQL task runs its statements in order, in one engine session on the task's compute. The session acts as the job's
run-as principal, so the statements read and write what that principal's grants allow.

Each attempt checks that principal before it opens its session. If it was deactivated since the run started, or lost `RUN`
on the compute, the attempt fails with `KRISHIV_JOB_RUN_AS_NOT_ALLOWED` and no statement is sent.

## What a statement may do

- It names tables by name. A file path, a `LOCATION`, client code, `SET` and temporary views are refused with
  `KRISHIV_STATEMENT_NOT_ALLOWED`.
- It may use the run's parameters as `:name`. They are bound as values and never pasted into the text. A parameter is a
  string; cast it where you need another type: `CAST(:day AS DATE)`.
- Its result rows are not kept. Write them to a table if you need them.

## Sent once

The platform sends each statement of an attempt at most once. When a statement ends, one of three things is recorded:

| Outcome | What it means | What follows |
|---|---|---|
| Succeeded | The engine confirmed it | The next statement runs |
| Failed | It failed, and it certainly wrote nothing | The task's retries, if it has any |
| Not known | It may or may not have taken effect | The task fails and is **not** retried |

Once the platform starts a query, every error of that query is certain, because a query writes nothing. If the engine's
answer that starts a query cannot be confirmed, the outcome is unknown. An error of a write is certain only when it
comes before the commit, such as a syntax error or a missing column. For any other error of a write the platform does not guess.

## When the outcome is not known

The attempt fails with one of these classes:

| Class | Cause |
|---|---|
| `KRISHIV_JOB_STATEMENT_OUTCOME_UNKNOWN` | The connection broke during the statement, or the engine's error does not say whether the write was committed |
| `KRISHIV_JOB_SESSION_LOST` | The engine restarted or ended while the statement ran |
| `KRISHIV_JOB_TASK_TIMEOUT` | The task's timeout passed while the statement ran |
| `KRISHIV_RESTORED` | The install was [restored from a backup](../../operations/backup-and-restore.md) that was made while the run was under way |

Restarting the platform also breaks the connection, so the SQL statements it is running end this way.

Look at the target table first. Then repair the run if the statement has to run again. A repair is refused with
`KRISHIV_JOB_SESSION_OPEN` while the engine has not confirmed that the old session is closed. Try again after a minute. If
the refusal stays, set `accept_unfinished` in the repair request. The old statement is then not confirmed to have stopped:
**its write can still be committed, next to the write of the repaired task.** The audit record of the repair says who
accepted this.

If the job's principal changed since the run, a repair as the new principal is refused until the old session is closed,
also with `accept_unfinished`. Repair the run with `version: original`, or start a new run.

The platform's catalog refuses a commit that arrives after its attempt ended, as long as the same principal runs nothing
else on that engine. While a repaired task runs there as the same principal, the catalog cannot tell the two apart. That
is why the repair waits for the old session to be closed.

## Retries

A task has no retries unless you set them. **A retry runs all statements of the task again**, also those that succeeded.
Set retries only for a task that may run twice, for example one that replaces its table with `INSERT OVERWRITE`. To keep
finished work, put the statements into separate tasks: a repair runs only the tasks that did not succeed and those after
them.
