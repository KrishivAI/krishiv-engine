---
description: "Start a Krishiv Data Platform job from Airflow, Dagster, Prefect or any other orchestrator: sign in, start a run safely, follow it to its end and cancel it."
---

# Run jobs from an orchestrator

> **Draft.** There is no Airflow, Dagster or Prefect package yet. A task of your tool calls the HTTP routes below.
> A run stays `queued` on an install with no computes configured, and SQL tasks need engine 0.4.0 or later.

The job lives in Krishiv: you make it and its tasks in the [console](../console/jobs.md) or through the API. The
orchestrator only starts a run, waits for it and, if asked, cancels it.

## Set up once

1. An organization admin makes a service principal for the orchestrator.
2. An admin of the workspace adds it as a member with the workspace role `admin`. The job routes do not read grants
   yet, only roles and the job's owner: `operator` can start a run but cannot read one of a job it does not own.
3. Give the tool a credential with the scope `run`, limited to that workspace. It reads, and starts and cancels
   job runs; repairing a run needs `write`. It is one of:
   - a [service token](../reference/identity/tokens.md), kept in the tool's secret store;
   - in GitHub Actions, GitLab CI or Kubernetes, a
     [token exchange](../reference/identity/tokens.md#exchanging-a-workloads-token), which needs no stored secret.
     The token lasts 15 minutes by default: exchange again when a poll answers `401`.

> This credential can do everything in the workspace. Keep it as you would an admin's.

Send it on every request as `Authorization: Bearer <token>`.

## Start a run

```text
POST /api/v1/w/{ws}/jobs/{job}:run
Idempotency-Key: <one key for this try>
Content-Type: application/json

{"parameters": {"day": "2026-01-01"}}
```

`{job}` is the job's name or id. `parameters` holds text values, and a name the job does not have is refused. The
answer is `202` with the run. Keep its `id`.

**Make the key from the orchestrator's run, task and try number.** Then a request you send again, after a timeout or
a lost answer, gives you the run it already made instead of a second one. A new try has a new key, so it starts a new
run. A key is 1 to 255 visible ASCII characters (hash a longer one). After 24 hours the same key still gives you the
run it started.

## Follow the run

```text
GET /api/v1/w/{ws}/runs/{run}
```

Poll until the run is over. Wait a few seconds between polls, and longer for a long job.

| `state` | Meaning | The tool |
| --- | --- | --- |
| `queued`, `waiting`, `running`, `cancelling` | Not over. `wait_reason` says why a run is held back. | Polls again. |
| `succeeded` | Every task succeeded or was left out. | Succeeds. |
| `failed` | A task failed with no retry left. | Fails. |
| `timed_out` | The run's time limit passed. | Fails. |
| `cancelled` | A person, a token or the job's overlap setting cancelled it. | Fails. |
| `skipped` | A scheduled or triggered run met a run of the job that was still going, and the job skips then, or a scheduled time passed while the service was down. Nothing ran. | Does not report success. |

A later release can add states. Treat a state you don't know as not over while `ended_at` is empty, and as a failure
once `ended_at` is set. Never treat it as success.

A run that someone repairs in Krishiv opens again with the same id. A tool that already stopped does not see that.

Show the run's state and its id or console link in the orchestrator. Task errors are at
`GET /api/v1/w/{ws}/runs/{run}/tasks`, and the log of a task at `GET /api/v1/w/{ws}/runs/{run}/logs?task={key}`. Give
the orchestrator's task its own time limit, so a run that stays `queued` does not wait for ever.

## Cancel a run

When the orchestrator's task is stopped or times out:

```text
POST /api/v1/w/{ws}/runs/{run}:cancel
```

The run is `cancelled` at once when no task is running, else `cancelling` until the running tasks have stopped. Keep
polling if you need to know that they did. Cancelling a run that is over changes nothing.

## Errors

The [API overview](../reference/api/index.md) has the error shape.

| Answer | What to do |
| --- | --- |
| No answer, a timeout, `503` | Send the same request again, with the same key, after a pause. |
| `409` `conflict`: the same key is still being handled | Wait and send it again. |
| `429` | Wait for `Retry-After`, then send it again. |
| `401`, `403`, `404` | Stop: check the token, its scope and workspace, the role and the job's name. |
| `422` `idempotency_mismatch` | Stop: the key was used before for a different request. |

## Test your tool against a throwaway install

The repository's `deploy/compose/` has two scripts that exercise these routes; they need `curl`, `jq` and `python3`,
and the first also Docker Compose on the install's host.
**Never point the first at a real install:** it claims a new install's setup link and makes an admin.

1. Install with [Compose](../reference/install.md).
2. `JOB_TOKEN_FILE=job-token deploy/compose/scan-token.sh <install folder>` makes a service principal, a small SQL
   job `job-check`, and a `run` token in `job-token` (the workspace id in `job-token.workspace`). Add the Compose project name after
   the folder if it is not `krishiv`. The script also prints the admin's `write` token; keep it out of shared logs.
3. `TOKEN="$(cat job-token)" WORKSPACE="$(cat job-token.workspace)" deploy/compose/job-check.sh` starts a run, sends
   the request again, follows the run and cancels it. With an engine older than 0.4.0, add `EXPECT=failed`.

## Not supported yet

Starting backfills and triggers from the orchestrator.
