---
description: "The krishiv.admin.v1 control API of krishiv server: inspect and end sessions and queries, drain the server, and manage resource groups and pipelines over gRPC or REST."
---

# Admin API (`krishiv.admin.v1`)

Stability: stable since 0.3. (Builds up to and including 0.3.0 report `preview` in `GetVersion` and
`system.capabilities`; 0.3.1 clears that flag.) Changes to `krishiv.admin.v1` are additive (new methods, new
fields); a breaking change ships as `krishiv.admin.v2` next to it.

`krishiv server` serves the admin API on its admin listener (port `8080` by default), over gRPC and over REST under
`/api/admin/v1`. With authentication configured, every call needs a token, and the caller's role decides what it may do
(viewer, operator or admin). See [Securing a single-node server](../deploy/single-node-server-security.md).

| Method | REST | What it does |
|---|---|---|
| `GetVersion` | `GET /version` | the server version, the API revision and `member_id` (`krishiv.server.memberId`, empty when not set) |
| `GetCapabilities` | `GET /capabilities` | the same rows as `system.capabilities` ([System tables](system-tables.md)) |
| `ListSessions` | `GET /sessions` | the open client sessions |
| `KillSession` | `POST /sessions/{session_id}:kill` | end a session and cancel its queries |
| `ListQueries` | `GET /queries` | running and recent queries |
| `CancelQuery` | `POST /queries/{query_id}:cancel` | cancel one query |
| `CancelQueriesByTag` | `POST /queries:cancelByTag` | cancel every query that carries a tag |
| `GetReadiness` | `GET /readiness` | whether the server accepts new queries |
| `GetDrainStatus`, `Drain`, `ResumeServing` | `GET`, `POST`, `DELETE /drain` | stop taking new queries, wait for running ones, resume |
| `ListResourceGroups` | `GET /resourceGroups` | the resource groups and their current load |
| `GetResourceGroupConfig`, `ValidateResourceGroupConfig`, `ReplaceResourceGroupConfig`, `ReloadResourceGroupConfig` | `GET`, `PUT /resourceGroups/config`, `POST /resourceGroups/config:validate`, `POST /resourceGroups/config:reload` | read, check, replace or reload the resource-group file ([Resource groups](../deploy/resource-groups.md)) |
| `GetConfig`, `SetConfigDefaults` | `GET /config`, `PATCH /config/defaults` | read the server's settings and change session defaults |
| `CheckStatement` | `POST /statements:check` | the objects one SQL statement needs, without running it ([below](#checking-a-statement)) |
| `RevokeCredentials`, `LiftRevocation`, `ListRevocations` | `POST /revocations`, `POST /revocations:lift`, `GET /revocations` | refuse credentials before they expire, take that back, and list what is refused ([Revoke a credential](../deploy/single-node-server-security.md#revoke-a-credential)) |
| `GetLoad` | `GET /load` | how busy the server is, for an autoscaler: queries running and queued, queue waits, spill, cache hits, what a drain would wait for, and since when there has been no work; the numbers are this server's own, not a sum over several servers; CPU time, spill and cache hits count only queries that ran with `krishiv.metrics.enabled` set (off by default) |
| `ListStreams` | `GET /streams` | the streaming queries of this server, oldest first: state, lag, checkpoint and throughput numbers; your own, or everyone's with `Monitor`; `streamId` keeps one stream, `liveOnly` those that are starting or running; a number the stream did not report is left out, and an unknown id gives an empty list; the list is this server's own and is empty after a restart |
| `ListPipelines`, `GetPipeline` | `GET /pipelines`, `GET /pipelines/{pipeline_id}` | the deployed [pipelines](../guides/pipelines.md) that the caller owns, or all with `Manage` |
| `ListPipelineRuns`, `GetPipelineRun` | `GET /pipelines/{pipeline_id}/runs`, `GET /pipelines/{pipeline_id}/runs/{run_id}` | the recorded runs of a pipeline, newest first; one run also has its writer and its streaming flows ([below](#one-pipeline-run)) |
| `ListPipelineRoots` | `GET /pipelines/{pipeline_id}/roots` | the checkpoint of each streaming flow of a pipeline and what its log says now ([below](#checkpoints-of-a-pipeline)) |
| `RunPipeline` | `POST /pipelines/{pipeline_id}:run` | queue a run and return its id |
| `RefreshPipeline` | `POST /pipelines/{pipeline_id}:refresh` | run every member and answer when the run has ended |
| `StopPipeline`, `PausePipeline`, `ResumePipeline` | `POST /pipelines/{pipeline_id}:stop`, `:pause`, `:resume` | end the current run and start no more, only start no more, allow runs again |
| `TransferPipeline` | `POST /pipelines/{pipeline_id}:transfer` | give the pipeline to another owner: `ownerKind` (`user` or `service`) and `ownerName` (at most 256 bytes, without control or invisible characters and without spaces around it); needs `Manage` on the cluster, owning the pipeline is not enough. Its runs end and none starts until the new owner resumes or runs it; the owner it already has changes nothing. Whether the new owner exists is not checked, and no grant is changed |

The machine-readable definitions are `descriptor.json` (the gRPC service), `openapi.json` and `routes.json` in
`crates/krishiv-server/admin-v1/` of the repository. The API revision that a server speaks is in its
`system.capabilities` rows.

Before an upgrade or a rollback, read `GetCapabilities` from both builds. The `build` row `version` is the exact version
to match on, and the `format` rows say which versions of each stored file a build writes and reads
([Stored formats](system-tables.md#stored-formats)).

## One pipeline run

`GetPipelineRun` finds a run by its `runId`, or by `writerRequestId`: the `krishiv.pipelines.requestId` it was started
with. Give exactly one of them. Over REST, put `-` in the place of the run id:
`GET /pipelines/{pipeline_id}/runs/-?writerRequestId=<id>`. Use it after a lost answer to learn whether the start arrived.

Next to `run`, the answer has:

| Field | Meaning |
|---|---|
| `writer` | the `token`, `scope` and `requestId` the run was started with; left out when it was started without them |
| `flows` | per streaming flow that recorded its start: `flow`, `queryId`, `checkpointRoot`, `startSlot`, `entry` (`written`, `not_written`, or `unknown` when the store's answer was lost), `checkpointEnforced`, `sinks` and `enforced` |
| `enforced` | `true` only when the run has such flows, and the checkpoint and every sink of each refuse an older writer; a flow without a sink does not count as enforced |
| `endedBy` | `run` when the run ended by itself and all its work had stopped, or `abandoned` when another server process closed the record; empty while the run is open, and after its end when some of its work has not stopped or was dropped part-way |
| `instance` | the server process that holds or held the run |
| `atWork` | whether the run may still write: `yes`, `no`, or `unknown` when this server cannot tell. It is `unknown` for every run of another server process, so also for the runs from before a restart. Treat `unknown` as `yes`, unless `endedBy` is `run`: that run writes no more |

A run that the server does not know is an error, `KRISHIV_PIPELINE_NOT_FOUND`. It does not mean that the run ended: only
the newest runs of a pipeline are kept.

## Checkpoints of a pipeline

`ListPipelineRoots` has one row in `roots` per streaming flow that a recorded run started, ordered by flow. It only reads,
and it works while no run is active. A pipeline without such flows gives an empty list; a pipeline that does not exist, or
that you may not see, is the error `KRISHIV_PIPELINE_NOT_FOUND`.

| Field | Meaning |
|---|---|
| `flow`, `queryId`, `checkpointRoot` | the flow, its streaming query and where that keeps its checkpoint |
| `runId` | the newest run that recorded a start of the flow; `checkpointRoot` and `enforced` are of that run |
| `newestSlot` | the number of the newest entry in the checkpoint log |
| `maxToken` | the highest writer token in the log; left out when no writer with a token wrote to it |
| `sealed` | `true` when the log is sealed, so that no start follows |
| `enforced` | `true` when the checkpoint and every sink of that start refuse an older writer |
| `errorClass` | the class of the error that kept the log from being read |

The caller needs the right to read at `checkpointRoot`, as for any other path: inside `krishiv.io.local.allowedRoots` or
`krishiv.io.objectStore.allowedPrefixes`, and with the role `operator` or higher. Without it that row has the `errorClass`
`KRISHIV_INSUFFICIENT_PERMISSIONS`. A store that does not answer in 10 seconds gives `KRISHIV_PIPELINE_CHECKPOINT_TIMEOUT`.

A checkpoint that cannot be read is listed with its `errorClass`, never left out. `sealed` and `maxToken` are then left
out: treat them as unknown. `newestSlot` is there when only the newest entry could not be read. An empty or deleted
checkpoint folder has no `newestSlot`, `sealed` is `false`, and there is no error.

## Checking a statement

`CheckStatement` answers which tables, views, functions and paths one SQL statement needs and with which privilege, so
that a service can ask a person to approve the statement before it runs. Nothing runs: no table is read or written, and
no session of the server changes.

```text
POST /api/admin/v1/statements:check
{"sql": "INSERT INTO daily SELECT * FROM sales", "catalog": "spark_catalog", "namespace": "default"}
```

**Who may call it.** A service principal with the privilege `check-statement`
(`krishiv.auth.principals.<name>.privileges = check-statement`), acting for no one. A role is not enough, not even
administrator, and a server without authentication refuses every call. The answer names objects the caller may have no
grant on, so give the privilege only to the service that needs it.

**What it needs.** `catalog` and `namespace` are required: they are the ones the statement will run with. `spark_profile`
and `settings` are optional; `settings` takes only keys that a user session may set, and no storage settings. The
statement may not use the temporary views, variables or temporary functions of a session.

**Using the answer.**

1. Refuse the statement when `complete` is `false`. The list may then miss entries; `incomplete_reasons` says why.
2. Before the run, compare `statement_sha256` with the text you are about to send, and `context` with the catalog,
   namespace, profile and settings of the run. The same text can be another statement in another context.
3. Run the statement in a new session, so that no temporary object shadows a name.
4. The answer grants nothing and holds no lock. The run is analyzed and authorized again, and a view or table that changed
   in between can need other objects.

Each entry of `objects` has the `kind`, the parts of the `name`, the `privilege` and the `access` (`read` or `write`).
`via` lists the views it is reached through, outermost first, and is empty for an object the statement names itself.

`complete` covers every object the statement names or reaches through a view. It leaves out what a run asks about
directories: the storage directory of a table or namespace in the list, and a second privilege on a path in the list.

| `incomplete_reasons` | The statement |
|---|---|
| `PATH_READ` | reads files by path |
| `USER_CODE_AT_ANALYSIS` | needs user code, such as a Python table function, to be analyzed |
| `DYNAMIC_SQL` | builds SQL text that is only known when it runs |
| `SCRIPT` | is a SQL script or uses session variables |
| `SUBQUERY_IN_WRITE` | has a subquery in a write that the check does not follow |
| `VIEW_NOT_EXPANDED` | reads a view whose tables are not shown, such as a `SECURITY DEFINER` view |
| `FILES_NOT_LISTED` | changes partitions or files whose paths are only known when it runs |
| `CATALOG_IDENTITY` | uses a catalog that needs the identity of the user |
| `OTHER` | is of a kind that the check does not list in full |

New codes may be added; treat an unknown one as a reason to refuse.

A server checks at most 8 statements at once (`KRISHIV_STATEMENT_CHECK_LIMIT`, HTTP 429), each for at most 10 seconds
(`KRISHIV_STATEMENT_CHECK_TIMEOUT`, HTTP 503), and a request is at most 1 MiB. These limits are first values and may
change. A statement that does not parse, or names a table that does not exist, answers the error its run would give. The
audit log records each call with the hash of the statement, never its text.

## Cancel by tag and waiting for the end

A cancel returns before the cancelled statements have finished: a commit that is already running goes on.
`CancelQueriesByTag` takes `waitMs` (default 0, at most 60000) and answers `ended`, `runningIds` (at most 1000),
`scope` (`own` without `Operate`, else `all`) and `serverInstance`.

To stop a principal's work, first revoke its access, then call with the tag and repeat until `ended` is true,
each time with a new `requestId` (a repeated `requestId` returns the first answer). A statement that arrives
during a wait is not cancelled by that call; it keeps `ended` false. The call goes on if the client disconnects.

`ended` speaks only of the matched statements on the server named by `serverInstance`; after a restart,
compare it. It does not say that a streaming query started by one of them has stopped, that maintenance after
a commit is over, or that a remote commit whose caller went away has finished.
