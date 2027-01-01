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
| `GetVersion` | `GET /version` | the server version, the API revision, `member_id` (`krishiv.server.memberId`, empty when not set), the commit the build was made from, and whether it is a development build (anything but a release) |
| `GetCapabilities` | `GET /capabilities` | the same rows as `system.capabilities` ([System tables](system-tables.md)) |
| `ListSessions` | `GET /sessions` | the open client sessions |
| `KillSession` | `POST /sessions/{session_id}:kill` | end a session and cancel its queries |
| `ListQueries` | `GET /queries` | running and recent queries |
| `GetQuery` | `GET /queries/{query_id}` | one running or recent query: its usage, operators, the operator that used the most CPU time, plan and performance hints; see below |
| `CancelQuery` | `POST /queries/{query_id}:cancel` | cancel one query |
| `CancelQueriesByTag` | `POST /queries:cancelByTag` | cancel every query that carries a tag |
| `GetReadiness` | `GET /readiness` | whether the server accepts new queries |
| `GetDrainStatus`, `Drain`, `ResumeServing` | `GET`, `POST`, `DELETE /drain` | stop taking new queries, wait for running ones, resume |
| `ListResourceGroups` | `GET /resourceGroups` | the resource groups and their current load |
| `GetResourceGroupConfig`, `ValidateResourceGroupConfig`, `ReplaceResourceGroupConfig`, `ReloadResourceGroupConfig` | `GET`, `PUT /resourceGroups/config`, `POST /resourceGroups/config:validate`, `POST /resourceGroups/config:reload` | read, check, replace or reload the resource-group file ([Resource groups](../deploy/resource-groups.md)) |
| `GetConfig`, `SetConfigDefaults` | `GET /config`, `PATCH /config/defaults` | read the server's settings and change session defaults |
| `RevokeCredentials`, `LiftRevocation`, `ListRevocations` | `POST /revocations`, `POST /revocations:lift`, `GET /revocations` | refuse credentials before they expire, take that back, and list what is refused ([Revoke a credential](../deploy/single-node-server-security.md#revoke-a-credential)) |
| `GetLoad` | `GET /load` | how busy the server is, for an autoscaler: queries running and queued, queue waits, spill, cache hits, what a drain would wait for, and since when there has been no work; the numbers are this server's own, not a sum over several servers; CPU time, spill and cache hits count only queries that ran with `krishiv.metrics.enabled` set (off by default) |
| `ListStreams` | `GET /streams` | the streaming queries of this server, oldest first: state, lag, checkpoint and throughput numbers; your own, or everyone's with `Monitor`; `streamId` keeps one stream, `liveOnly` those that are starting or running; a number the stream did not report is left out, and an unknown id gives an empty list; the list is this server's own and is empty after a restart |
| `ListPartitionAdvice` | `GET /partitionAdvice` | the partition columns that the kept query history suggests, by table and rank, as `system.partition_advice`; needs `Monitor`, because it is drawn from everyone's queries; empty without `krishiv.history.path` |
| `ListPipelines`, `GetPipeline` | `GET /pipelines`, `GET /pipelines/{pipeline_id}` | the deployed [pipelines](../guides/pipelines.md) that the caller owns, or all with `Manage` |
| `ListPipelineRuns`, `GetPipelineRun` | `GET /pipelines/{pipeline_id}/runs`, `GET /pipelines/{pipeline_id}/runs/{run_id}` | the recorded runs of a pipeline, newest first |
| `RunPipeline` | `POST /pipelines/{pipeline_id}:run` | queue a run and return its id |
| `RefreshPipeline` | `POST /pipelines/{pipeline_id}:refresh` | run every member and answer when the run has ended |
| `StopPipeline`, `PausePipeline`, `ResumePipeline` | `POST /pipelines/{pipeline_id}:stop`, `:pause`, `:resume` | end the current run and start no more, only start no more, allow runs again |
| `TransferPipeline` | `POST /pipelines/{pipeline_id}:transfer` | give the pipeline to another owner: `ownerKind` (`user` or `service`) and `ownerName` (at most 256 bytes, without control or invisible characters and without spaces around it); needs `Manage` on the cluster, owning the pipeline is not enough. Its runs end and none starts until the new owner resumes or runs it; the owner it already has changes nothing. Whether the new owner exists is not checked, and no grant is changed |

`GetQuery` answers for your own queries, or for everyone's with `Monitor`; any other id is not found, whether it exists or
not. It knows the queries of `ListQueries`: one that only the kept history still has, for example after a restart, is not
found. Literals in the query text are masked, and a plan node has a name and children but no expressions. The plan needs
`krishiv.history.path`; `planPending` says that it is still being written. When several sessions used the same query id,
`sessionId` picks the run. The plan is then omitted, as it is for an earlier run whose id was used again; `planWithheld`
is true only when you can see the other session's run.

The machine-readable definitions are `descriptor.json` (the gRPC service), `openapi.json` and `routes.json` in
`crates/krishiv-server/admin-v1/` of the repository. The API revision that a server speaks is in its
`system.capabilities` rows.

Before an upgrade or a rollback, read `GetCapabilities` from both builds. The `build` row `version` is the exact version
to match on, and the `format` rows say which versions of each stored file a build writes and reads
([Stored formats](system-tables.md#stored-formats)).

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
