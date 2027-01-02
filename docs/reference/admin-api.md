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
| `CheckStatement` | `POST /statements:check` | the objects one SQL statement needs, without running it ([below](#checking-a-statement)) |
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
| `PATH_READ` | reads files by path, or creates or changes a Delta table that it names by its path |
| `USER_CODE_AT_ANALYSIS` | needs user code, such as a Python table function, to be analyzed |
| `DYNAMIC_SQL` | has SQL text that is only known when it runs, such as `EXECUTE IMMEDIATE` of a computed text or a `${env:..}` reference that its run replaces |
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
