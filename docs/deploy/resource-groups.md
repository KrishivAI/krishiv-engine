---
description: "Route queries into resource groups with concurrency, queue, memory, core and scan limits; tag requests and cancel by tag."
---

# Resource groups and request tags

A single-node Krishiv server can share its engine between several clients. Resource groups let you decide how
much of the engine each kind of query may use: how many run at once, how many wait, how much memory, how many cores
and how much scan each one gets, and which query is stopped first when memory runs out.

Resource groups are configured for the server as a whole, so the limits hold across every session on it.

## Configure the groups

Point `krishiv.workload.resourceGroups.file` at a JSON file. The shape follows Trino's `resource-groups.json`,
restricted to the subset Krishiv supports. A complete example is in
[`docs/examples/resource-groups.json`](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/examples/resource-groups.json):

```json
{
  "rootGroups": [
    {
      "name": "root",
      "hardConcurrencyLimit": 16,
      "maxQueued": 200,
      "schedulingPolicy": "weighted_fair",
      "subGroups": [
        {"name": "interactive", "hardConcurrencyLimit": 16, "maxQueued": 50, "schedulingWeight": 3,
         "priority": 80, "workloadClass": "interactive"},
        {"name": "batch", "hardConcurrencyLimit": 6, "maxQueued": 100, "schedulingWeight": 1,
         "priority": 30, "workloadClass": "batch"},
        {"name": "background", "hardConcurrencyLimit": 2, "maxQueued": 100, "schedulingWeight": 1,
         "priority": 10, "workloadClass": "background"}
      ]
    }
  ],
  "selectors": [
    {"clientTags": ["background"], "group": "root.background"},
    {"queryType": "WRITE", "group": "root.batch"}
  ],
  "defaultGroup": "root.interactive"
}
```

What each field controls:

| Field | Meaning |
|---|---|
| `hardConcurrencyLimit` | Most queries of the group that run at once. |
| `maxQueued` | Most queries of the group that may wait for a slot. |
| `schedulingPolicy`, `schedulingWeight` | How queued queries of sibling groups share the slots. |
| `priority` | Which query is aborted first when the memory pool is exhausted: the lowest priority goes first. |
| `perQueryMemoryLimit` | Memory one query of the group may hold, as a size or a percentage of the pool. |
| `perQueryExecutionTimeLimit` | Longest one query of the group may run, as `"30s"`, `"15m"`, `"1h"` or `"1d"`. Past it the query fails with `KRISHIV_QUERY_TIMEOUT`. |
| `perQueryScanLimit` | Most bytes one query of the group may read from storage. Past it the query fails with `KRISHIV_QUERY_SCAN_LIMIT`. |
| `perQueryCoreLimit` | Most cores one query of the group uses at once. A query is never failed for it: it runs on fewer cores, and the others stay free for the queries beside it. Reads from storage, planning, a connector's own blocking calls and Python worker processes are not counted. |
| `perQueryResultRowsLimit`, `perQueryResultBytesLimit` | Most rows, or bytes by Arrow size, one query of the group may return to its client. Past either one the query fails with `KRISHIV_QUERY_RESULT_LIMIT`. Rows are counted as they reach the client, after the whole plan has run, user-defined functions included; bytes are those of the rows returned (the values and offsets of each batch's own rows, a `LIMIT` or a filter counting only what it keeps), not of the buffers behind them, except in a dictionary, fixed-size-list or nested (list, struct, map or union) column, where a sliced batch counts its whole backing buffers even when a `LIMIT` or a filter keeps few rows. A write is never stopped by these, nor is a query the engine runs for itself, whose rows no client receives: a cache fill (`cache()`, `CACHE TABLE`), a checkpoint, the find query and the source read of a `DELETE`, `UPDATE` or `MERGE`, and a SQL script's statements before its last (the script's result is held, and capped when it is returned). |
| `workloadClass` | The class the group's queries run as, for example `interactive`, `batch`, `background` or `agent`. |
| `minShare`, `maxShare`, `keepIdleShare` | How the groups divide the task slots of a cluster; see [below](#slot-shares). |
| `selectors` | Rules that route a query to a group, by `source` (a pattern), by `clientTags` or by `queryType`. |
| `defaultGroup` | The group for a query no selector matches. |

The five `perQuery*Limit` fields other than memory are limits a session cannot raise. A group that leaves one out takes
its parent's, so a parent can hold the defaults and a subgroup can set numbers of its own. A session's own
`krishiv.query.maxExecutionTime`, `krishiv.query.maxScanBytes` or `krishiv.query.maxCores` still applies when it is
lower than the group's.
Each limit must be at least 1; leave a field out for no limit. `perQueryScanLimit` and
`perQueryResultBytesLimit` take whole numbers of bytes only (`1000000`, not `1g`), unlike `perQueryMemoryLimit` and the
session's `krishiv.query.maxScanBytes`, which take sizes. The error of a scan limit or a time limit names the setting
that fixed the limit it hit, and says whether the session or only an administrator can raise it. A reload of the file applies to the next query of
every open session. A query that reads only `system` tables is not admitted through a group, so these limits do
not apply to it. Each statement of a SQL script takes its group's limits, but the script as a whole is timed only by
the session's `krishiv.query.maxExecutionTime`. A query answered from the result cache (`krishiv.resultCache.*`,
off by default) is not counted against a result cap. Only a result a principal's own plain read produced is cached (a run the engine makes for itself, such as a checkpoint
or a script's intermediate statement, takes no cap and so neither fills nor reads the cache), and it is replayed to the
principal that produced it (the principal is part of the cache key); two gaps follow: a cap lowered by a reload does not reach a cached result until its entry expires (`krishiv.resultCache.ttl`),
and a principal that selectors route to two groups (by `source` or `clientTags`) can get from the cache what the
other group would have refused.

If the file is missing or does not parse, the server does not start. The error is
`KRISHIV_RESOURCE_GROUP_CONFIG_INVALID`, and it names the problem.

This setting is new in 0.3.0, as the [configuration reference](../reference/config/index.md) lists it. The server is
is part of 0.3.0.

### Slot shares

`minShare`, `maxShare` and `keepIdleShare` are percentages such as `"25%"`. They describe how the groups divide the task
slots of a cluster. A server that runs as one process checks them and logs a warning that they have no effect.

| Field | Default | Meaning |
|---|---|---|
| `minShare` | `0%` | The slots a group gets first when it has work. |
| `maxShare` | `100%` | The most slots a group holds, also when the others are idle. |
| `keepIdleShare` | `0%` | The slots that stay empty for the group while it is idle, so that its next query starts at once. |

For a group in `rootGroups` they are shares of the cluster. For a subgroup, `minShare` and `keepIdleShare` are shares of
the parent's `minShare`, and `maxShare` is a share of the parent's `maxShare`.

The file is refused when the `minShare` of sibling groups add up to more than 100%, when a group has a `minShare` and its
parent has none, when `minShare` is more slots than `maxShare` allows, when `keepIdleShare` is above `minShare`, or when
`maxShare` is `0%`.

## What happens under memory pressure

When the memory pool is full, the server aborts queries in this order: the lowest `priority` first, then the query
furthest above its share of the pool. If every group uses the default priority, the second rule alone decides, as
it did before resource groups.

## See the queue

`system.queries` shows each query's group and wait:

```sql
SELECT query_id, resource_group, queued_ns, state
FROM system.queries
ORDER BY queued_ns DESC;
```

`resource_group` is the group the query ran in. `queued_ns` is the time it waited for a slot, in nanoseconds.

## See the groups and the sessions

Two more system tables show the live state. They need no resource group file to be queried.

```sql
SELECT group_id, running, queued, hard_concurrency_limit, max_queued FROM system.resource_groups;
SELECT session_id, principal, client_type, state, queries_running FROM system.sessions;
```

`system.resource_groups` has one row per group with its limits and live counters (`running`, `queued`,
`memory_reserved_bytes`, `scan_bytes_in_window`). `system.sessions` has one row per client session, including
its tags and how many queries it is running. The web console's Workload and Sessions pages show the same tables, and
an operator can end a session there, which also cancels what it runs.

## Tag requests and cancel by tag

A client can tag a query when it starts it, so that a group of related queries can be found and stopped together.
The Rust API takes tags in `QueryOptions::tags`. The tags are recorded in `system.queries` and in the admission
request, so a query waiting in a queue can be cancelled by its tag too.

- `Session::interrupt_tag(tag)` cancels the session's own queries with an exact tag match.
- `EngineRuntime::cancel_by_tag(selector, caller, all_principals)` cancels across sessions. A user cancels their
  own queries; cancelling another principal's queries needs the admin role. It returns the ids it cancelled.

A tag such as `job=42` can also select a resource group when the query arrives through Spark Connect.
