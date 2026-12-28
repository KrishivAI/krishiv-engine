---
description: "Limits on agents in the Krishiv Data Platform: queries, memory, scans, results, tool calls and sessions, where they are set and what a refusal says."
---

# Limits

> **Draft.** These limits hold in this release: the caps of one `run_query` ([Tools](tools.md)), the 16 open MCP
> sessions of one principal in a workspace on each replica, how many `run_query` calls one person or agent has
> running at once in a workspace, which is 4, and tool calls per minute (`tool_calls_per_minute` for an agent,
> `person_tool_calls_per_minute` for a person). Each replica also holds only so many sessions in all.
> An admin can set the other numbers on this page through the API, and they are kept, but nothing holds an agent to
> them yet. Parts marked *(design)* are not served yet.

Each agent has limits in each workspace it is admitted to. A workspace admin sets the workspace's defaults and
can set other numbers for one agent, higher or lower; an empty value means the workspace default. A default holds
for each agent on its own, not for all agents together.

| Limit | Name | Default |
|---|---|---|
| Queries at once | `max_concurrent` | Workspace default, 4 until an admin sets another |
| Queries waiting | `max_queued` | Workspace default, 4 until an admin sets another |
| Memory for one query | `per_query_memory_bytes` | Workspace default |
| Memory for all the agent's queries | `agent_memory_bytes` | Workspace default |
| Bytes scanned per period | `scan_budget_bytes`, `scan_budget_period` | Workspace default |
| Bytes scanned by one query | `max_scan_bytes` | Workspace default |
| Rows and bytes returned by a tool | `max_result_rows`, `max_result_bytes` | Workspace default |
| Tool calls per minute | `tool_calls_per_minute` | Workspace default, 60 until an admin sets another |
| Tool calls at once | `max_calls_at_once` | Workspace default, 2 until an admin sets another |
| Seconds one query may run | `max_query_seconds` | Workspace default, 600 until an admin sets another |
| May start and cancel job runs | `allow_trigger_run` | `false` |
| Compute its tools use | `default_compute` | The workspace's default MCP compute |

`scan_budget_bytes` and `scan_budget_period` are set together or not at all.

People who use the platform MCP have limits too, set per workspace: `person_tool_calls_per_minute` (120 until an admin
sets another), which is applied, and `person_max_calls_at_once`, which is kept but not applied yet.

Limits on queries and memory hold on each compute, not across them. Until the engine runs agents below people,
an agent's queries run in a group of their own at normal priority.

Tool calls per minute are counted on each MCP replica, so a principal whose calls reach several replicas can make up
to that many times the limit. Every tool call counts, over any 60 seconds, for one principal in one workspace; a call
refused for this limit does not count, and a restart of the replica starts the count again. A changed number holds
from the next call.

Every number has a largest value: 2,147,483,647 for a count, 9,007,199,254,740,991 for rows and bytes, and
31,536,000 (a year) for seconds. A larger one is refused.

An agent removed from a workspace keeps nothing: admitted again, it starts with the workspace's defaults.

## When a limit is reached

The tool call is refused with `KRISHIV_AGENT_LIMIT_EXCEEDED`, and nothing ran. The error names the limit and its value;
for the fifth `run_query` at once that is `calls_at_once` and 4, and the client calls again when one of the four has
answered. A call over the calls per minute is `tool_calls_per_minute`, with its value and `retry_after_seconds`, the
time until a call is free again; a workspace admin can raise the number, and the refusal is in the agent's activity.
*(design)* For the other limits it also says when the limit resets and who can raise it. A principal's seventeenth
session in a workspace on one replica is not refused: it ends that principal's session used longest ago. A replica
that holds as many sessions as it may answers `initialize` with `503`, and the client tries again.

## Routes

| Routes | What they do |
|---|---|
| `GET`, `PUT /api/v1/w/{ws}/settings/agents` | The workspace's defaults and its agent and MCP settings. |
| `GET`, `PUT /api/v1/w/{ws}/agents/{a}/limits` | One agent's numbers in this workspace. |

A workspace admin reads and changes both. An agent's limits can also be read by whoever answers for the agent: the
person or the team that owns it, and an organization admin. For anyone else, and for an agent that is not admitted to
the workspace, the answer is `404`.

A `PUT` sends the whole state: a number that is left out is no longer set.

```json
{
  "limits": {"max_concurrent": 2, "scan_budget_bytes": 1000000000000, "scan_budget_period": "day"},
  "default_compute": null,
  "allow_trigger_run": false
}
```

Each answer has a `version`, which is also its `ETag`, and is 0 until something is set. Send it as `If-Match` with the
`PUT`, and a change that somebody else made in between is not lost: the answer is `412`. A number out of range, or a
compute the workspace does not have, is refused with the path of the field, such as `limits.max_concurrent`.

The answer for an agent has two more parts. `in_force` holds the number that counts for each limit: the agent's own,
else the workspace's default, else the platform's. `pending_computes` lists the running computes that do not hold the
agent to its limits yet; for now that is every running compute.

Every change is an audit record, `agent_limits.update` or `agent_settings.update`, with the old and new value of each
field that changed.
