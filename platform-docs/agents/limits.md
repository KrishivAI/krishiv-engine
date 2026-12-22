---
description: "Limits on agents in the Krishiv Platform: queries, memory, scans, results, tool calls and sessions, where they are set and what a refusal says."
---

# Limits

> **Not in 0.1.** Release 0.1 has no agents and no MCP endpoint. This page describes what is planned; details may
> change.

Each agent has limits in each workspace it is admitted to. A workspace admin sets the workspace's defaults and
can set other numbers for one agent; an empty value means the workspace default.

| Limit | Name | Default |
|---|---|---|
| Queries at once | `max_concurrent` | Workspace default |
| Queries waiting | `max_queued` | Workspace default |
| Memory for one query | `per_query_memory_bytes` | Workspace default |
| Memory for all the agent's queries | `agent_memory_bytes` | Workspace default |
| Bytes scanned per period | `scan_budget_bytes`, `scan_budget_period` | Workspace default |
| Rows and bytes returned by a tool | `max_result_rows`, `max_result_bytes` | Workspace default |
| Tool calls per minute | `tool_calls_per_minute` | Workspace default |
| Open MCP sessions | `max_sessions` | 2 |
| May start job runs | `allow_trigger_run` | `false` |
| Compute its tools use | `default_compute_id` | The workspace's default MCP compute |

People who use the platform MCP have limits too: `person_tool_calls_per_minute` (120) and
`person_max_sessions` (4), set per workspace.

Limits on queries and memory hold on each compute, not across them. Until the engine runs agents below people,
an agent's queries run in a group of their own at normal priority.

Tool calls are counted on each MCP replica. A principal with sessions on several replicas can make up to that
many times the limit; the session limit bounds how many.

## When a limit is reached

The tool call is refused with `KRISHIV_AGENT_LIMIT_EXCEEDED`. The error names the limit, its value, when it
resets and who can raise it. A new session over the session limit is refused with `KRISHIV_MCP_RATE_LIMITED`
and `details.limit = sessions`.

## Routes

| Routes | What they do |
|---|---|
| `GET`, `PUT /api/v1/w/{ws}/settings/agents` | The workspace's defaults and its agent and MCP settings. |
| `GET`, `PUT /api/v1/w/{ws}/agents/{a}/limits` | One agent's numbers in this workspace. |
