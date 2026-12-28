---
description: "The system.ai.agent_activity table: one row per tool call through the Krishiv Data Platform MCP, its columns and who may read it."
---

# `system.ai.agent_activity`

> **Draft.** The platform writes these rows, but `system.ai.agent_activity` cannot be queried yet. Parts marked
> *(design)* are not filled. Each `run_query` statement is also an audit record `mcp_statement.run`.

One row per tool call through the [platform MCP](../../agents/connect-an-agent.md), from a person's client or an
[agent](../../agents/index.md). A row is never changed after it is written and holds no conversation text. Rows
are kept for the audit period.

Calls are recorded where `KRISHIV_MCP_SPOOL_DIR` names a folder, as the Compose install does. Rows wait there until
the platform has stored them. A workspace that fills its share of the folder (64 MiB) has its calls refused until it
drains. Unset, no call is recorded.

| Column | Type | |
|---|---|---|
| `call_id` | STRING | The call's id. |
| `event_time` | TIMESTAMP | |
| `event_date` | DATE | |
| `workspace_id` | STRING | |
| `conversation_id` | STRING | For an outside client, the SHA-256 of the MCP session id. Can be null. |
| `trace_id` | STRING | The request's id, so far the same as `support_id`. Can be null. |
| `surface` | STRING | `platform_mcp` for calls through the platform MCP. |
| `tool` | STRING | |
| `tool_class` | STRING | `read`, `run`, `write` or `memory`. |
| `vocabulary_version` | STRING | |
| `inputs_redacted` | STRING | The arguments, at most 4 KiB. SQL has literals as `?` and credentials removed, as in query history; an argument marked as content is kept as its size and hash. |
| `refusal_count` | BIGINT | For a row that counts refusals. Can be null. |
| `query_id` | STRING | Joins `system.query.history`. *(design)* |
| `rows_returned` | BIGINT | *(design)* |
| `bytes_returned` | BIGINT | *(design)* |
| `ai_record_id` | STRING | Joins `system.ai.usage`. *(design)* |
| `outcome` | STRING | `ok`, `refused`, `error` or `proposed`. |
| `reason_class` | STRING | For a refusal: the rule that refused (limit, class, grant or switch). Can be null. |
| `proposal_id` | STRING | For a `write` call, the [proposal](../../agents/approvals.md) it filed. Can be null. |
| `latency_ms` | BIGINT | |
| `support_id` | STRING | The request's `X-Request-Id`. |

`principal_id`, `principal_name` and `principal_kind` (`person`, `service` or `agent`) name who called.
`actor_id`, `actor_name` and `actor_kind` are for the one who acted for them *(design)*.

Refused calls of one principal, tool and reason in the same minute share one row, with `refusal_count`; counts of
a minute that has not ended are lost if the server stops. A refused token, an unknown tool name and a call refused
because the folder is full are not rows.

*(design)* The agent, its owner, the person it acted for and admins can read its rows.

Compute cost is in `system.billing.usage`.
