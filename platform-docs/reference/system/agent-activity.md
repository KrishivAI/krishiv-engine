---
description: "The system.ai.agent_activity table: one row per tool call through the Krishiv platform MCP, its columns and who may read it."
---

# `system.ai.agent_activity`

> **Draft.** This table is the design: it is not on `main` yet. Until it is, each `run_query` statement is an
> audit record `mcp_statement.run`.

One row per tool call through the [platform MCP](../../agents/connect-an-agent.md), from a person's client or an
[agent](../../agents/index.md). A row is never changed after it is written and holds no conversation text. Rows
are kept for the audit period.

| Column | Type | |
|---|---|---|
| `call_id` | STRING | The call's id. |
| `event_time` | TIMESTAMP | |
| `event_date` | DATE | |
| `workspace_id` | STRING | |
| `conversation_id` | STRING | For an outside client, the SHA-256 of the MCP session id. Can be null. |
| `surface` | STRING | `platform_mcp` for calls through the platform MCP. |
| `tool` | STRING | |
| `tool_class` | STRING | `read`, `run`, `write` or `memory`. |
| `vocabulary_version` | STRING | |
| `inputs_redacted` | STRING | The arguments, at most 4 KiB. SQL has literals as `?` and credentials removed, as in query history. |
| `refusal_count` | BIGINT | For a row that counts refusals. Can be null. |
| `query_id` | STRING | Joins `system.query.history`. Can be null. |
| `rows_returned` | BIGINT | Can be null. |
| `bytes_returned` | BIGINT | Can be null. |
| `ai_record_id` | STRING | Joins `system.ai.usage`. Can be null. |
| `outcome` | STRING | `ok`, `refused`, `error` or `proposed`. |
| `reason_class` | STRING | For a refusal: the rule that refused (limit, class, grant or switch). Can be null. |
| `proposal_id` | STRING | For a `write` call, the [proposal](../../agents/approvals.md) it filed. Can be null. |
| `latency_ms` | BIGINT | |
| `support_id` | STRING | The request's `X-Request-Id`. |

The table also has the columns that name who called: the principal (a person or an agent) and the actor
*(design: their names are not fixed yet)*.

Refused calls of one principal, tool and reason in the same minute share one row, with `refusal_count`. A call
refused before sign-in is not a row.

The agent, its owner, the person it acted for and admins can read its rows.

Compute cost is in `system.billing.usage`.
