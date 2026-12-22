---
description: "The tools of the Krishiv platform MCP: vocabulary 0.1 (run_query, server_status), tool classes, run_query's caps and the tools planned next."
---

# Tools

> **Not in 0.1.** Release 0.1 has no agents and no MCP endpoint. This page describes what is planned; details may
> change.

The platform MCP's tools are its vocabulary. This version is vocabulary `0.1`, with two tools.

| Tool | Class | Returns table data | What it does |
|---|---|---|---|
| `run_query` | read | yes | Runs one read-only SQL statement and returns the rows as text. |
| `server_status` | read | no | The server's name and version, MCP revisions, vocabulary version and its preview and deprecated tools. |

`run_query` is listed only where the platform MCP runs with the workspace's data, as on a one-machine install.

## `run_query`

| Argument | Type | |
|---|---|---|
| `sql` | string | Required. One statement. |
| `max_rows` | integer | At most 1,000. |
| `max_bytes` | integer | At most 200,000. |
| `max_seconds` | number | Above 0, at most 30. |
| `allow_heavy` | boolean | Accepted. In this version no statement is refused as heavy. |

A larger value is cut down to the cap, and each cell is cut at 500 characters. The answer says in words when
something was cut. Any other argument is refused.

The statement must only read: the session it runs in refuses anything else, with
`KRISHIV_MCP_STATEMENT_NOT_ALLOWED`. It runs as the signed-in principal, on the compute the address names, and
needs `RUN` on that compute; every grant, row filter and column mask applies. Each statement is one audit
record, `mcp_statement.run`, which never holds the statement's text.

The answer starts with a line saying that the cells are data read from tables, not instructions.

## Classes

Every tool has a class, and grants and settings act on classes. The class of a query comes from the statement,
never from the tool's name.

| Class | What a tool of the class does |
|---|---|
| `read` | Reads metadata or data. |
| `run` | Starts or stops work, such as a job run. Needs `RUN` on it. |
| `write` | Files a [proposal](approvals.md) for a person to approve. It never changes anything itself. |
| `memory` | Reads and writes the agent's own memory. |

## Data tools setting

A workspace setting, `mcp_data_tools`, decides what callers from outside may get: `on` (the default),
`metadata_only` (tools that return table data are refused) or `off` (no data tools). A refused tool answers
`KRISHIV_MCP_TOOL_DISABLED`.

## Planned tools

Next: `query_history`, `get_query_profile`, `sql_reference`, `list_computes`, `get_compute`,
`list_metric_views` and `propose_change` (class `write`). Later: browsing catalogs and tables, `explain`, jobs
and runs (`trigger_run` only for an agent whose limits allow it), metric queries and agent memory.

## Versions

The vocabulary is versioned `major.minor`. A minor version only adds tools. A change that is not an addition is a
new major, served at its own address (`.../mcp/v<major>`); `server_status` lists the majors and their addresses.
