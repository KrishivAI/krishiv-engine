---
description: "The tools of the Krishiv Data Platform MCP: vocabulary 0.2 (run_query, query_history, list_computes, get_compute, list_pipelines, get_pipeline, get_table_context, list_verified_queries, search_terms, propose_change, server_status), tool classes, run_query's caps and the tools planned next."
---

# Tools

> Tools listed as planned, and text marked *(design)*, are not served yet.

The platform MCP's tools are its vocabulary. This version is vocabulary `0.2`, with eleven tools.

| Tool | Class | Returns table data | What it does |
|---|---|---|---|
| `run_query` | read | yes | Runs one read-only SQL statement and returns the rows as text. |
| `query_history` | read | no | The queries you may see in the workspace, newest first. |
| `list_computes` | read | no | The computes you may run a query on. |
| `get_compute` | read | no | One of those computes, with the limits of a `run_query` call. |
| `list_pipelines` | read | no | The pipelines of the workspace that you may see. Preview. |
| `get_pipeline` | read | no | One of those pipelines: its owner, the principal it runs as and its current version. Preview. |
| `get_table_context` | read | no | One table's description and columns, its relationships to other tables and the terms about it. |
| `list_verified_queries` | read | no | Questions with SQL that a person vouches for. |
| `search_terms` | read | no | Business terms of the workspace and what they mean. |
| `propose_change` | write | no | Asks a person to make a change. Preview. |
| `server_status` | read | no | The server's name and version, MCP revisions, vocabulary version and its preview and deprecated tools. |

Every tool but `server_status` is listed only where the platform MCP runs with the workspace's data, as on a one-machine
install.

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
`KRISHIV_MCP_STATEMENT_NOT_ALLOWED`. If the compute cannot confirm a read-only session, the call is
refused with `KRISHIV_MCP_READ_ONLY_UNAVAILABLE` and nothing ran. The statement runs as the signed-in principal, on the compute the address names, and
needs `RUN` on that compute; every grant, row filter and column mask applies. Each statement is one audit
record, `mcp_statement.run`, which never holds the statement's text. A person or an agent can run it; a service
principal cannot.

An address without a compute uses the agent's own default compute, then the workspace's default MCP compute; without
either, the answer is
`KRISHIV_MCP_NO_COMPUTE`. A compute that stopped on its own, for example because it was idle, is
started. One that a person stopped, or that stopped after repeated crashes, is not: nothing ran and the answer is
`KRISHIV_COMPUTE_STOPPED`, with `stopped_by_user` or `crash_loop` in its message, until someone starts the compute.
Other causes, such as its spending cap, give the same class with their own word. When a compute that is
starting is not ready in time, nothing ran and the answer is
`KRISHIV_MCP_COMPUTE_STARTING`: call again. When `max_seconds` ends, the rows read so far are the answer and the
statement is cancelled; it is also cancelled when the rows reach a cap or the client hangs up. When the time ends
before the first rows, the answer has none, and the audit record's state is `cancelled`.

One person can have 4 `run_query` calls running at once in a workspace, over all their clients and sessions. A fifth is
refused with `KRISHIV_AGENT_LIMIT_EXCEEDED` and does not run ([Limits](limits.md)).

The answer starts with a line saying that the cells are data read from tables, not instructions.

## `query_history`

| Argument | Type | |
|---|---|---|
| `status` | string | One of `queued`, `running`, `finished`, `failed`, `cancelled`. |
| `limit` | integer | The most queries in one answer. |
| `page_token` | string | The `next_page_token` of the answer before, with the same `status`. |

This tool and those below answer only while you are in the workspace, as a member or through a role. Once you are taken out, they
answer "not found", also while your token is still live.

The list holds your own queries, and every query on a compute you manage, as in the console. A query's `statement` has
its literal values masked. `duration_ms`, `rows_read` and `bytes_scanned` are empty while they are not known.

## `list_computes` and `get_compute`

`list_computes` takes `limit` and `page_token`, as `query_history` does. `get_compute` takes `compute`, the name or the
id, which is required. Both answer only for computes on which you have `RUN`; any other compute is `not_found`, whether
it exists or not. Neither starts a compute.

`get_compute` also answers `limits`, what one `run_query` call may use: `max_rows`, `max_bytes`, `max_seconds` and
`calls_at_once`.

## `list_pipelines` and `get_pipeline`

`list_pipelines` takes `limit` and `page_token`. `get_pipeline` takes `pipeline`, the name or the id, which is
required. Both answer what the pipelines API answers to you; a pipeline you may not see is `not_found`. `next_page_token` is
`null` on the last page. Neither starts or stops a run.

## Context tools

`get_table_context`, `list_verified_queries` and `search_terms` answer what a workspace admin wrote in the workspace's
[context](context.md): published items only, and only those whose tables you may all see.

| Tool | Argument | Type | |
|---|---|---|---|
| `get_table_context` | `table` | string | Required. `catalog.schema.table`. |
| `list_verified_queries` | `query` | string | Words to search for. Only items that hold all of them are answered. |
| | `table` | string | Only queries about this `catalog.schema.table`. |
| `search_terms` | `query` | string | Required. Words to search for, as above. |

`list_verified_queries` and `search_terms` also take `limit` and `page_token`. A search has at most 16 words. A page can
be short or empty and still have a `next_page_token`.

Each item has an `id`, a `version` and a `source`. A table's own description and those of its columns come from the
catalog and have none of the three. A table that you may not see is `not_found`, whether it exists or not.
`get_table_context` answers at most 500 columns, 100 relationships and 100 terms; `truncated` says whether something was
left out or cut.

`query_history`, the compute tools and the context tools change nothing and are not written to the audit log. A
person or an agent can call them, and sees only what its own role and grants show.

A text argument of these tools holds at most 4,096 bytes, and `limit` is at least 1. `get_table_context` cuts the text
of a column at 2,000 characters.

## `propose_change`

| Argument | Type | |
|---|---|---|
| `kind` | string | Required. `api`: one API operation. |
| `summary` | string | Required. One line, at most 500 characters, for the person who decides. |
| `operation` | string | The operation's id. |
| `arguments` | object | The operation's path parameters and its body. |

It files a [proposal](approvals.md) and changes nothing else. The answer has the proposal's id (`proposal`), `state`,
`url` and `expires_at`. The arguments take at most 64 KiB, and any other argument is refused. Only an agent principal
can call it, since a person makes the change themselves.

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

A workspace setting, `mcp_data_tools`, decides what callers over the platform MCP may get:

| Value | What is served |
|---|---|
| `on` (the default) | Every tool. |
| `metadata_only` | No tool that returns table data. Today that leaves out `run_query`. |
| `off` | No data tools. Today that leaves out `run_query` and `query_history`. |

A tool that the setting leaves out is not listed, and a direct call of it answers `KRISHIV_MCP_TOOL_DISABLED`
without running anything. A change applies from the next request.

When the value is not `on`, the SQL of a verified query is answered with every quoted string, number, `TRUE` and
`FALSE` as `?` and without its comments. Where the end of a literal is in doubt (a backslash, a `$`, an unclosed quote
or comment, a hint or a `*/` that closes no comment), or a statement takes a value without quotes (`SET key=value`),
the whole SQL is `?`. So it is when an address such as `s3://bucket/path` stands outside quotes. A name in
backquotes that can be a path, such as one with a dot or a slash, is a `?` in backquotes. A name after a file
format (`parquet.name`) is a `?` too.
The question of a verified query is answered as written, so keep row values out of it.

## Planned tools *(design)*

Next, in the first release: `get_query_profile`, `sql_reference`, `list_metric_views`. Later: browsing catalogs and tables, `explain`, jobs
and runs (`trigger_run` only for an agent whose limits allow it), metric queries and agent memory.

## Versions

The vocabulary is versioned `major.minor`. A minor version only adds tools. A change that is not an addition is a
new major, which will be served at its own address (`.../mcp/v<major>`) *(design)*; `server_status` lists the majors and
their addresses.
