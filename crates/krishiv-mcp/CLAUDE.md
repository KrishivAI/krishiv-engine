# krishiv-mcp

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`).  
**Real code arrives:** P2 (stdio), P4 (HTTP).

## Purpose
MCP adapter (stdio read-only first, HTTP + auth later).

## Key files
Paths are relative to this crate.
- `src/server.rs` the rmcp server pinned to the 2026-07-28 revision (`KrishivMcpServer::with_tools(McpConfig)` adds the query tools)
- `src/http/` (feature `http`) the rmcp streamable HTTP service: stateless, JSON answers, one `CallerTools` call per request; tokens, limits and sessions are in `krishiv-server` `src/mcp_http/`
- `src/tools.rs` the twelve read-only tools, caps (rows, bytes, seconds), the scan-estimate gate (`allow_heavy`), one running query and a queue of 4 (`KRISHIV_MCP_QUEUE_FULL` beyond it); every call builds a fresh session over `--data`, leaving out an entry that links outside it or cannot be read (`list_tables` names them); `sql_reference` patterns (`name_matches`); `run_query` takes the call's `_meta` `traceparent`/`baggage` into the query history
- `src/resources.rs` tables and views as resources (`krishiv://tables/<part>/…`, columns only, `x-untrusted` in `_meta`): pure functions around a `list_tables` or `describe_table` answer, shared by both servers
- `src/gate.rs` the read gate: one statement of class `Read` (`KRISHIV_MCP_STATEMENT_NOT_ALLOWED`), `SetupLock` (tables are registered, then only `Select` is allowed through `ReadOnlyPolicy`), root check
- `structuredContent` (`structured_result` in `src/tools.rs`): every tool that runs SQL (`run_query`, `explain*`, `get_query_profile`, `describe_table` as `{schema, sample}`) returns `query_id`, `columns` (name, Spark type), `rows` (cells as the text table prints them, `null` for SQL NULL, a cell over the cap cut with `…` as the text cuts it, same rows as the text), `status` (`complete|truncated|row_cap|time_cap|cancelled`), `rows_shown`, `rows_total`, `total_exact` (false on a stopped read: `rows_total` is then a lower bound), `hash`, `elapsed_ms`, `tables`; `describe_table` is always `{schema, sample}` (`schema` null for a `system` table, `sample` null for 0 rows); errors and the scan-estimate gate answer carry text only
- `src/pipelines.rs` `stream_status` and `mv_status` (`{dataset?, pipeline?}`, design/0.4-mcp-split.md §3): read the `StreamRegistry` handed to `McpConfig::with_runtime` or, per HTTP caller, `Tools::with_streams` (the rows of the one caller given there, no principal in a row, newest 200); no runtime (stdio) answers empty with `status` `no_runtime`; interim against §3 until `system.streams` has a target column: `dataset` is a stream's name or id, no catalog check, and `KRISHIV_MCP_NOT_A_PIPELINE_DATASET` is not raised
- `sample_dataset` (`src/tools.rs`, `{dataset, max_rows?}`, design/0.4-mcp-split.md §3a): `SELECT * FROM <dataset> LIMIT n` through `run`, so every gate of `run_query` holds; the name is parsed and quoted, never pasted. No `allow_heavy`: the platform's tool has the same arguments. A running stream's in-memory sink is not read
- `list_connections` and `test_connection` (`src/tools.rs`): the declared catalogs of `system.catalogs` (not `spark_catalog`); the test is `SHOW NAMESPACES IN` through `run`. No create (it needs an ADR for the stored connection and its secret references), no SDK connectors yet
- `src/tools/write.rs` `run_write`: `INSERT INTO` and CTAS (`gate::check_write`), the plan first, then a single-use token in memory that confirms the same SQL; who may write is the session's policy, not decided here
- `src/progress.rs` `notifications/progress` for `run_query`, `explain_analyze` and `sample_dataset` calls with a `progressToken`: elapsed seconds, at once then at most once a second
- `tests/tools.rs` results, caps, the negative suite, statelessness; `tests/stdio_conformance.rs` protocol handshake; `tests/console_tools.rs` keeps the console's MCP page (`ui/apps/console/src/mcp-tools.json`) in step with the registered tools and the caps (`MAX_RUNNING`, `QUEUE_DEPTH`)
- Metadata tools answer in `structuredContent` too: `list_catalogs` `{catalogs}`, `query_history` `{queries}`, `sql_reference` `{functions}`; `list_tables` and `search_tables` are query results plus `not_served` (`name`, `reason`). `run_query` with `count_total` reads to the end within the time cap and keeps the first and last rows (`render_counted` in krishiv-session).
- Not done (design P2-T095): `krishiv.mcp.serve()` in Python, OTel audit records.

## Invariants
- Read-only by default; no write tools without auth (ADR 0025). `run_write` is HTTP only, off unless `krishiv.mcp.http.writeTools` names it; the read tools never get its sessions.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0025, 0005

## Test
`cargo nextest run -p krishiv-mcp --no-tests=pass` · `cargo clippy -p krishiv-mcp --all-targets -- -D warnings`
