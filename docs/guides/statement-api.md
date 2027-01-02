---
description: "Run SQL over plain HTTPS and read the result as Arrow or JSON: the statement API on the Spark Connect port, for browsers, scripts and runtimes without gRPC."
---

# The SQL statement API (preview)

`krishiv server` serves a small HTTP API for SQL on the Spark Connect port: submit a statement, wait for it, read its
result as [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) or JSON, cancel it.
It is meant for clients that cannot speak gRPC (a browser, an edge function, a shell script); PySpark, JDBC and ADBC
keep using Spark Connect and Arrow Flight SQL. The surface is `preview`: it may gain fields, never lose them, within
`/api/sql/v1/`. `krishiv.statement.enabled` (default `true`) turns it off. The port speaks HTTP/1.1 as well as HTTP/2
(over TLS, ALPN offers `h2` first), so `curl`, a browser and a runtime's `fetch` reach it; the admin port never serves it.

Every request carries the same bearer token a Spark Connect client sends (`Authorization: Bearer <token>`). A
statement belongs to the caller that submitted it: anyone else, and any id the server does not know, gets the same
`403`. Acting as another user (`x-krishiv-act-as-*`) is refused on this API (`403`). `x-krishiv-read-only: true` runs
the statement in a read-only session, and the answer carries `x-krishiv-read-only: applied`, as on Spark Connect.

## Run a statement

```sh
curl -s https://host:15002/api/sql/v1/statements \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"statement": "SELECT id, id * 2 AS twice FROM range(3)", "format": "json"}'
```

```json
{"statement_id": "4f0c…", "state": "succeeded",
 "created_at": "2026-12-13T10:00:00.120Z", "finished_at": "2026-12-13T10:00:00.180Z",
 "expires_at": "2026-12-13T11:00:00.180Z", "error": null,
 "manifest": {"format": "json", "total_rows": 3, "total_bytes": 776, "truncated": false,
   "schema": {"fields": [{"name": "id", "type": "bigint", "nullable": false},
                         {"name": "twice", "type": "bigint", "nullable": false}]},
   "chunks": [{"index": 0, "row_offset": 0, "rows": 3, "bytes": 776}]},
 "result": {"rows": [["0", "0"], ["1", "2"], ["2", "4"]]}}
```

Body fields (only `statement` is required): `catalog`, `schema`, `tags` (as Spark Connect operation tags),
`parameters` (below), `settings` (`spark.sql.session.timeZone`, `spark.sql.ansi.enabled`, `spark.sql.shuffle.partitions`),
`wait_timeout` (seconds, 0 to 30, default 10), `on_wait_timeout` (`continue` or `cancel`), `disposition` (`kept`
or `stream`) and `format` (`arrow_stream`, the default, or `json`). A statement is one SQL statement or a script.
Each statement runs in a fresh session, so temporary views and variables live only inside one script, unless the
request names a kept session.

The statement object's `statement_kind` is `relation` (a query, whose rows are the result), `command`, or `null`
while the server does not know it yet.

### Keep a session between statements

A notebook sends `session_id`, a UUID it makes, and the statements that name it share one session: temporary views,
variables and `SET` values stay. The answers carry `session_id` and `server_side_session_id`; a streamed answer
carries the latter in the `Krishiv-Server-Side-Session-Id` header. Send both ids with every later statement:

```json
{"statement": "SELECT count(*) FROM v",
 "session_id": "5f0b0f3e-6c1a-4d55-9d1e-2b7a3b0c9a11",
 "server_side_session_id": "<from the first answer>"}
```

A request with `server_side_session_id` never creates a session, so a lost session is never silently replaced by
an empty one: `409` `INVALID_HANDLE.SESSION_CHANGED` when the server has another session under the id, or none (it
restarted), and `410` `INVALID_HANDLE.SESSION_CLOSED` when it was released. Send `catalog`, `schema` and `settings`
as statements in a kept session (`USE`, `SET`); as fields they are a `400`. Cancelling a statement leaves the
session and its other statements running.

In a read-only or no-paths session a kept session also runs `CREATE [OR REPLACE] TEMPORARY VIEW ... AS SELECT` (at
most 100 views at once), `DROP VIEW` of such a view (`v` or `session.v`), and `SET` and `RESET` of `spark.sql.shuffle.partitions`. Every
other setting, global temporary views and temporary views over files stay refused, and so do these statements without
a `session_id`, inside a script or `EXECUTE IMMEDIATE`, or sent over Spark Connect to the same session. A view keeps
its query, not its rows: each read checks your rights, row filters and masks again.

A kept session ends when it is idle longer than the server's session timeout, or when you release it (`204`):

```sh
curl -s -X DELETE "https://host:15002/api/sql/v1/sessions/$SESSION_ID" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"server_side_session_id\": \"$SERVER_SIDE_ID\"}"
```

The statement's query has the same id in `system.queries`, written as a UUID: statement `00112233445566778899aabbccddeeff`
is `query_id` `00112233-4455-6677-8899-aabbccddeeff`.

### Parameters

Write values as markers and send them in `parameters`, never spliced into the text. An array fills `?` markers in
order; an object fills `:name` markers (names are letters, digits and underscores; a statement uses one kind). A
value is a JSON string, number, boolean or null, or `{"value": .., "type": ..}` with `type` one of `BOOLEAN`,
`TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`, `STRING`, `DATE` (`YYYY-MM-DD`),
`TIMESTAMP` (`YYYY-MM-DD HH:MM:SS[.ffffff]`, optional `Z` or `+HH:MM`, else UTC) or `TIMESTAMP_NTZ`. Without a
type a number is `INT` when it fits, else `BIGINT`, and a fraction is `DOUBLE`. Values only, not identifiers; at
most 1,024. A marker with no value fails the statement with `UNBOUND_SQL_PARAMETER`; a bad value is a `400`.

```sh
curl -s https://host:15002/api/sql/v1/statements -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"statement": "SELECT :n * 2 AS twice, :d AS day", "format": "json",
       "parameters": {"n": 21, "d": {"value": "2026-12-13", "type": "DATE"}}}'
```

### Retrying a `POST`

Send an `Idempotency-Key` header (1 to 255 printable ASCII characters) and a repeated `POST` with the same key
and the same body answers with the first statement, marked `Idempotent-Replayed: true`, instead of running it
again. A key belongs to its caller. The same key with a different body is `422`. A key holds for as long as the
server process lives and at most 24 hours, and a caller keeps at most 100,000 keys (past that a `POST` with a
new key is `429` `KRISHIV_STATEMENT_TOO_MANY_KEYS`; one without a key is still admitted). When the first statement
finished and is no longer kept (a day after it finished, or its result is gone), the same key is `410`
`KRISHIV_STATEMENT_KEY_ALREADY_RUN` and nothing runs: send a new key only if running it twice is safe, and write a
change that must not happen twice as a `MERGE` or check it yourself.

The `POST` answers when the statement finished or the wait ran out. States: `pending`, `running`, `succeeded`,
`failed`, `cancelled`, `closed` (the result is gone). A statement that fails is `200` with `state: failed` and an
`error` carrying the same error class and SQLSTATE any Krishiv client sees.

```sh
curl -s "https://host:15002/api/sql/v1/statements/$ID?wait_timeout=30" -H "Authorization: Bearer $TOKEN"
curl -s -X POST "https://host:15002/api/sql/v1/statements/$ID/cancel" -H "Authorization: Bearer $TOKEN"
```

## Read the result

A kept result is cut into chunks of about 16 MiB (`krishiv.statement.chunkBytes`); each is a complete Arrow IPC
stream, read again and in any order while the result is kept:

```sh
curl -s "https://host:15002/api/sql/v1/statements/$ID/result?chunk=0" \
  -H "Authorization: Bearer $TOKEN" -H 'Accept: application/vnd.apache.arrow.stream' -o chunk0.arrows
```

<!-- no-run: needs chunk0.arrows written by a Statement API download -->
```python
import pyarrow as pa
table = pa.ipc.open_stream(open("chunk0.arrows", "rb")).read_all()
```

`Accept: application/json` answers `{"rows": [...]}` for the whole result when it is at most 10,000 rows and 10 MiB.
JSON values: `bigint` and `decimal` as strings, `NaN` and infinities as strings, dates `YYYY-MM-DD`, `timestamp` in
UTC with `Z`, `timestamp_ntz` without an offset, binary as base64, maps as `[[key, value], ...]`, structs as objects.

A result is kept on the server's local disk (`krishiv.statement.resultDir`) for `krishiv.statement.resultTtl` (1 hour)
after the statement finished, and by default not across a restart (a stopping server cancels what still runs and removes every
local result; unset, the directory is `statement-results-<port>` inside `krishiv.spill.dir`); then the statement reads `closed` and its result answers
`410`. All kept results together are limited to `krishiv.statement.maxStoreBytes` (50 GiB); a statement past it fails
with `KRISHIV_STATEMENT_RESULT_TOO_LARGE`: write large results with `INSERT INTO` or an export. One statement's
result, kept or streamed, is limited to `krishiv.statement.maxResultBytes` (10 GiB) with the same error; a streamed
body then ends early and the statement's own record says why.

To read a result after a restart, set `krishiv.statement.resultUrl` to an object-store prefix (`s3://bucket/results`,
`gs://` or `abfss://`, with the server's own `fs.*` settings). A succeeded kept result is then also uploaded, and the
same caller with the same role can read it by its id until `resultTtl`, while the access policy's version is unchanged
(an external policy that reports no version of its own keeps results on local disk only). Running, failed and
cancelled statements and idempotency keys are not kept. A failed upload fails the statement. Expired results are
removed by the server; set a lifecycle rule on the bucket as a backstop.

### Stream instead

With `"disposition": "stream"` and `Accept: application/vnd.apache.arrow.stream`, the `POST` answers with the Arrow
stream itself, batches as they are produced; the statement id is in the `Krishiv-Statement-Id` header and nothing is
kept. A client that disconnects, or reads nothing for `krishiv.statement.streamIdleTimeout` (5 minutes), cancels the
statement. A stream cut by a failure after its first bytes ends in a body error (the HTTP status was already sent):
a complete stream ends with Arrow's end-of-stream marker, so a reader that did not see it must treat the result as
incomplete.

## Browser and host checks

A `POST` must send `Content-Type: application/json`; any other type is `415`, so a web page cannot submit
a statement with a cross-origin form. When the server is bound to a loopback address, a request whose `Host`
is not `localhost`, `127.0.0.1` or `[::1]` is `421` (DNS rebinding); list the names clients use in
`krishiv.server.allowedHosts`. A server bound to another address does not make the `Host` check.

## Errors

Refusals answer `{"error": {"error_class", "sql_state", "message", "message_parameters", "error_id"}}`:

| Status | Error class | When |
|---|---|---|
| 400 | `KRISHIV_STATEMENT_INVALID_REQUEST` | bad JSON, an unknown field, a value out of range, a chunk out of range, an `x-krishiv-read-only` other than `true` |
| 401 | `KRISHIV_STATEMENT_UNAUTHENTICATED` | no token or a token the server does not accept (`WWW-Authenticate: Bearer`) |
| 403 | `KRISHIV_STATEMENT_ACCESS_DENIED` | another caller's statement, or an unknown id |
| 403 | `KRISHIV_INSUFFICIENT_PERMISSIONS`, `KRISHIV_AUTH_IMPERSONATION_DENIED` | a caller with no role; an act-as header |
| 404 | `KRISHIV_STATEMENT_INVALID_REQUEST` | a path under `/api/sql/v1/` that is no resource |
| 405 | `KRISHIV_STATEMENT_INVALID_REQUEST` | a method a resource does not take |
| 406 | `KRISHIV_STATEMENT_UNSUPPORTED_FORMAT`, `KRISHIV_STATEMENT_RESULT_TOO_LARGE_FOR_JSON` | an `Accept` the API cannot serve; JSON over its limit |
| 409 | `KRISHIV_STATEMENT_NOT_FINISHED` | a result asked before the statement succeeded |
| 409 | `INVALID_HANDLE.SESSION_CHANGED` | `server_side_session_id` is not that of the session the server has, or it has none (also on `DELETE`) |
| 410 | `INVALID_HANDLE.SESSION_CLOSED` | the kept session was released |
| 410 | `KRISHIV_STATEMENT_EXPIRED`, `KRISHIV_STATEMENT_KEY_ALREADY_RUN` | a result past its age; an `Idempotency-Key` whose statement ran and is no longer kept |
| 422 | `KRISHIV_STATEMENT_INVALID_REQUEST` | an `Idempotency-Key` reused with a different body |
| 413 | `KRISHIV_STATEMENT_TOO_LARGE` | statement text over 1 MiB |
| 429 | `KRISHIV_STATEMENT_TOO_MANY` | more than `krishiv.statement.maxActivePerCaller` (20) statements pending or running; `Retry-After` |
| 429 | `KRISHIV_STATEMENT_TOO_MANY_KEYS` | a caller holds 100,000 `Idempotency-Key`s; `Retry-After` |
| 429 | `KRISHIV_SESSION_LIMIT` | the server's Spark Connect session limits (`krishiv.connect.maxSessions`, `maxSessionsPerPrincipal`) are reached: each statement without a kept session opens one |
| 503 | `KRISHIV_SERVER_DRAINING`, `KRISHIV_STATEMENT_UNAVAILABLE` | the server is shutting down; authentication cannot be checked now |
