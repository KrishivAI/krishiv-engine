---
description: "Run SQL over plain HTTPS and read the result as Arrow or JSON: the statement API on the Spark Connect port, for browsers, scripts and runtimes without gRPC."
---

# The SQL statement API (preview)

`krishiv server` serves a small HTTP API for SQL on the Spark Connect port: submit a statement, wait for it, read its
result as [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) or JSON, cancel it.
It is meant for clients that cannot speak gRPC (a browser, an edge function, a shell script); PySpark, JDBC and ADBC
keep using Spark Connect and Arrow Flight SQL. The surface is `preview`: it may gain fields, never lose them, within
`/api/sql/v1/`. `krishiv.statement.enabled` (default `true`) turns it off.

Every request carries the same bearer token a Spark Connect client sends (`Authorization: Bearer <token>`). A
statement belongs to the caller that submitted it: anyone else, and any id the server does not know, gets the same
`403`.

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
`parameters` (below), `settings` (`spark.sql.session.timeZone`, `spark.sql.ansi.enabled`,
`spark.sql.shuffle.partitions`),
`wait_timeout` (seconds, 0 to 30, default 10), `on_wait_timeout` (`continue` or `cancel`), `disposition` (`kept`
or `stream`) and `format` (`arrow_stream`, the default, or `json`). A statement is one SQL statement or a script.
Each statement runs in a fresh session, so temporary views and variables live only inside one script.

### Parameters

Write values as markers and send them in `parameters`, never spliced into the text. An array fills `?` markers in
order; an object fills `:name` markers (names are letters, digits and underscores; a statement uses one kind). A
value is a JSON string, number, boolean or null, or `{"value": .., "type": ..}` with `type` one of `BOOLEAN`,
`TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)` (a bare `DECIMAL` is `DECIMAL(10,0)`),
`STRING`, `DATE`, `TIMESTAMP` or `TIMESTAMP_NTZ`. A `DATE` or timestamp value is read as the literal `DATE '..'` or
`TIMESTAMP '..'` written in the statement would be: the forms Spark accepts, and for `TIMESTAMP` without an offset
the session time zone (the `spark.sql.session.timeZone` of `settings`, else the server's). Without a type a string is
`STRING`, a boolean `BOOLEAN`, a whole number `INT` when it fits, else `BIGINT`, and a number with a fraction or
exponent `DOUBLE` (send `{"value": "1.5", "type": "DECIMAL(2,1)"}` for Spark's text rule, where `1.5` is a decimal). Values only, not identifiers; at
most 1,024. A marker with no value fails the statement with `UNBOUND_SQL_PARAMETER`; a bad value is a `400`.

```sh
curl -s https://host:15002/api/sql/v1/statements -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"statement": "SELECT :n * 2 AS twice, :d AS day", "format": "json",
       "parameters": {"n": 21, "d": {"value": "2026-12-13", "type": "DATE"}}}'
```

### Retrying a `POST`

Send an `Idempotency-Key` header (1 to 255 printable ASCII characters) and a repeated `POST` with the same key
and the same body (compared as parsed JSON, so spacing and key order do not matter) answers with the first statement,
marked `Idempotent-Replayed: true`, instead of running it again. The replay applies its own `wait_timeout` and
`on_wait_timeout` to that statement, and answers in the first statement's format whatever its `Accept` says. A key belongs to its caller (the same scope that reads and cancels a statement: a caller's read-only and writable tokens, and a front end acting for the same user, share it). The same key with a different body is `422`. A key holds for as long as the
server process lives and at most 24 hours, and the first statement must still be known (statements are forgotten a
day after they finish): a change that must not happen twice is written as a `MERGE` or checked by the caller.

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

```python
import pyarrow as pa
table = pa.ipc.open_stream(open("chunk0.arrows", "rb")).read_all()
```

`Accept: application/json` answers `{"rows": [...]}` for the whole result when it is at most 10,000 rows and 10 MiB.
JSON values: `bigint` and `decimal` as strings, `NaN` and infinities as strings, dates `YYYY-MM-DD`, `timestamp` in
UTC with `Z`, `timestamp_ntz` without an offset, binary as base64, maps as `[[key, value], ...]`, structs as objects.

A result is kept on the server's local disk (`krishiv.statement.resultDir`) for `krishiv.statement.resultTtl` (1 hour)
after the statement finished, and never across a restart; then the statement reads `closed` and its result answers
`410`. All kept results together are limited to `krishiv.statement.maxStoreBytes` (50 GiB); a statement past it fails
with `KRISHIV_STATEMENT_RESULT_TOO_LARGE`: write large results with `INSERT INTO` or an export. One statement's
result, kept or streamed, is limited to `krishiv.statement.maxResultBytes` (10 GiB) with the same error; a streamed
body then ends early and the statement's own record says why.

### Stream instead

With `"disposition": "stream"` and `Accept: application/vnd.apache.arrow.stream`, the `POST` answers with the Arrow
stream itself, batches as they are produced; the statement id is in the `Krishiv-Statement-Id` header and nothing is
kept. A client that disconnects, or reads nothing for `krishiv.statement.streamIdleTimeout` (5 minutes), cancels the
statement.

## Errors

Refusals answer `{"error": {"error_class", "sql_state", "message", "message_parameters", "error_id"}}`:

| Status | Error class | When |
|---|---|---|
| 400 | `KRISHIV_STATEMENT_INVALID_REQUEST` | bad JSON, an unknown field, a value out of range, a chunk out of range |
| 401 | `KRISHIV_STATEMENT_UNAUTHENTICATED` | no token or a token the server does not accept |
| 403 | `KRISHIV_STATEMENT_ACCESS_DENIED` | another caller's statement, or an unknown id |
| 406 | `KRISHIV_STATEMENT_UNSUPPORTED_FORMAT`, `KRISHIV_STATEMENT_RESULT_TOO_LARGE_FOR_JSON` | an `Accept` the API cannot serve; JSON over its limit |
| 409 | `KRISHIV_STATEMENT_NOT_FINISHED` | a result asked before the statement succeeded |
| 410 | `KRISHIV_STATEMENT_EXPIRED` | a result past its age |
| 413 | `KRISHIV_STATEMENT_TOO_LARGE` | statement text over 1 MiB |
| 429 | `KRISHIV_STATEMENT_TOO_MANY` | more than `krishiv.statement.maxActivePerCaller` (20) statements pending or running; `Retry-After` |
| 503 | `KRISHIV_SERVER_DRAINING`, `KRISHIV_STATEMENT_UNAVAILABLE` | the server is shutting down; authentication cannot be checked now |
