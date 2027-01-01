---
description: "Connect JDBC and ADBC clients to the server over Arrow Flight SQL on the Spark Connect port, and the limits that apply."
---

# Arrow Flight SQL

`krishiv server` also serves [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) on the Spark
Connect port (`krishiv.connect.port`, default `15002`): one listener, two protocols. JDBC, ADBC and any other Flight
SQL client can run SQL and receive Arrow batches without a Spark client. The binary must be built with the
`flight-sql` feature; `krishiv.flightSql.enabled` (default `true`) turns it off, and the Flight SQL paths then answer
`UNIMPLEMENTED`.

## Connect

With the Arrow Flight SQL JDBC driver:

```text
jdbc:arrow-flight-sql://host:15002?useEncryption=true&token=<token>
jdbc:arrow-flight-sql://host:15002?useEncryption=true&user=<principal>&password=<token>
```

A bearer `token` and HTTP Basic authentication (`user` and `password`, where the password is a token) both work, with
the same tokens and TLS settings as the rest of the server (see
[Securing a single-node server](../deploy/single-node-server-security.md)). `useEncryption=false` sends the token in plaintext: use it only against a local server you trust. With Basic
authentication, `user` must be the principal the token is configured for; a valid token with another user is
rejected.

From Python with ADBC:

<!-- no-run: needs adbc-driver-flightsql and a running Flight SQL server -->
```python
import adbc_driver_flightsql.dbapi as flight

with flight.connect("grpc://localhost:15002", db_kwargs={
        "username": "<principal>",
        "password": "<token>",
        "adbc.flight.sql.rpc.with_cookie_middleware": "true",  # keep the session cookie
    }) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS one")
        print(cur.fetch_arrow_table())
```

To browse and query from DBeaver or Apache Superset, see [BI and SQL tools](bi-tools.md), which also covers Tableau and Power BI.

A request's `traceparent` header is recorded as `client_trace_id` and `client_span_id` on the queries and updates
it runs. Its `krishiv-operation-tags` header (comma-separated) sets their tags: each tag is a key of `tags` in
`system.queries`, with an empty value. An empty tag is refused with `InvalidArgument`. A query runs at `DoGet` and
takes both headers from that request, so send them on `DoGet` too.
### The DB-API driver `krishiv.dbapi`

For pandas and other code that expects a Python DB-API (PEP 249) driver:

```bash
pip install 'krishiv[dbapi]'
```

<!-- no-run: needs a running Flight SQL server -->
```python
import krishiv.dbapi

with krishiv.dbapi.connect("krishiv://localhost:15002", token="<token>") as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT ? + 1", [41])
        print(cur.fetchall())
```

`krishiv:///` runs the queries inside the Python process, with no server (and no ADBC). `krishivs://` uses TLS.
The path of the URL is the schema; `catalog` is a query parameter. Each statement commits by itself. Parameters
are `?` markers with scalar values. A token is read from `KRISHIV_TOKEN` only with `token_from_env=True`.

One difference between the two forms: a server substitutes `${name}` after it has bound the parameters, so a bound
string that holds `${name}` is changed by a server and kept by `krishiv:///`.

### SQLAlchemy (`krishiv-sqlalchemy`)

For SQLAlchemy, and for pandas `read_sql` and `to_sql`, the `krishiv-sqlalchemy` package adds a dialect on top of
`krishiv.dbapi`. It is Alpha and not on PyPI yet: install it from a checkout.

```bash
pip install ./integrations/krishiv-sqlalchemy
```

<!-- no-run: needs a running Flight SQL server and the krishiv-sqlalchemy package -->
```python
import pandas as pd
import sqlalchemy as sa

engine = sa.create_engine("krishiv://token:<token>@localhost:15002/default")
with engine.connect() as connection:
    print(pd.read_sql(sa.text("SELECT :n + 1 AS answer"), connection, params={"n": 41}))
```

`krishiv:///` runs the engine in the Python process and `krishivs://` uses TLS. Each statement commits by itself, and
tables have no primary keys, foreign keys or indexes. The
[package README](https://github.com/KrishivAI/krishiv-engine/blob/main/integrations/krishiv-sqlalchemy/README.md)
lists the URLs and the other limits.

## What is supported

- **Queries and updates**: statements, prepared statements with bound parameters, and updates (`INSERT`, `UPDATE`,
  `DELETE`, DDL) through the same session machinery as Spark Connect, so the [access policy](../deploy/access-control.md)
  (token roles or an external policy service), resource groups and the query history apply.
- **Metadata**: catalogs, schemas, tables (with schemas on request), table types, primary and foreign keys, SQL info,
  XDBC type info, and session options.
- **Sessions**: a call with no session gets a short-lived one (`krishiv.flightSql.provisionalTtl`); a client that
  keeps its session cookie keeps its session settings. The ADBC driver does not keep cookies unless its cookie
  middleware option is on (as in the example below), so session settings changed by one statement do not reach the next one without it.

## Bulk ingestion

ADBC's `adbc_ingest` (Flight SQL `CommandStatementIngest`) loads Arrow data into a table:

<!-- no-run: continues the cursor of block 1 -->
```python
cur.adbc_ingest("events", arrow_table, mode="create")  # or "append", "replace", "create_append"
cur.adbc_ingest("scratch", arrow_table, temporary=True)  # a table of this session
```

- The server copies the whole stream to its spill directory before it writes, so a load larger than memory works and
  a stream that fails writes nothing. The spill disk must hold the rows, within `krishiv.spill.maxBytes`, which is shared by the whole server: a temporary table keeps its share of that cap until its session ends or expires.
- A permanent table is written as `DataFrame.write.saveAsTable` (create and replace) or `writeTo(t).append()` writes
  it, with the same access checks. `append` matches columns by name; `replace` gives the table the stream's columns
  and the default table format.
- A temporary table lives on the server's disk until the session ends; keep the session cookie to read it.
- Transactions and driver-specific ingest options are refused.
- The ADBC driver refuses to send a batch over its message limit (16 MiB by default): pass a large table as
  `table.to_reader(max_chunksize=...)`.

## Push streams

A producer that sends rows all the time (a queue consumer, a change feed) keeps one `DoPut` call open instead of one
load per batch. The server appends the rows to a Delta or Iceberg table that exists, and writes the producer's
offset in the same table commit. A producer that starts again learns that offset and goes on after it, so no row is
written twice. Python and Rust have a client that opens the stream again and resends by itself:
[Push rows into a table](push-ingest.md). Any other client uses Arrow Flight and the messages of
[`krishiv.ingest.v1`](https://github.com/KrishivAI/krishiv-engine/blob/main/proto/krishiv/ingest/v1/ingest.proto):

1. Send the Arrow schema with an `OpenStream` command: the table, a stream id and `START_NEW` (the stream may be new)
   or `START_RESUME` (the table must hold an offset of it).
2. The server answers `Opened` with the last offset the table holds. Continue after it.
3. Send record batches. The `app_metadata` of each is a `BatchOffsets`: `last` is the offset of its last row, `prev`
   the `last` of the batch before. A batch the table already held is dropped; a gap or an overlap is
   `KRISHIV_INGEST_OFFSET`.
4. The server answers `Committed` after every table commit. Rows after that offset are not in the table yet: keep them.
5. Close the sending side to commit the rest and end the call.

After any error, open the stream again and go on after `Opened.committed`.

| Limit | Value |
|---|---|
| Wait before a commit | 5 s, or the command's `linger_ms` (at least 1,000) |
| Size that commits without waiting | 128 MiB |
| Rows held for one commit | 256 MiB; one larger batch is a commit of its own |
| Open streams | 16 in a session, 256 in the server (`KRISHIV_INGEST_LIMIT`) |
| Time without a batch | 10 minutes (`KRISHIV_INGEST_IDLE`) |
| Stream ids in an Iceberg table | 1,000 |

- Every commit adds a table version and at least one file. Use a longer wait where the rows are not needed at once.
- Streams that are open on one table at the same time, on one server, can share a commit when they have the same user,
  session settings and Arrow schema and wait at the same moment, so ten such producers need not add ten versions.
- One producer at a time uses a stream id. On the same server a newer call ends the older one at once with
  `KRISHIV_INGEST_FENCED`; across servers a commit fails with it when the table's offset is no longer the one its
  stream knows.
- `system.ingest_streams` lists the open and recent streams with their offsets, rows and errors. A message the server
  cannot take, such as a second schema, is `KRISHIV_INGEST_INVALID_MESSAGE` there; a connection that broke is
  `KRISHIV_INGEST_CONNECTION_LOST`. Names and messages are cut at 2 KiB.
- A server that drains commits the group it holds and takes no new stream or group (`KRISHIV_SERVER_DRAINING`).
- A batch without rows moves the offset on, but it is committed and answered only with the next rows.
- A server that shuts down commits and answers the rows it has read, then ends the call with
  `KRISHIV_SERVER_DRAINING` (gRPC `FAILED_PRECONDITION`).
- The call needs the same access as an `INSERT`; a read-only session is refused.

## Subscribe to a table's changes

A client can follow the changes of a Delta table over plain Arrow Flight. The Flight SQL drivers (ADBC, JDBC) have no
call for this: use `DoExchange` from an Arrow Flight client. The first message carries a `FlightDescriptor` whose
command is a protobuf `Any` with the type URL `type.googleapis.com/krishiv.subscribe.v1.Subscribe`:

```protobuf
message Subscribe {
  string relation = 1;              // [catalog.][schema.]name or delta.`path`
  string since = 2;                 // "full" or empty, "latest", or a position token
  optional uint64 retention_ms = 3; // default: krishiv.subscribe.retention (1d)
}
message ChangeMetadata {            // the app_metadata of each data message
  string position = 1;
  bool last_in_commit = 2;
}
```

- `full` (the default) sends the current rows as inserts and then each later commit; `latest` sends only later commits.
- Rows have the columns of the change data feed, so the table needs `delta.enableChangeDataFeed`.
- To resume, pass as `since` a position from a message whose `last_in_commit` is true. Positions are kept by the
  client, and delivery is at least once: the commit after the position can arrive again.
- The response header `x-krishiv-subscribe-position` is the position the subscription starts after. A `full`
  subscription has none; its position arrives with the last of the current rows.
- The stream stays open and the server looks for new commits every 500 ms. A schema change sends a new schema message.
- The stream ends with an error when the session is closed, the token expires, the server drains, `SELECT` is revoked,
  or the position can no longer be served (`KRISHIV_SUBSCRIPTION_EXPIRED`: subscribe again without a position, so
  `full` sends the current rows and then each later commit; a separate read followed by `latest` can miss changes).
- A table with a row filter or a column mask is refused.

## Not supported yet

| What a client does | What happens | Use instead |
|---|---|---|
| JDBC `executeUpdate` or ADBC `execute_update` of an `INSERT` into a Delta or Iceberg table | the rows are written, but the update count is `0` | count the rows of the source query (a separate read) |
| Reading a year-month interval result with pyarrow | pyarrow raises `KeyError: 21`: it has no type for it | cast the column to `STRING` in the query |
| Any other Flight SQL command or action, such as transactions or Substrait plans | refused with `UNIMPLEMENTED` | send SQL text |

The update count (JDBC `executeUpdate`, ADBC `execute_update`) is:

- the statement's `num_affected_rows` result, where it has one and it is not negative (`UPDATE`, `DELETE`, `MERGE`
  on a Delta table; a Delta `DELETE` that drops whole files reports `-1` there, so its count is `0`);
- else the rows that an `INSERT` or a `CREATE TABLE AS SELECT` wrote to a file-format table (a multi-table `INSERT`
  sums its clauses; writes to Delta and Iceberg tables are not counted here);
- else `0` (DDL, `SET`).

A prepared update sums the counts of its bound rows. The rows written are read from the `system.queries` history,
which drops a principal's oldest finished rows past any of three bounds: `krishiv.system.queries.capacity` rows in all
(default 10,000), 1,000 finished rows per principal, and 64 MiB of rows. The principal's other queries running at the
same time take room too. A multi-table `INSERT` whose clauses go past a bound counts too few, because the history has
dropped its first clauses' rows.

Temporary views are listed under the empty catalog: local ones in the empty schema, global ones in
`global_temp`, so `adbc_get_objects` and JDBC's `getTables` both find them. The ADBC and JDBC behaviour above was
observed with the ADBC Flight SQL driver and the Arrow Flight SQL JDBC driver 19.0.0.

## Limits

These keep one client from holding the server's memory. Every one is a startup setting; a request over a limit is
refused with a Flight status that names the setting. At a handle limit, a new handle can instead succeed by evicting an
idle statement ticket, and the evicted ticket can then no longer be fetched.

| Setting | Default | Limits |
|---|---|---|
| `krishiv.flightSql.maxStatementBytes` | `1MB` | the SQL text of one statement |
| `krishiv.flightSql.maxHandlesPerSession` | `64` | statement and prepared-statement handles of a session |
| `krishiv.flightSql.maxHandlesPerPrincipal` | `1024` | handles of one principal |
| `krishiv.flightSql.maxHandleBytesPerPrincipal` | `64MB` | bytes those handles hold |
| `krishiv.flightSql.handleTtl` | `10min` | how long an unused handle lives |
| `krishiv.flightSql.fetchIdleTimeout` | `5min` | how long a result stream waits for its client |
| `krishiv.flightSql.maxBatchRows` | `10000` | parameter rows of one prepared update |
| `krishiv.flightSql.maxCommandResultBytes` | `16MB` | the result of a command (a statement that is not a query) |
| `krishiv.flightSql.maxSchemaTables` | `1000` | tables a `GetTables` with schemas returns |
| `krishiv.flightSql.metadataTimeout` | `1min` | one metadata listing |

The full list is in the [configuration reference](../reference/config/index.md).
