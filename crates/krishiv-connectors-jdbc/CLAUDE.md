# krishiv-connectors-jdbc

Database readers behind Spark's `format("jdbc")`, Postgres first (L5). Design: `design/0.3.3-postgres-reader.md`,
ADR 0068 (krishiv-internal).

## Layout
- `binary.rs`: the binary forms of `bool`, `numeric`, `uuid`, `jsonb` and `bit(n)` values (design 4.1).
- `column.rs`: the Arrow builder of one column, filled from the `COPY` fields (design 3).
- `connect.rs` (feature `postgres`): dial, TLS, the two checking streams, then the driver, under one time limit; `cancel` sends the cancel request to the address the session has.
- `read.rs` (feature `postgres`): one read on one session: the schema probe, then the `COPY` as batches,
  with a cancel request when it stops early (design 3, 3.1).
- `table.rs` (feature `postgres`): the engine table and its scan; the only module that names engine types.
- `certhash.rs`: the certificate hash SCRAM-SHA-256-PLUS binds to (RFC 5929).
- `clock.rs`: dates and times as Spark reads them through pgjdbc and Java's old calendar (design 4.1).
- `copy.rs`: splits a binary `COPY` stream into rows, with a limit on each row (design 3).
- `signin.rs`: the stream between the socket and the driver that judges the server's sign-in request (design 1.2).
- `dial.rs`: connects, asking the caller's rule about each address right before it is dialled (design 6.5).
- `limits.rs`: bounds the size of each server message and reserves memory for it before the driver buffers it (design 1.2).
- `tls.rs`: the request that asks the server to switch to TLS, and the handshake with each level of certificate check.
- `array.rs`: one array column, the server's binary arrays gathered into nested lists.
- `batch.rs`: rows of a `COPY` gathered into record batches of bounded rows and bytes.
- `sql.rs`: the SQL text of the schema probe and of the `COPY` (design 3, 3.1).
- `types.rs`: which Spark type a built-in scalar Postgres type reads as, and its decoder (design 4.1).
- `url.rs`: a `jdbc:postgresql:` URL and the driver options to connection properties, as pgjdbc (design 4.4).
- `options.rs`: Spark's jdbc options.
- `dialect.rs`: what differs between databases when Spark writes: DDL and insert text, column types, error states.
- `dialect/common.rs`: the column types Spark gives a database that has no own one. `dialect/mysql.rs`, `dialect/sqlserver.rs`, `dialect/oracle.rs`: those databases' types, quoting, DDL and error numbers, per Spark version.
- `dialect/read.rs`: the type Spark reads a column of those three databases as, from what a JDBC driver reports; no reader calls it yet.
- `write/options.rs`: the options only a write reads. `write/modes.rs`: save mode to steps.
- `write/columns.rs`: the column list of a `CREATE TABLE`, and the columns an insert names.
- `write/commit.rs`: whether a failed `COMMIT` is known to have failed.
- `write/connection.rs` (feature `postgres`): connection properties to the server a write dials, and the secret-free name access is granted on.
- `clock/label.rs`: the way back, the text pgjdbc sends for a date or time.
- `write/encode.rs` (feature `driver`): one Arrow value as a parameter of the insert, typed and written as pgjdbc does.
- `write/sink.rs` (feature `driver`): the engine's sink over `write/transaction.rs`, one connection per driver, opened at its first row; a partition commits when its input ends (`combine` starts it, `finalize` waits); a statement whose query is cancelled gets a cancel request. Of the write side only this module and the `server.rs` files name engine types.
- `write/target.rs` (feature `driver`): makes the target table ready before the first row.
- `write/session.rs` (feature `driver`): what a write asks of a signed-in session, whatever the database.
- `write/postgres.rs` (feature `postgres`): a session of PostgreSQL. It drives its connection itself and borrows nothing outside it, so the engine's sink can hold one per driver; dropping it closes the connection. `write/scripted.rs` is the tests' fake server.
- `write/transaction.rs` (feature `driver`): one partition's inserts in one transaction over a session, and its commit, which is sent once. Dropping it closes the connection.
- `write/postgres/wire.rs`, `write/postgres/server.rs`: a parameter's binary form; the server the sink dials.
- `mysql/` (feature `mysql`), `sqlserver/` (feature `sqlserver`): `url.rs` reads the URL and properties as that database's JDBC driver, `session.rs` is its `Session`, `server.rs` what the sink dials. `sqlserver/value.rs`: typed parameters.
- `write/postgres/unnamed.rs`: the transactions of the streaming sink on a PostgreSQL session, through unnamed statements only, so that it works behind PgBouncer.
- `stream/` (feature `postgres`), the streaming sink `format("postgresql")`, design `design/0.4-stream-pg-sink.md`:
  - `sink.rs`: the engine's `StreamSink`; staging in the tasks, one transaction per commit group in the coordinator.
  - `options.rs`: its options. `checks.rs`: what is checked on the target before the first epoch. `types.rs`: which column type takes which field, and the value checks in the task.
  - `mark.rs`: the mark row, who may change it, and what a group does given what it says and which mark its rows were staged for; `claim` judges a row that another query took over, or that is missing, before the start overwrites it (`Refusal::Replaced`; `skip` stores the epoch of the waiting rows with the claim). `group.rs`: a group and its mark in one transaction, which also checks that the mark table is still the one the start checked (object id). `retry.rs`: which failures are tried again, and how an unknown `COMMIT` is settled from the mark.
  - `destination.rs`: the server, table and mark table staged rows are for, in front of each payload; a restart that writes elsewhere is refused while rows wait. Format 1 rows do not name it: they count as staged for elsewhere unless the mark row holds their epoch (`StagedFor::Unsaid`), and then the newer rows of their group are written. Format 3 also names the mark's scope (query id, or `<pipeline>/<table>`) and
    the `Meaning` of the rows (key columns, delete column): another one is refused while the rows would be applied; older rows, which do not
    say it, are refused where a delete column could be meant. An epoch without rows and a closed group are never read.
  - `stage.rs`: the staged files under the checkpoint root. `statement.rs`: the upsert and delete text and parameters. `server.rs`: what the sink dials.
- `write/postgres_golden_tests.rs`: the write against what real Spark ran (`tests/scripts/gen_jdbc_write_postgres_goldens.py`).
- `partition.rs`: Spark's partition `WHERE` clauses (`decimal.rs`: its `BigDecimal` rounding).
- `java.rs`: Java's text parsing rules.
- `tests/mysql_live.rs`: the MySQL write against a real server; ignored without `KRISHIV_TEST_MYSQL_URL`.

## Rules
- The driver answers any sign-in request, so it never reads the server's first message before `signin.rs` passed it.
- Text the caller wrote goes only through the extended protocol, and is parsed alone before the `COPY` that holds it.
- A `COMMIT` whose result is unknown is never retried in a batch write. The streaming sink reads its mark row first: only a group the mark does not hold is applied again.
- The rows of a commit group and its mark change in one transaction, never apart.
- A refusal writes no byte, and no error or log holds the password or the URL's parameters.
- Driver, decoders and SQL text take plain data and Arrow; only `write/sink.rs`, `stream/sink.rs`, `stream/stage.rs` and the `server.rs` files may name engine types.
