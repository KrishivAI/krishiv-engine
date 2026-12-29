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
- `write/options.rs`: the options only a write reads. `write/modes.rs`: save mode to steps.
- `write/columns.rs`: the column list of a `CREATE TABLE`, and the columns an insert names.
- `write/commit.rs`: whether a failed `COMMIT` is known to have failed.
- `write/connection.rs` (feature `postgres`): connection properties to the server a write dials, and the secret-free name access is granted on.
- `clock/label.rs`: the way back, the text pgjdbc sends for a date or time.
- `write/encode.rs` (feature `postgres`): one Arrow value as a parameter of the insert, typed and written as pgjdbc does.
- `write/sink.rs` (feature `postgres`): the engine's sink over `write/partition.rs`, one connection per driver, opened at its first row; a partition commits when its input ends (`combine` starts it, `finalize` waits); a statement whose query is cancelled gets a cancel request. The write side's one module that names engine types.
- `write/target.rs` (feature `postgres`): makes the target table ready before the first row.
- `write/partition.rs` (feature `postgres`): a transaction with its session, driving the connection itself and borrowing nothing, so the engine's sink can hold one per driver; dropping it closes the connection. `write/scripted.rs` is the tests' fake server.
- `write/postgres_golden_tests.rs`: the write against what real Spark ran (`tests/scripts/gen_jdbc_write_postgres_goldens.py`).
- `write/transaction.rs` (feature `postgres`): one partition's inserts in one transaction, and its commit, which is sent once. The caller polls the connection, rolls back and closes.
- `partition.rs`: Spark's partition `WHERE` clauses (`decimal.rs`: its `BigDecimal` rounding).
- `java.rs`: Java's text parsing rules.

## Rules
- The driver answers any sign-in request, so it never reads the server's first message before `signin.rs` passed it.
- Text the caller wrote goes only through the extended protocol, and is parsed alone before the `COPY` that holds it.
- A `COMMIT` whose result is unknown is never retried.
- A refusal writes no byte, and no error or log holds the password or the URL's parameters.
- Driver, decoders and SQL text take plain data and Arrow; only one module may name engine types.
