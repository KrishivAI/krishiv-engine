# krishiv-connectors-cdc

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Plan:** P4-T021; designs `../krishiv-internal/design/0.4-postgres-cdc.md`, `0.4-mysql-cdc.md` and
`0.4-sqlserver-cdc.md`.

## Purpose
Change data capture source connectors: PostgreSQL (feature `postgres-cdc`, on by default so that PR CI and coverage run
the tests), MySQL (feature `mysql-cdc`; no first copy yet) and SQL Server (feature `sqlserver-cdc`). `readStream` does
not reach them yet, so no artifact links the crate.

## Layout
- `src/position.rs` (tests in `position_tests.rs`): the position a stream leaves in its target's commits, for every kind
  of source, and what a start makes of the target's history. It knows no table format; `History` reads one.
- `src/spool/`: what every log reader shares; it knows no server. A source gives its rows as `SpoolRows`.
  - `src/spool/lsn.rs`: log positions.
  - `src/spool/rows.rs`: the added columns, a table's two schemas, and how a file's columns fit a query's (`fit`,
    `ColumnMapping`, `complete`).
  - `src/spool/segment.rs`: a segment of the log as Arrow files per table, written once by the log's reader and read by
    the tasks.
  - `src/spool/log.rs`: the segments in memory, what each table still needs of them, and where a table's rows stop.
- `src/postgres/client.rs` (tests in `client_tests.rs`): sign-in, simple queries, the replication stream, over any
  byte stream the caller opened.
- `src/postgres/connector.rs` (tests in `connector_tests.rs`): the SDK `Connector` over one table of an attached slot;
  a batch read is refused.
- `src/postgres/copy.rs` (tests in `copy_tests.rs`): the first copy of a table: adding it to the publication, the
  exported snapshot and its position, and the rows as inserts at that position.
- `src/postgres/reader.rs`: bounds-checked reads and `ProtocolError`.
- `src/postgres/frame.rs`: `CopyData` bodies of the replication stream (data, keepalive, standby status).
- `src/postgres/pgoutput.rs`: `pgoutput` protocol 1 messages.
- `src/postgres/boundary.rs` (tests in `boundary_tests.rs`): the positions a stream may be cut at, and the size limit.
- `src/postgres/slot.rs` (tests in `slot_tests.rs`): the slot record in its state path, the tables that read the slot,
  and the position that may be confirmed.
- `src/postgres/rows.rs` (tests in `rows_tests.rs`): changes to Arrow rows with `_change_type`, `_sequence` and
  `_unchanged`; the supported column types.
- `src/postgres/segment.rs`, `src/postgres/log.rs`: the spool with Postgres's rows and reasons (tests in
  `segment_tests.rs` and `log_tests.rs`).
- `src/postgres/feed.rs` (tests in `feed_tests.rs`): reads the slot for all its tables into segments, with its own
  timer for the status messages; stops reading when the spool is full, but not before the end of an epoch that a table
  replays (its files are deleted only after its commit, so waiting for room would never end).
- `src/postgres/source.rs` (tests in `source_tests.rs`; kills and slow sinks in
  `source_faults_tests.rs`): one `StreamSource` per table over the slot's one reader.
- `src/postgres/server.rs` (tests in `server_tests.rs`): the start checks (server, slot, publication) and the log a slot
  holds back, with its warnings and its present reader. It only reads.
- `src/postgres/create.rs` (tests in `create_tests.rs`): makes the slot and the publication when the caller permits it,
  and checks those that exist; managed and provided publications.
- `src/postgres/leave.rs` (tests in `leave_tests.rs`): takes tables out of the slot's record, then out of a managed
  publication, and reports each step.
- `src/postgres/options.rs` (tests in `options_tests.rs`): the options of a slot and of a table.
- `src/postgres/partitions.rs` (tests in `partitions_tests.rs`): the partitions a table's copy has, and those that were
  attached with rows, detached or dropped since, which the stream does not tell. It only finds them.
- `src/postgres/progress.rs` (tests in `progress_tests.rs`): what each table of the slot is doing, and how far behind.
- `src/mysql/wire.rs`, `src/mysql/bytes.rs`: packets with a limit on their size, and bounds-checked reads.
- `src/mysql/client.rs` (tests in `client_tests.rs`): sign-in, text queries, the binary log stream, over any byte stream
  the caller opened.
- `src/mysql/position.rs`: a place in the log (file number and offset) as one `Lsn`, and the names of the files.
- `src/mysql/event.rs` (tests in `event_tests.rs`): events, their checksums, and what is inside a compressed transaction.
- `src/mysql/statement.rs` (tests in `statement_tests.rs`): what a statement in the log does to the watched tables.
- `src/mysql/columns.rs`, `src/mysql/json.rs`, `src/mysql/rows.rs` (tests in `columns_tests.rs`, `rows_tests.rs`): a
  table map's columns, their values, and changes to Arrow rows.
- `src/mysql/boundary.rs` (tests in `boundary_tests.rs`): the places the log may be cut at; counts the offsets itself.
- `src/mysql/feed.rs` (tests in `feed_tests.rs`): reads the log for all its tables into segments; stops single tables.
- `src/mysql/segment.rs`, `src/mysql/log.rs`: the spool with MySQL's rows and reasons.
- `src/mysql/record.rs` (tests in `record_tests.rs`): the reader's record in its state path: server, tables, files.
- `src/mysql/checks.rs` (tests in `checks_tests.rs`): the start checks, the server's log and its retention. It only
  reads.
- `src/mysql/source.rs` (tests in `source_tests.rs`): one `StreamSource` per table over the server's one reader.
- `src/progress.rs` (tests in `progress_tests.rs`): the progress event of a stream of any source, at most one in 10 s.
  A view only: a start never reads it. Nothing sends it yet.
- `src/sqlserver/mod.rs`: SQL Server's change tables, which its capture job fills and this polls; no spool.
- `src/sqlserver/query.rs`: `Connect` and `Session`: queries over a stream the caller opened, each with a time limit.
- `src/sqlserver/position.rs`: a commit's LSN with the database's recovery fork, as the stream's offset.
- `src/sqlserver/columns.rs`: the supported types, the expression that asks for a column, and its values.
- `src/sqlserver/checks.rs` (tests in `checks_tests.rs`): the start checks, a table's capture instances, and the
  warnings. It only reads.
- `src/sqlserver/ddl.rs`: the columns that `ALTER TABLE` dropped, from the server's DDL history.
- `src/sqlserver/rows.rs` (tests in `rows_tests.rs`): rows of a change table to Arrow rows.
- `src/sqlserver/copy.rs` (tests in `copy_tests.rs`): the first copy of a table, under snapshot isolation.
- `src/sqlserver/feed.rs`: the task that owns the connection of a read and is one batch ahead.
- `src/sqlserver/source.rs` (tests in `source_tests.rs`): one `StreamSource` per table.
- `src/sqlserver/fake.rs`: the tests' server, which answers what a script says. No test has met a real server.
- `tests/golden.rs` over `tests/data/pgoutput-<major>.txt`, written by `tests/data/generate.sh` (needs Docker).
- `tests/live.rs`: the client against a real Postgres (ignored by default, needs Docker).
- `tests/live/faults.rs`: the tables of one slot while a real server is written to: the process is killed, the server
  ends the connection, the server crashes, tables join, stop and are copied again; every row once, and
  nothing confirmed that is not durable. Its soak runs for `KRISHIV_CDC_SOAK_MINUTES`.
- `tests/live/partitions.rs`: which changes of partitions count as missed.
- `tests/live/refused.rs`: a slot lost to a small disk and its new copy; a restored server and a promoted standby.

## Invariants
- Resume from `Commit::end`, never from `Begin::commit` or `Commit::commit`.
- `standby_status(durable)` lets the server drop its log: pass only a position whose commit is durable in every
  attached table. `Slot::advance` is the only place that works it out.
- A target's history decides where a stream goes on, never a hint from outside. A position that cannot be read stops the
  start; passing it over would load rows twice.
- Only `create.rs` makes the pipeline's own slot and publication, and only as `Permission` allows. A provided publication
  is never changed. Only `leave.rs` takes a table out of the managed one, and only after the slot's record is durably
  without it: a table that is attached but not published loses changes unseen. Nothing drops a slot to free the
  server's disk: that loses changes, so it is a warning.
- A change of the slot's tables counts only after its file is written; a damaged newest file is an error, never a
  reason to read the one before.
- `Value::Unchanged` is not NULL, and the non-key values of `OldRow::Key` are not NULL either: both mean "not sent".
- A copy is one commit at the snapshot's position, made after `TableCopy::next` gave `None`. A copy that broke off is
  thrown away and starts again from `Slot::join`; the hold stays, so the log after the new snapshot is there.
- A table changed between the snapshot and the lock is refused (`CopyError::Changed`): the snapshot would show it
  empty, or with columns it no longer has.
- `pg_publication_tables` answers from today's catalog, also inside the snapshot, while `pg_attribute` answers from the
  snapshot. Without its own check, a column dropped in between looks like one that the publication leaves out.
- A row's `commit_lsn` is the transaction's **end**. It is known only at the commit, so spooled rows do not have it and
  `TableSchema::complete` adds it.
- The server never says that a column was renamed. The query compares its columns with those of each file (`rows::fit`):
  a new one ends it and joins the next start; one that is gone, or has another type, stops its table alone. The user's
  `ColumnMapping` says where the values of a gone column are, or that it is NULL. Never fill in NULL without that. A
  column dropped and added again with the same name and type goes unseen.
- A file reaches to the end of its last transaction, not to where the log is by then: else a query that starts again
  with new columns would be given a file with the old ones.
- An error names the table and column, never the value: it is the customer's data.
- Sign-in is SCRAM-SHA-256 only, and `AuthenticationOk` before the server's own proof is refused.
- After a half-read answer, a half-sent message or a stream message that cannot be read, the connection gives
  `ClientError::Broken` for good: reading on would mix answers up or lose a change.
- The crate opens no socket: address checks and TLS are the caller's (ADR 0068).
  SCRAM runs without channel binding, so the caller must refuse a plain or unverified stream.
- Of `postgres-protocol` only SCRAM and the client messages are used. Its `backend::Message` does not know
  `CopyBothResponse` and reserves the length a server claims, so `client.rs` frames messages itself, with a limit.
- A decoder never panics and never allocates for a count the message cannot hold (fuzz targets
  `pgoutput_decode` and, over the whole event loop, `mysql_binlog`).
- Goldens come from a real server, never from memory.
- MySQL: a position is the end of a transaction, never inside one. Past 4 GiB of a file nothing is a boundary until the
  file ends: the server cannot start there.
- MySQL: an event that cannot be read stops the reader, and a statement that is not understood stops every table.
  Neither is ever passed over. The log's statements are customer data: no error, log line or metric has their text.
- MySQL deletes its log by its own clock, whatever Krishiv has read. A purged file is a gap error of its table alone;
  another server, another file of the same name or missing GTID sets stop the reader.
- SQL Server: a unit is the commits in `(from, to]`, read again from the server after a failure. Changes the server has
  deleted are a gap error, never an empty answer.
- SQL Server: `commit_lsn` and `change_lsn` are binary and give the order. `commit_ts` is the server's local time and
  never orders.
- SQL Server: an update's two rows (operations 3 and 4) belong together; one alone is an error.
- SQL Server: an error has the server's error number, never its text, which may hold a row's values. DDL text from the
  history is never shown either.
- SQL Server: nothing on the server is changed. What it lacks is an error or warning with the statement to run.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code. `ProtocolError` is internal to the
  connector; the source maps it to a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0023, 0068

## Test
Live: `KRISHIV_TEST_POSTGRES_MAJOR=17 cargo nextest run -p krishiv-connectors-cdc --all-features --run-ignored only` ·
`cargo nextest run -p krishiv-connectors-cdc --all-features` ·
`cargo clippy -p krishiv-connectors-cdc --all-targets --all-features -- -D warnings`
