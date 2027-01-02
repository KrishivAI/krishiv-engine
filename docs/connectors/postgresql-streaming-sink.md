---
description: "The streaming sink that upserts into a PostgreSQL table, each commit exactly once: options, key rules, column types, the mark table and its rights, and what happens after a restart."
---

# PostgreSQL streaming sink

**Source: no. Sink: yes. Streaming.** It needs a build with the features `jdbc` and `streaming`. The published Python wheels, binaries and Docker
images do not have `jdbc` yet: there, `writeStream.format("postgresql")` is refused with a message that names the feature.
For batch writes see [JDBC](jdbc.md).

The sink writes the rows of a streaming query to an existing PostgreSQL table, either inserting every row or, with a key, updating the row that has
the same key. Spark has no such sink. `writeStream.format("jdbc")` fails, as in Spark.

## Example

<!-- no-run: needs a PostgreSQL server and a build with the feature `jdbc` -->
```python
query = (
    events.select("id", "status", "changed_at")
    .writeStream.format("postgresql")
    .option("url", "jdbc:postgresql://db.example.com:5432/app")
    .option("user", "writer")
    .option("password", password)
    .option("dbtable", "public.orders")
    .option("upsertKey", "id")
    .option("allowUnprovenKey", "true")  # this query does not prove that `id` is unique
    .option("checkpointLocation", "s3://bucket/checkpoints/orders")
    .start()
)
```

The Rust `DataFrame::write_stream` takes the same format and options. `checkpointLocation` is required: a restart with the same folder goes on
where the query stopped.

## How a commit works

1. Each task writes its rows to files under the query's checkpoint, not to the database.
2. When the checkpoint is durable, the coordinator applies all of its rows in **one transaction**. The same transaction updates one row of a
   *mark table*, which says up to where this query has committed.
3. After a restart, or a `COMMIT` that got no answer, the sink reads that row first. Rows that the mark covers are not applied again.

So each commit is in the table exactly once, and readers see all of it or none. A checkpoint without rows opens no connection.

- The sink needs no prepared transactions and keeps no state in the database session.
- A large first commit is one long transaction. It holds its row locks, and holds back vacuum, until it ends.
- The mark row also keeps two runs of one query apart: the older run fails because another run commits to the table, or with
  `CONCURRENT_STREAM_LOG_UPDATE` when it meets the newer run in the checkpoint first, and commits nothing more. If the older run was still
  writing its checkpoint when the newer one started, the newer one can stop with `CONCURRENT_STREAM_LOG_UPDATE` too. Start it again; no row is
  lost or stored twice.
- Two deployments with *different* checkpoint folders, as after a full refresh, are kept apart only if both set the same
  `krishiv.stream.writerScope`, and the newer one a higher `krishiv.stream.writerToken`. The older one then ends with
  `STREAM_FAILED`, which names both tokens. With a scope the mark row belongs to the scope and the target table, so several queries of one scope can write
  different tables. Two queries of one scope that write one table replace each other.
- A newer deployment takes over the mark row, and with it goes the record of what the older one committed. If the older one is started
  again with a higher token while its checkpoint holds rows that may not be committed yet, it does not start:
  `KRISHIV_STREAM_COMMIT_MARK_REPLACED`. It writes nothing and the newer one goes on. Look in the table for the rows, then start it with
  `onLostCommitMark=skip` or `commit`.
- Setting, changing or removing the scope of a query, or renaming the target of a query with a scope, starts a new mark row. Stop the query when it has
  nothing left to commit before you do that.

## Options

Names are case-insensitive. An option that is not in this table is refused; connection properties go in the URL.

| Option | Default | Meaning |
|---|---|---|
| `url` | required | `jdbc:postgresql://host:port/db`, with the connection properties of the [JDBC writer](jdbc.md). |
| `dbtable` | required | The target table. It must exist. |
| `user`, `password` | none | Sign-in. Errors and logs never show the password. |
| `upsertKey` | none | Columns, separated by commas, that identify a row. Without it every row is inserted. |
| `allowUnprovenKey` | `false` | Write even if the query does not prove its rows unique by `upsertKey`. |
| `deleteColumn` | none | A boolean column of the query. A row where it is true deletes the row with its key. The column itself is not written. Needs `upsertKey`. |
| `markTable` | `krishiv_sink_marks` in the target's schema | The mark table. |
| `onLostCommitMark` | `fail` | What to do when the mark row is gone, older than the checkpoint or taken over by another query of the scope, or when a restart finds another server, table or mark table (also one dropped and created again under its name): `fail`, `skip` (leave the commit out, also when its rows may be new) or `commit` (apply it again; needs `upsertKey`). |
| `delivery` | `exactly_once` | The only value that starts. `idempotent` and `at_least_once` are reserved names and are refused. |
| `batchsize` | `1000` | The most rows in one statement. |
| `maxRetries` | `5` | How often a commit is tried again after a failure that can pass. |
| `retryBackoff` | `200 ms` | The wait before the first retry; it doubles up to 30 seconds. Units `ms`, `s`, `min`; a bare number is milliseconds. |
| `flushInterval` | `100 ms` | Reserved for the other delivery modes. |

`checkpointLocation` and `queryName` are accepted as for every streaming sink.

| Output mode | Without `upsertKey` | With `upsertKey` |
|---|---|---|
| `append` | inserts | upserts |
| `update` | refused | upserts |
| `complete` | refused | refused |

## The key

`upsertKey` needs all of these, checked before the first row:

- **A unique index on exactly these columns** in the target. A partial, deferrable, invalid or expression index does not count.
  Without such an index the start fails with
  `KRISHIV_STREAM_SINK_KEY_NOT_UNIQUE` and the statement that creates one. A deferrable constraint on the same columns is refused even beside a usable index.
- **A key that holds no NULL, or an index that compares NULLs.** The columns must be `NOT NULL`, or the index `NULLS NOT DISTINCT` (PostgreSQL 15 and later).
  Otherwise the start fails with a JDBC error that holds the `CREATE UNIQUE INDEX ... NULLS NOT DISTINCT` statement.
- **A query that is unique by the key**, such as an aggregation grouped by it. In `update` mode the key must be exactly
  such a set, for example all the grouping columns and no others: with a wider key, a changed row would be a new row of the target and the old one would stay. Otherwise: `KRISHIV_STREAM_SINK_KEY_UNPROVEN`. With
  `allowUnprovenKey` the query starts, and when two tasks write the same key in one commit, **which of the two rows stays is not defined**.
  Streaming queries cannot aggregate yet, and no other query proves a key, so for now every `upsertKey` needs `allowUnprovenKey`.

A column type that could turn two keys into one is refused for a key, for example a `numeric` with a smaller scale than the query's column.
A `string` key on a `uuid`, `char(n)` or `varchar(n)` column is accepted, although the server takes some different texts for one value there
(the case of a UUID, trailing spaces). The query's uniqueness does not cover that; make such keys canonical in the query.

## Column types

Columns are matched by name. The sink never changes the table, and refuses to start when a column does not fit; cast it in the query.

| Query column | PostgreSQL column |
|---|---|
| `boolean` | `boolean` |
| `tinyint`, `smallint`, `int`, `bigint` | `smallint`, `integer`, `bigint`, `numeric` |
| `tinyint`, `smallint` | also `real`, `double precision` |
| `int` | also `double precision` |
| `float` | `real`, `double precision` |
| `double` | `double precision` |
| `decimal` | `numeric` |
| `string`, `char`, `varchar` | `text`, `varchar`, `char` |
| `string` | also `uuid` |
| `binary` | `bytea` |
| `date` | `date` |
| `timestamp`, `timestamp_ntz` | `timestamptz`, `timestamp` |
| `array` of the types above, except `binary` | the array of the matching type |

A value that does not fit its column (a number out of range, a text that is too long or holds a NUL character, a text that is no UUID, a null in a
`NOT NULL` column) fails the query in the task, before the database sees it.

The start also refuses: a view or foreign table (a partitioned table is fine), a query column that the table does not have, a `NOT NULL` column without a
default that the query does not write, and a column that the server computes.

## Rights and the mark table

On a server with an access policy, the caller needs `MODIFY` and `CREATE` on the path `postgresql://host:port/database`. They are asked for before
the database is dialled, and again while the query runs. On the checkpoint folder the caller needs `SELECT`, `MODIFY` and `CREATE`: rows that are not
yet committed lie there, and a restart writes them into the table it names. The address must also be allowed by the egress policy.

The user needs `INSERT` on the target; with `upsertKey` also `SELECT` on every written column and `UPDATE` on those outside the key, and with `deleteColumn` also `DELETE`.
On the mark table the user needs `SELECT`, `INSERT` and `UPDATE`. It must be an ordinary, logged table with only the sink's columns. The sink creates the mark table at its
first start if it may. If it may not, it fails with `KRISHIV_STREAM_SINK_MARK_TABLE`, and the error holds the `CREATE TABLE` and `GRANT` statements for the
table's owner to run. One mark table serves any number of queries.

- **Do not delete mark rows of a query that still runs.** The next commit would fail with `KRISHIV_STREAM_COMMIT_MARK_LOST`, because the sink could no
  longer tell whether its rows are in the table. The same happens when the database is restored from an older backup. This is checked only for a commit that a
  restart recovered and that holds rows: a new commit over an older mark is applied and moves the mark forward, so rows lost with the restore stay lost.
- **Back up and restore both tables together.**
- `TRUNCATE` of the target is not noticed: the query goes on and does not write the older rows again.
- Row-level security is not checked. A policy that hides rows from the user can make an upsert fail.
- An unlogged target is accepted, but PostgreSQL empties it after a crash while the mark row survives, so its rows are not written again.

## Failures

| Failure | What happens |
|---|---|
| Connection lost, server restarting, too many connections, deadlock, serialization failure, lock timeout | The commit is tried again, up to `maxRetries` times. |
| No answer to `COMMIT` | The mark row is read, and the commit is applied only if it is not there. |
| A restart with another `url` server, port or database, another target table, another `markTable` (or one that was dropped and created again), another `upsertKey`, a `deleteColumn` that was added or removed, another `krishiv.stream.writerScope` or another sink, while the checkpoint holds rows that may not be committed yet | The query does not start: `KRISHIV_STREAM_SINK_CHANGED`. Start it once with the old sink, which commits them, then change it. If the old address is gone but the database is the same (a failover), `onLostCommitMark=commit` accepts the new one; it needs `upsertKey`. |
| A restart whose mark row was deleted or taken over by another query of its scope, while the checkpoint holds rows that may not be committed yet | The query does not start: `KRISHIV_STREAM_COMMIT_MARK_REPLACED`. Nothing shows whether the rows are in the table. Check it, then start the query once with `onLostCommitMark=skip`, which leaves them out, or `commit`, which writes them again and needs `upsertKey`. |
| The mark table is dropped and created again while the query runs | The query fails at its next commit and writes nothing. |
| A restart after an upgrade, where the checkpoint holds rows that an older Krishiv staged, and the mark row does not hold their commit | The older format does not say which mark table the rows are for, so the query does not start: `KRISHIV_STREAM_SINK_CHANGED`. Start it once with the older version, which commits them, or with `onLostCommitMark=commit`, which needs `upsertKey`; `skip` leaves them out. With a `deleteColumn`, or a boolean column written last, `commit` is refused too, because the older format does not say which of the two it was: start it once with the older version. |
| Constraint, data, permission, syntax or sign-in error | The query fails. The error names the table and the server's error code, never the values of a row. |

The sink waits at most 90 seconds for a lock, and asks the server to end its transaction after 60 seconds without a statement. It closes its connection
after 30 seconds without a commit.
