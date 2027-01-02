---
description: "Start, watch and stop a streaming query from a Rust application, and what the preview cannot run yet."
---

# Streaming queries from Rust (preview)

The Rust API has Spark's `readStream` and `writeStream` as `Session::read_stream` and `DataFrame::write_stream`. The
names, defaults and checks follow Spark 4.2.

This is a preview. A query runs in your process. **Without a checkpoint location, it begins again from the start of its
source after a restart**; [with one](#go-on-after-a-restart), it goes on where it stopped. The Python package has the
[same preview](streaming-queries-python.md); SQL and the JavaScript package cannot start a streaming query yet.

Build with the `streaming` feature, which is off by default:

```toml
[dependencies]
krishiv = { version = "0.4", features = ["streaming"] }
```

## A first query

The `rate-micro-batch` source makes numbered rows, `rowsPerBatch` of them in each batch. The `memory` sink keeps the
result in a table with the query's name:

```rust
// Not compiled as a doc test: it needs the `streaming` feature.
use krishiv::Session;

let session = Session::new()?;
let query = session
    .read_stream()
    .format("rate-micro-batch")
    .option("rowsPerBatch", "5")
    .load()?
    .filter_expr("value % 2 = 0")?
    .write_stream()
    .format("memory")
    .query_name("evens")
    .start()
    .await?;

// A batch query, while the stream runs:
let rows = session.sql("SELECT * FROM evens").await?.count().await?;

query.stop().await?;
```

The `memory` table grows for as long as the query runs, so use it for tests and small results.

## What runs

| Part | Runs | Refused at `start()` |
|---|---|---|
| Source | `rate`, `rate-micro-batch`, `socket` (for tests only: its lines cannot be read again); `kafka` with the `kafka` feature, once [registered](../connectors/kafka.md); a table of a declared `iceberg-rest` catalog ([below](#read-an-iceberg-table)) | every other source and table; `socket` where an egress policy is enforced (`krishiv.io.egress.privateAddresses` = `deny`, the server's default) |
| Between them | projections, filters, watermarks, deduplication, and aggregations in update and complete mode, and in append mode when grouped by an event time with a watermark (or a `window` of one) | other aggregations in append mode, `GROUPING SETS`, `CUBE` and `ROLLUP`, `SELECT DISTINCT` in SQL (use `distinct`), joins and every other operator; subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreach_batch`; `to_table` into [an Iceberg table](#write-an-iceberg-table); with the feature `jdbc` also [`postgresql`](../connectors/postgresql-streaming-sink.md) | files, every other table, and any sink with `partition_by` |
| Trigger | processing time, once, available now | continuous |
| Checkpoint | a temporary one, or a folder you name | a location with credentials in its URL; a `memory` query started again from its location, unless its output mode is complete |

A query that Spark also refuses gives Spark's error. One that only Krishiv cannot run yet gives
`KRISHIV_UNSUPPORTED_FEATURE`, which names the missing part.

## Read an Iceberg table

`read_stream().table(name)` follows a table of a declared `iceberg-rest` catalog. The query starts at the
oldest snapshot the table still keeps and reads all of its files, then the files each later snapshot added:

```rust
// Not compiled as a doc test: it needs the `streaming` feature and a catalog.
let orders = session
    .read_stream()
    .option("streaming-max-files-per-micro-batch", "100")
    .table("lake.sales.orders")
    .await?;
```

| Option | Meaning |
|---|---|
| `stream-from-timestamp` | read only snapshots from this time on, in milliseconds since 1970 |
| `streaming-max-files-per-micro-batch` | most data files in one batch |
| `streaming-max-rows-per-micro-batch` | rows in one batch; files are not split, so a batch of one large file can hold more |
| `streaming-skip-delete-snapshots` | `true` passes over snapshots that only delete rows |
| `streaming-skip-overwrite-snapshots` | `true` passes over snapshots that replace files |

- A snapshot that deletes or overwrites rows ends the query, unless its skip option is set. A skipped overwrite also
  leaves out the new rows it wrote. This holds for the snapshots from before the start too: the query goes through the
  table's kept history, so an old delete or overwrite in it ends the query, or is passed over. To leave the history
  out, set `stream-from-timestamp`.
- A change of the table's schema ends the query. Start it again to read with the new schema.
- With the trigger `available now` the query reads up to the snapshot that is current when it starts, in batches that keep
  the two limits, and then ends. With `once` it reads everything in one batch and logs a warning that the limits are
  ignored.
- A stream reads the table's main branch. Branches, tags, `versionAsOf` and the other options that pick one version are
  refused.
- A table on which the user has a row filter or a column mask is refused.
- A table whose scans its catalog plans is refused.
- A data file that is missing or damaged ends the query, whatever `spark.sql.files.ignoreMissingFiles` and
  `spark.sql.files.ignoreCorruptFiles` say.
- The scan limit (`krishiv.query.maxScanBytes`, or the resource group's `perQueryScanLimit` if that is smaller) holds for
  each micro-batch, not for the whole life of the query. A batch that reads more ends the query. The limit is read when
  the query starts. A streaming query takes no slot of its resource group.
- Each batch asks the catalog for the table again, so credentials the catalog hands out are renewed while the query runs.

## Your own code as the sink

`foreach_batch` calls a function with the rows of each batch, as a batch `DataFrame`, and the batch's number:

```rust
// Not compiled as a doc test: it needs the `streaming` feature.
let query = ticks
    .write_stream()
    .foreach_batch(|batch, id| {
        let rows = futures::executor::block_on(batch.count())?;
        println!("batch {id}: {rows} rows");
        Ok(())
    })
    .start()
    .await?;
```

The function runs on the query's own thread, so the next batch waits for it. An error it returns ends the query. The
guarantee is at least once: a batch can come again with the same number, so write in a way that can be repeated.

`foreach` takes a `ForeachWriter` and hands it one row at a time. A query that ends or is stopped waits for a call that
is still running.

## Go on after a restart

Give the query a `checkpointLocation`, a folder that belongs to this query alone:

```rust
// Not compiled as a doc test: it needs the `streaming` feature.
let query = ticks
    .write_stream()
    .option("checkpointLocation", "/data/checkpoints/ticks")
    .foreach_batch(|batch, id| write_batch(batch, id))
    .start()
    .await?;
```

Start the same query with the same location again, and it goes on after the last committed batch. It keeps its `id()`
and gets a new `run_id()`. A batch that was written but not committed before the stop comes again with the same number
and the same rows, so the sink still has to accept a repeated batch.

- A `socket` query goes on with the lines its new connection sends. If it stopped with a batch not committed, its next
  start fails, because the lines of that batch are gone: use a new location.
- Without the option, `spark.sql.streaming.checkpointLocation` names a parent folder. Each query gets a folder in it with
  the query's name. A query without a name gets a new folder at each start, so it does not go on after a restart.
- With neither, the checkpoint is temporary and is deleted with the query.
- If a query of the same location still runs in this process, the new start stops it first. Set
  `spark.sql.streaming.stopActiveRunOnRestart` to `false` to refuse the new start instead
  (`KRISHIV_STREAM_QUERY_ID_ACTIVE`).
- The user needs the right to create and modify files at the location, as for any other write. The right is checked at
  the start and again while the query runs.

Krishiv never deletes a folder you named. To begin again from the start of the source, use a new one.

## Write an Iceberg table

`to_table` appends to a table of a [declared Iceberg catalog](../connectors/iceberg-rest-catalog.md) that has
`option.write` set to `true`. It needs a `checkpointLocation`:

```rust
// Not compiled as a doc test: it needs the `streaming` feature.
let query = events
    .select_expr(["id", "name"])?
    .write_stream()
    .option("checkpointLocation", "/data/checkpoints/events")
    .to_table("lake.db.events")
    .await?;
```

Each row is in the table once, also after a crash or a lost answer from the catalog: every commit carries a mark of the
query and its batch, and a batch whose mark is in the table is not written again. Each batch with rows is one snapshot,
so a short trigger makes many small files.

- Only the `append` output mode is written, so an aggregation in `update` or `complete` mode is refused.
- The table must exist. Spark creates a missing one; Krishiv answers `TABLE_OR_VIEW_NOT_FOUND`.
- Columns are matched by name, in any order. Each table column needs one of the query, with exactly its type: nothing is
  cast, so write the cast in the query. A column that may be null does not go into a `NOT NULL` one; use `coalesce`.
  `CHAR` and `VARCHAR` columns cannot be written yet.
- A restart commits only files that this query wrote into the table's folder or its `write.data.path`. Change
  `write.data.path` while the query is stopped and has nothing left to commit; otherwise the restart fails until the old
  value is back.
- Only the table's `main` branch is written. `to_table("lake.db.events.branch_b")`, the option `branch`, and
  `spark.wap.branch` on a table with `write.wap.enabled` are refused.
- The user needs the right to insert into the table. It is checked at the start and again while the query runs.
- An Iceberg table whose metadata has no `table-uuid`, which format version 1 allows, is refused. Copy it into
  a new table and write there.
- `krishiv.stream.writerToken` orders deployments of a query: the table refuses a commit with a lower token than it has
  seen, and the query ends with `STREAM_FAILED`, which names both tokens. Give deployments with different checkpoint locations the same
  `krishiv.stream.writerScope`. The [PostgreSQL sink](../connectors/postgresql-streaming-sink.md) follows both settings too.

| Option | Values | Meaning |
|---|---|---|
| `onLostCommitMark` | `fail` (default), `commit`, `skip` | A commit does not find the mark of the query's last commit in the table, for example after a rollback of the table, or because the query now writes another Iceberg table: fail, write the batch again, or leave it out. The query also fails when it has nothing to write again, because rows of earlier batches are missing. Only when `expire_snapshots` may have removed the snapshot with the mark does a new batch go on and write the mark again. This is checked again when another writer changes the table during the commit |
| `onIncompatibleGroup` | `fail` (default), `skip` | The table's schema or partitioning changed so that files already written do not fit, for example when a column was dropped and added again under its name: fail, or leave them out |

## Watch and stop a query

`start()` returns a `StreamingQuery`:

- `is_active()`, `status()`, `last_progress()` and `recent_progress()` say what it is doing.
- `await_termination()` waits until it ends, and gives `STREAM_FAILED` if an error ended it. `exception()` gives the same
  error without waiting.
- `stop()` waits until the query has ended, for at most `spark.sql.streaming.stopTimeout`.

`session.streams()` lists the running queries of the session. Dropping a `StreamingQuery` does not stop the query; dropping
the session does.

## Limits

Each running query holds a thread. These settings bound them, and are set when the process starts:

| Setting | Default | Meaning |
|---|---|---|
| `krishiv.stream.maxActiveQueries` | 64 | running queries in one process |
| `krishiv.stream.maxActiveQueriesPerPrincipal` | 16 | running queries of one user, over all their sessions |
| `krishiv.stream.authorizationInterval` | 60 s | longest time before the user's rights are checked again |

A query past a limit is refused with `KRISHIV_STREAM_TOO_MANY_QUERIES`. A query whose user loses the right to its source,
sink or checkpoint location ends with an error.
