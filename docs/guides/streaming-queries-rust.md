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
| Source | `rate`, `rate-micro-batch`, `socket` (for tests only: its lines cannot be read again); `kafka` with the `kafka` feature, once [registered](../connectors/kafka.md) | every other source, and tables; `socket` where an egress policy is enforced (`krishiv.io.egress.privateAddresses` = `deny`, the server's default) |
| Between them | projections, filters, watermarks, deduplication, and aggregations in update and complete mode, and in append mode when grouped by an event time with a watermark (or a `window` of one); `session_window` in append and complete mode; in append mode also an aggregation of another aggregation's rows | other aggregations in append mode, `GROUPING SETS`, `CUBE` and `ROLLUP`, `SELECT DISTINCT` in SQL (use `distinct`), joins and every other operator; subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreach_batch` | files, `to_table`, and any sink with `partition_by` |
| Trigger | processing time, once, available now | continuous |
| Checkpoint | a temporary one, or a folder you name | a location with credentials in its URL; a `memory` query started again from its location, unless its output mode is complete |

A query that Spark also refuses gives Spark's error. One that only Krishiv cannot run yet gives
`KRISHIV_UNSUPPORTED_FEATURE`, which names the missing part.

Only one watermark may apply around an aggregation: `withWatermark` on an aggregation's result, when its input already
has one, is refused when the query starts (`_LEGACY_ERROR_TEMP_3076`). Spark starts such a query and fails in a later
batch.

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
