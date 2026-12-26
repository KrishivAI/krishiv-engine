---
description: "Start, watch and stop a streaming query from a Rust application, and what the preview cannot run yet."
---

# Streaming queries from Rust (preview)

The Rust API has Spark's `readStream` and `writeStream` as `Session::read_stream` and `DataFrame::write_stream`. The
names, defaults and checks follow Spark 4.2.

This is a preview. A query runs in your process, with a temporary checkpoint: **after a restart it begins again from the
start of its source.** Do not use it yet where a restart must lose or repeat nothing. The Python package, SQL and the
JavaScript package cannot start a streaming query yet.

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
| Between them | projections and filters | every other operator (aggregations, joins, deduplication); subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreach_batch` | files, `to_table`, and any sink with `partition_by` |
| Trigger | processing time, once, available now | continuous |
| Checkpoint | a temporary one | `checkpointLocation`, as an option or as `spark.sql.streaming.checkpointLocation` |

A query that Spark also refuses gives Spark's error. One that only Krishiv cannot run yet gives
`KRISHIV_UNSUPPORTED_FEATURE`, which names the missing part.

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

`foreach` takes a `ForeachWriter` and hands it one row at a time.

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

A query past a limit is refused with `KRISHIV_STREAM_TOO_MANY_QUERIES`. A query whose user loses the right to its source
or sink ends with an error.
