---
description: "Start, watch and stop a streaming query from Python, and what the preview cannot run yet."
---

# Streaming queries from Python (preview)

The Python package has PySpark's `spark.readStream`, `df.writeStream` and `spark.streams`. The names, defaults, checks and
error classes follow PySpark.

This is a preview. A query runs in your process. **Without a checkpoint location, it begins again from the start of its
source after a restart**; [with one](#go-on-after-a-restart), it goes on where it stopped.

## A first query

The `rate-micro-batch` source makes numbered rows, `rowsPerBatch` of them in each batch. The `memory` sink keeps the
result in a table with the query's name:

```python
from krishiv.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

query = (
    spark.readStream.format("rate-micro-batch")
    .option("rowsPerBatch", 5)
    .load()
    .filter("value % 2 = 0")
    .writeStream.format("memory")
    .queryName("evens")
    .start()
)

# A batch query, while the stream runs:
spark.sql("SELECT count(*) FROM evens").show()

query.stop()
```

The `memory` table grows for as long as the query runs, so use it for tests and small results.

## What runs

| Part | Runs | Refused at `start()` |
|---|---|---|
| Source | `rate`, `rate-micro-batch`, `socket` (for tests only: its lines cannot be read again); a table of a declared `iceberg-rest` catalog ([options and limits](streaming-queries-rust.md#read-an-iceberg-table)) | every other source and table; `socket` where an egress policy is enforced (`krishiv.io.egress.privateAddresses` = `deny`, the server's default) |
| Between them | projections, filters, `withWatermark`, `dropDuplicates`, `dropDuplicatesWithinWatermark`, `distinct`, and aggregations in `update` and `complete` mode, and in `append` mode when grouped by an event time with a watermark (or a `window` of one) | other aggregations in `append` mode, `GROUPING SETS`, `CUBE` and `ROLLUP`, `SELECT DISTINCT` in SQL (use `distinct()`), joins and every other operator; subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreachBatch`; `toTable` into [an Iceberg table](#write-an-iceberg-table); in a build with the feature `jdbc` also [`postgresql`](../connectors/postgresql-streaming-sink.md) | files, every other table, and any sink with `partitionBy` |
| Trigger | `processingTime`, `once`, `availableNow` | `continuous`, `realTime` |
| Checkpoint | a temporary one, or a folder you name | a location with credentials in its URL; a `memory` query started again from its location, unless its output mode is complete |

A query that Spark also refuses gives Spark's error. One that only Krishiv cannot run yet gives
`KRISHIV_UNSUPPORTED_FEATURE`, which names the missing part. These methods raise `NOT_IMPLEMENTED` when you call them:
`readStream.name`, `readStream.changes`, `writeStream.clusterBy`, `streams.addListener` and `streams.removeListener`.

## Your own code as the sink

`foreachBatch` calls a function with the rows of each batch, as a batch `DataFrame`, and the batch's number:

```python
ticks = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 5).load()


def save(batch, batch_id):
    batch.write.mode("overwrite").parquet(f"out/batch={batch_id}")


query = ticks.writeStream.foreachBatch(save).start()
```

The function runs in your process on the query's own thread, so the next batch waits for it, and it can use your
variables. An exception it raises ends the query. The guarantee is at least once: a batch can come again with the same
number, so write in a way that can be repeated, as the example does.

`foreach` takes a function of one row, or an object with `process(row)` and, if you want them, `open(partition_id,
epoch_id)` and `close(error)`. PySpark sends a copy of that object to a worker process. Here your own object is called, so
what it stores is there after the query. A query that ends or is stopped waits for a call that is still running. A
source is read by one task, so `partition_id` is always 0.

## Go on after a restart

Name a folder for the query's checkpoint, and start the same query with the same folder after a restart:

```python
query = (
    ticks.writeStream.option("checkpointLocation", "checkpoints/ticks")
    .foreachBatch(save)
    .start()
)
```

The query goes on after the last batch it committed. It keeps its `id` and gets a new `runId`. A batch that was written
but not committed comes again with the same number and the same rows. `spark.sql.streaming.checkpointLocation` names a
parent folder for all queries instead; give each query a `queryName`, because a query without one gets a new folder at
every start. The [Rust guide](streaming-queries-rust.md#go-on-after-a-restart) has the other rules.

## Write an Iceberg table

`toTable` appends to an existing table of a declared Iceberg catalog, each row once. It runs in `append` mode only:

<!-- no-run: needs a declared Iceberg catalog with the table -->
```python
query = (
    events.select("id", "name")
    .writeStream.option("checkpointLocation", "checkpoints/events")
    .toTable("lake.db.events")
)
```

The [Rust guide](streaming-queries-rust.md#write-an-iceberg-table) has the rules for columns and types, and the options.

## Watch and stop a query

`start()` returns a `StreamingQuery`:

- `isActive`, `status`, `lastProgress` and `recentProgress` say what it is doing. A progress is a dictionary with `id`,
  `runId`, `name`, `timestamp`, `batchId` and `batchDuration`; PySpark's other fields are not there yet.
- `awaitTermination()` waits until it ends, and raises `StreamingQueryException` (`STREAM_FAILED`) if an error ended it.
  With a timeout in seconds it returns whether the query has ended. `exception()` returns the same error without waiting.
- `stop()` waits until the query has ended, for at most `spark.sql.streaming.stopTimeout`.

`spark.streams.active` lists the running queries of the session, and `spark.streams.awaitAnyTermination()` waits for the
first to end. Losing the `StreamingQuery` object does not stop the query.

## Limits

Each running query holds a thread. The settings that bound them are the same as
[from Rust](streaming-queries-rust.md#limits).
