---
description: "Start, watch and stop a streaming query from Python, and what the preview cannot run yet."
---

# Streaming queries from Python (preview)

The Python package has PySpark's `spark.readStream`, `df.writeStream` and `spark.streams`. The names, defaults, checks and
error classes follow PySpark.

This is a preview. A query runs in your process, with a temporary checkpoint: **after a restart it begins again from the
start of its source.** Do not use it yet where a restart must lose or repeat nothing.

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
| Source | `rate-micro-batch` | every other source, and tables |
| Between them | projections and filters | every other operator (aggregations, joins, deduplication); subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreachBatch` | files, `toTable`, and any sink with `partitionBy` |
| Trigger | `processingTime`, `once`, `availableNow` | `continuous`, `realTime` |
| Checkpoint | a temporary one | `checkpointLocation`, as an option or as `spark.sql.streaming.checkpointLocation` |

A query that Spark also refuses gives Spark's error. One that only Krishiv cannot run yet gives
`KRISHIV_UNSUPPORTED_FEATURE`, which names the missing part. These methods raise `NOT_IMPLEMENTED` when you call them:
`readStream.name`, `readStream.changes`, `writeStream.clusterBy`, `streams.addListener`, `streams.removeListener`,
`df.withWatermark` and `df.dropDuplicatesWithinWatermark`.

## Your own code as the sink

`foreachBatch` calls a function with the rows of each batch, as a batch `DataFrame`, and the batch's number:

```python
def save(batch, batch_id):
    batch.write.mode("overwrite").parquet(f"out/batch={batch_id}")


query = ticks.writeStream.foreachBatch(save).start()
```

The function runs in your process on the query's own thread, so the next batch waits for it, and it can use your
variables. An exception it raises ends the query. The guarantee is at least once: a batch can come again with the same
number, so write in a way that can be repeated, as the example does.

`foreach` takes a function of one row, or an object with `process(row)` and, if you want them, `open(partition_id,
epoch_id)` and `close(error)`. PySpark sends a copy of that object to a worker process. Here your own object is called, so
what it stores is there after the query.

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
