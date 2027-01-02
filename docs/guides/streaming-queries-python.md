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
| Source | `rate`, `rate-micro-batch`, `socket` (for tests only: its lines cannot be read again) | every other source, and tables; `socket` where an egress policy is enforced (`krishiv.io.egress.privateAddresses` = `deny`, the server's default) |
| Between them | projections, filters, `withWatermark`, `dropDuplicates`, `dropDuplicatesWithinWatermark`, `distinct`, aggregations in `update` and `complete` mode, and [functions that keep state for each key](#keep-state-for-each-key) | aggregations in `append` mode, aggregations in `update` mode grouped by an event time with a watermark, joins and every other operator; subqueries; functions such as `rand()` whose result changes on each call |
| Sink | `memory`, `console`, `noop`, `foreach`, `foreachBatch` | files, `toTable`, and any sink with `partitionBy` |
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

## Keep state for each key

PySpark's `applyInPandasWithState` and `transformWithState` (also `transformWithStateInPandas`) call your function with the
rows of one key and keep a state for that key from batch to batch. They run in an embedded session, which needs pandas
for them, and on a Krishiv server for a PySpark client:

```python
import pandas as pd
from krishiv.sql import SparkSession

spark = SparkSession.builder.getOrCreate()


def running_sum(key, frames, state):
    total = state.get[0] if state.exists else 0
    total += int(sum(frame["value"].sum() for frame in frames))
    state.update((total,))
    yield pd.DataFrame({"k": [key[0]], "total": [total]})


query = (
    spark.readStream.format("rate-micro-batch")
    .option("rowsPerBatch", 4)
    .load()
    .selectExpr("value % 2 AS k", "value")
    .groupBy("k")
    .applyInPandasWithState(running_sum, "k LONG, total LONG", "total LONG", "update", "NoTimeout")
    .writeStream.format("memory")
    .queryName("sums")
    .outputMode("update")
    .start()
)
```

With PySpark, import `SparkSession` from `pyspark.sql` and connect to the server instead:
`SparkSession.builder.remote("sc://localhost:15002").getOrCreate()`.

In an embedded session the function runs in your own process. On a server it is client code, as any Python UDF: a server
with authentication lets only an admin run it, in its [isolated Python workers](python-udf-sandbox.md). One option of
`transformWithState` is refused for now: `eventTimeColumnName`.

A state variable of `transformWithState` can have a time to live (`ttlDurationMs`) in the `ProcessingTime` mode. A
value is then gone that long after the batch that wrote it.

In the `EventTime` mode a time to live is refused, as in Spark, unless the session sets
`krishiv.stream.transformWithState.eventTimeTtl` to `true`. The time is then measured on the query's watermark, so a
replay removes the same values. A value written before the first watermark counts from the first one. If the watermark
moves on by more than the time to live in one step, every value written before that step is gone.

Between two starts from one checkpoint you can change the function and the expressions that its values are computed
from: the query goes on with its state, so old state and new values meet in the function. Set
`krishiv.stream.restore.onDefinitionChange` to `error` to refuse a start whose values are computed in another way; a
change of the function itself is never noticed. The number and types of the
keys, the time mode, the output mode and the kind and type of a state variable must stay; another one is refused.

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
