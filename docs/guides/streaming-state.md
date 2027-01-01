---
description: "Read the state a streaming query keeps in its checkpoint as a table, with the statestore data source."
---

# Read streaming state as a table

A stateful streaming query, such as a deduplication, keeps its state in its checkpoint. The `statestore` source shows
that state as a table, with the columns and options of Spark 4.2's State Data Source. Use it to see why a row was
dropped, or to check in a test what a query remembers.

```python
state = spark.read.format("statestore").load("/checkpoints/orders")
state.select("key.order_id", "value.expiresAtMicros", "partition_id").show()
```

The read changes nothing in the checkpoint, and the query may keep running meanwhile.

> **Status:** the source reads the state of `dropDuplicates` and `dropDuplicatesWithinWatermark`. It needs a build with
> durable streaming state; another build refuses the read with `KRISHIV_UNSUPPORTED_FEATURE`.

## Columns

| Column | Meaning |
|---|---|
| `key` | The key of the entry, a struct. A window in the key is one struct with `start` and `end`. |
| `value` | The value, a struct. For `dropDuplicatesWithinWatermark` it holds `expiresAtMicros`, for `dropDuplicates` one column that is always NULL. |
| `partition_id` | The part of the state that holds the key. |

## Options

| Option | Default | Meaning |
|---|---|---|
| `batchId` | newest committed batch | The batch after which to show the state. |
| `operatorId` | `0` | The stateful operator, counted from 0. |
| `storeName` | `default` | The state store of the operator. A deduplication has only the default one. |

`joinSide`, `stateVarName`, `readRegisteredTimers` and `flattenCollectionTypes` are checked as in Spark. The first three
apply to operators this source does not read yet, so on a deduplication they are errors.

## Which batches can be read

A batch can be read when it is committed and its checkpoint is still there. `krishiv.stream.minEpochsToRetain` says how
many checkpoints are kept. Any other batch is an error that names the batch; the source never shows an older state in
its place. After a rollback, the batches that were given up cannot be read until the query has run them again.

If the query removes the checkpoint while it is being read, the read fails rather than return part of the rows.

## Differences from Spark

- Only checkpoints that Krishiv wrote can be read. One written by Apache Spark is refused.
- A key can have another `partition_id` than in Spark, because Krishiv spreads keys over partitions in its own way.
- An entry that has expired may still be shown until the query removes it.
- The change feed (`readChangeFeed`) and reading from a snapshot (`snapshotStartBatchId`, `snapshotPartitionId`) are
  not supported. Their options are checked as in Spark, then the read is refused.
- The `state-metadata` source is not available yet.
