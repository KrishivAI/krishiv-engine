# Spark 4.2.0 streaming: rate sources (0.4 row S10b, P4-T022)

Observed on a real Spark run in local mode; `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_rate_goldens.py` (usage in its docstring), never edited by hand. Source lines are at tag v4.2.0,
commit 32f7299, with `streaming/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/`.

Krishiv runs the `rate-micro-batch` cases (`crates/krishiv-stream/tests/rate_micro_batch.rs`); the other sources and sinks land in the same bundle, on the S1 traits.

## Rules the run shows

1. **`rate-micro-batch` is a function of the batch**: values are consecutive across batches and every row of batch n has
   timestamp `startTimestamp + n * advanceMillisPerBatch` (defaults 0 and 1000 ms), whatever the partition count.
2. **`rowsPerBatch` is required**: a missing option reads as 0 and fails as not positive
   (`streaming/sources/RatePerMicroBatchProvider.scala:56-59`). `numPartitions` must be positive (`:66`), `startTimestamp`
   non-negative (`:72`). `advanceMillisPerBatch = 0` starts.
3. **`rate` validates `rowsPerSecond` and `numPartitions` the same way** (`streaming/sources/RateStreamProvider.scala:54,69`);
   text that is not a number fails with the Java `NumberFormatException`.
4. **A user-specified schema is refused** (`rate-user-schema`).
