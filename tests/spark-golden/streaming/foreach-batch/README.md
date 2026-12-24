# Spark 4.2.0 streaming: foreachBatch (0.4 row S17)

Observed on a real Spark run; `spark-4.2.0.json` is written whole by `tests/scripts/gen_streaming_foreach_batch_goldens.py` (usage in its
docstring). Source lines are at tag v4.2.0, commit 32f7299, with `streaming/` =
`sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/` and `catalyst/` =
`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/`.

## Rules the run shows

1. **The function is called once per batch and run; Spark does not retry it** (`always-raises`): one call, and the
   exception ends the query (`streaming/sources/ForeachBatchSink.scala:54-61`).
2. **The caller sees the function's own failure under `STREAM_FAILED`**: a non-Spark exception is wrapped in
   `FOREACH_BATCH_USER_FUNCTION_ERROR` (`streaming/sources/ForeachBatchSink.scala:59-60,68-70`) and the query thread
   takes the cause for the query exception (`streaming/runtime/StreamExecution.scala:365-370`).
3. **A restart calls it again with the same batch id and rows**, also when the first call had already read the batch
   (`raises-in-both-runs`, `raises-after-an-action`): the batch is logged and not committed
   (`streaming/runtime/MicroBatchExecution.scala:802-812`).
4. **Two actions see the same rows** (`two-actions-same-rows`): the batch's offsets are fixed before the call. Spark does
   not persist the DataFrame, so each action re-reads them (`streaming/sources/ForeachBatchSink.scala:40-49`).
5. **Returning without an action still commits the batch** (`no-action-commits`): a second run makes no call.
