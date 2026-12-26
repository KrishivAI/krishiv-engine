# Spark 4.2.0 streaming: progress and listener events

Observed on a real Spark run; `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_progress_goldens.py` (usage in its docstring). The other `spark-*.json` files are the
same cases on 4.1.0, 4.0.0 and 3.5.6.

## Rules the run shows

1. Before the first batch of a query with no data, `lastProgress` is already set: batch 0, no input rows, durations
   only for `latestOffset` and `triggerExecution`, no state operators, null source offsets
   (`progress-before-first-batch`).
2. An available-now query sends started, one progress per batch, then terminated with no exception
   (`events-available-now`).
3. A query that is waiting for data can send an idle event between progress and terminated
   (`events-idle-then-stop`).
4. A failing `foreachBatch` sends started and terminated with no progress; the terminated event carries
   `errorClassOnException` `FOREACH_BATCH_USER_FUNCTION_ERROR` (`events-failed-query`).
5. A listener that raises does not fail the query (`events-throwing-listener`).
6. A `foreachBatch` sink reports `numOutputRows` -1 (`progress-foreach-batch`).
7. 4.0.0 and 3.5.6 have no `jobTags` on the started event.
