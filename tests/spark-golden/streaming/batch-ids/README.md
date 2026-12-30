# Spark 4.2.0 streaming: batch ids (0.4 row S17)

Observed on a real Spark run; `spark-4.2.0.json` is written whole by `tests/scripts/gen_streaming_batch_ids_goldens.py` (usage in its
docstring). Source lines are at tag v4.2.0, commit 32f7299, with `streaming/` =
`sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/` and `catalyst/` =
`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/`.

## Rules the run shows

1. **A batch is constructed only for new data, or when the previous plan asks for another batch** (`empty-source`,
   `rerun-without-new-data`, `once-without-new-data`; `streaming/runtime/MicroBatchExecution.scala:972-977`). None of
   these queries is stateful, so a run with no new offsets calls nothing and uses no id.
2. **New data is an offset change, not a row count** (`empty-file`, `filter-removes-every-row`): an empty file and a
   filter that removes every row both produce a batch with no rows and take an id (same lines).
3. **After a committed batch the next id is the committed id + 1** (`ids-continue-across-runs`;
   `streaming/runtime/MicroBatchExecution.scala:783-801`).
4. **A batch whose offsets were logged but not committed runs again under the same id and offsets**
   (`failed-first-batch-is-replayed`, `failed-middle-batch-is-replayed`;
   `streaming/runtime/MicroBatchExecution.scala:747-751,802-812`). A file added before the restart is not part of it.
