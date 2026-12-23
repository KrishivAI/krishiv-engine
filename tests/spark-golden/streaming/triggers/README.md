# Spark 4.2.0 streaming: triggers (0.4 row S17)

Observed on a real Spark run; `spark-4.2.0.json` is written whole by `tests/scripts/gen_streaming_triggers_goldens.py` (usage in its
docstring). Source lines are at tag v4.2.0, commit 32f7299, with `streaming/` =
`sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/` and `catalyst/` =
`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/`.

## Rules the run shows

1. **`Once` runs one batch and ignores the source's read limit** (`once-ignores-max-files`): the executor runs a single
   batch (`streaming/runtime/TriggerExecutor.scala:47-54`) and every source's limit is replaced by `allAvailable`
   (`streaming/runtime/MicroBatchExecution.scala:358-369`).
2. **`AvailableNow` keeps the read limit and runs until no batch is left** (`available-now-max-files-*`;
   `streaming/runtime/MicroBatchExecution.scala:371-379`, `streaming/runtime/TriggerExecutor.scala:60-65`).
3. **The end of an `AvailableNow` run is fixed before its first batch** (`available-now-target-is-captured`): the file
   source lists its files once, in `prepareForTriggerAvailableNow` (`streaming/runtime/FileStreamSource.scala:276-278`).
   A file added during the run belongs to the next run.
4. **`latestFirst` reverses the modification-time order** (`available-now-latest-first`;
   `streaming/runtime/FileStreamSource.scala:96-103`).
5. **The read limit is read from the options of each run** (`max-files-changed-between-runs`;
   `streaming/runtime/FileStreamSource.scala:280-282`); it is not pinned by the checkpoint.
