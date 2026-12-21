# Spark 4.2.0 streaming: memory, foreach and console sinks (0.4 row S10b, P4-T024)

Observed on a real Spark run in local mode; `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_sinks_goldens.py` (usage in its docstring), never edited by hand. Source lines are at tag v4.2.0,
commit 32f7299, with `streaming/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/`.

Krishiv runs none of these yet: the sources and sinks land in the same bundle, on the S1 traits.

## Rules the run shows

1. **The memory sink takes append, complete and update**; update over a grouped count leaves one row per key in this run
   (`memory-complete`, `memory-update`).
2. **Only a complete-mode memory query restarts from its checkpoint**; append fails with `_LEGACY_ERROR_TEMP_1299`
   (`memory-append-restart`, `memory-complete-restart`; `streaming/runtime/ResolveWriteToStream.scala:113`).
3. **A new query with the same name replaces the table** (`memory-same-name-new-checkpoint`).
4. **`foreach` calls `open(partitionId, epochId)`, `process` per row, `close(error)`**, once per partition and epoch. `close`
   is called also when `open` returned false, and with the error when `process` raised (`foreach-*`).
5. **The console sink prints `Batch: <id>` and then `show(numRows, truncate)`**, defaults 20 and true
   (`streaming/sources/ConsoleStreamingWrite.scala:35,38,51,70`).
