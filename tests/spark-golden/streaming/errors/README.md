# Spark 4.2.0 streaming: errors (0.4 row S17)

Observed on a real Spark run; `spark-4.2.0.json` is written whole by `tests/scripts/gen_streaming_errors_goldens.py` (usage in its
docstring). Source lines are at tag v4.2.0, commit 32f7299, with `streaming/` =
`sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/` and `catalyst/` =
`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/`.

## Rules the run shows

1. **A file sink needs a checkpoint location** (`parquet-sink-without-checkpoint`): raised while the write is resolved
   (`streaming/runtime/ResolveWriteToStream.scala:107`, class from `sql/errors/QueryCompilationErrors.scala:3590`).
2. **A file sink is append-only** (`parquet-sink-update`, `parquet-sink-complete-aggregate`):
   `STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE`, 42KDE (`sql/errors/QueryCompilationErrors.scala:1807`).
3. **The memory sink needs `queryName`** (`memory-sink-without-query-name`; `sql/errors/QueryCompilationErrors.scala:2493`).
4. **A file source needs a schema** unless inference is on (`file-source-without-schema`;
   `sql/errors/QueryExecutionErrors.scala:757`).
5. **`maxFilesPerTrigger` must parse as an `Int` above 0** (`max-files-per-trigger-*`;
   `streaming/runtime/FileStreamOptions.scala:46-50`). The `IllegalArgumentException` is raised inside the query, so the
   caller sees `STREAM_FAILED` (XXKST) with that text as its `message` parameter.
6. **A continuous trigger accepts only map-like operators over a V2 stream** (`trigger-continuous-file-source`;
   `catalyst/analysis/UnsupportedOperationChecker.scala:617-623`).
7. **A streaming plan cannot run as a batch query** (`collect-on-stream`;
   `catalyst/analysis/UnsupportedOperationChecker.scala:40-44`).

The remaining cases are raised by PySpark itself or by `sql/api` code; their class and message come from the run only.
