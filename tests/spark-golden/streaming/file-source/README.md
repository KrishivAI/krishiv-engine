# Spark 4.2.0 streaming: file source options (0.4 row S10b, P4-T022)

Observed on a real Spark run in local mode; `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_file_source_goldens.py` (usage in its docstring), never edited by hand. Source lines are at tag v4.2.0,
commit 32f7299, with `streaming/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/`.

Krishiv runs none of these yet: the sources and sinks land in the same bundle, on the S1 traits.

## Rules the run shows

1. **`maxBytesPerTrigger` admits files until the limit is reached** (`max-bytes-*`): with 100-byte files a limit of 250 takes
   two, and a limit of 1 still takes one. It must be a positive integer and cannot be combined with `maxFilesPerTrigger`
   (`streaming/runtime/FileStreamOptions.scala:53-64`).
2. **`maxFileAge` does not apply to the first batch** (`max-file-age-first-run`); later it is measured from the newest file
   seen, so an old file that arrives late is never read (`max-file-age-later-run`). Default 7d
   (`streaming/runtime/FileStreamOptions.scala:81`).
3. **A seen file is not read again**, even when rewritten with a newer modification time (`same-path-rewritten`). With
   `fileNameOnly` the identity is the name alone, across directories (`file-name-only-*`;
   `streaming/runtime/FileStreamOptions.scala:102`).
4. **Names starting with `.` or `_` are skipped** (`hidden-files`).
5. **`cleanSource` acts on the files of earlier batches only**: after three batches in one run, the last batch's file is
   still in place, for both `delete` and `archive` (`clean-source-*`). `archive` needs `sourceArchiveDir`
   (`streaming/runtime/FileStreamOptions.scala:120-123`).
6. **Option errors are raised inside the query**: the caller sees `STREAM_FAILED` (XXKST) with the text as `message`.
