# Spark streaming: Python data source readers and writers (0.4 row e-ext, `pyds-streaming`)

Observed on real Spark runs in local mode; each `spark-<ver>.json` is written whole by
`tests/scripts/gen_streaming_python_source_goldens.py` (usage in its docstring), never edited by hand. Files: 4.0.0, 4.1.0 and
4.2.0. A 4.3.0 run gave the same cases as 4.2.0, so it has no file. Source lines are at tag v4.2.0, commit 32f7299, with
`python/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/python/` and
`runner/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/python/streaming/`.

Krishiv runs none of these yet: `streamReader` and `streamWriter` raise `NOT_IMPLEMENTED`. `calls` lists what Spark called on
the user's classes, in order, in the planner and in the worker. `schema` is the schema of the streaming DataFrame:
name, type and nullability per field. Rules are for 4.2.0; the last section lists other versions.

## Reader rules the run shows

1. **A first batch calls `latestOffset`, `initialOffset`, `partitions(start, end)`**, then in the worker a new
   `streamReader(schema)` and one `read` per partition (`reader-one-run`, `reader-partitions`;
   `python/PythonMicroBatchStream.scala:51,53,55`). The planner's reader object lives as long as the query.
2. **`commit(end)` comes only when the next batch is built**, so a run with one batch never calls it (`reader-one-run`,
   `reader-commit-raises`). An error in `commit` fails that later run (`reader-commit-raises-next-batch`).
3. **A restart calls `partitions(end, end)` for the last logged offset**, then `latestOffset`, `commit(last)` and
   `partitions(last, new)`. Without new data a restart runs no batch (`reader-restart`), but a first run with no data
   runs an empty batch 0 (`reader-no-data`). The first call is observed only; no source line was found for it.
4. **An uncommitted batch is repeated from the logged offset**, and that AvailableNow run takes no newer data
   (`reader-replay`).
5. **Offsets are not checked.** An offset may go backwards (`reader-offset-goes-back`); a string or None reaches `partitions`
   (`reader-offset-not-dict`, `reader-offset-none`). A value that JSON cannot hold fails in `latestOffset`
   (`reader-offset-not-json`).
6. **The offset log holds Python's `json.dumps` text as is**: key order kept, spaces kept, non-ASCII escaped
   (`reader-offset-nested`).
7. **`stop` was logged only after an error in a planning function**, not after success, a `read` error or a user's stop
   (`reader-stopped`, `reader-*-raises`; `python/pyspark/sql/streaming/python_streaming_source_runner.py:294`).
8. **Read limits (4.2):** `latestOffset(start, limit)` gets `ReadAllAvailable()` under Trigger.Once, and under AvailableNow
   without `SupportsTriggerAvailableNow`. With it, `prepareForTriggerAvailableNow` runs, then `getDefaultReadLimit`'s limit
   goes to every batch until the offset stops moving. `initialOffset` is
   called both before and after the first `latestOffset` (`reader-limited*`; `python/PythonMicroBatchStream.scala:132,136,160`).
   `reportLatestOffset` supplies the progress field `latestOffset` (`:141`).
9. **Partitions must be `InputPartition` objects**, None included, else an AssertionError (`reader-partitions-plain-values`,
   `reader-partition-none`). An empty list gives an empty batch (`reader-no-partitions`).
10. **`read` may yield tuples, `Row` or `RecordBatch`** (`reader-read-arrow`, `reader-read-rows`). Wrong width:
    `DATA_SOURCE_RETURN_SCHEMA_MISMATCH`; not a row or None: `DATA_SOURCE_INVALID_RETURN_TYPE`; wrong type: `ArrowInvalid`.
11. **An error in a planning function** gives `STREAM_FAILED` around `PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR` with the
    action's name (`runner/PythonStreamingSourceRunner.scala`). A `read` error arrives through the sink's error, here
    `FOREACH_BATCH_USER_FUNCTION_ERROR`.
12. **`streamReader` wins when both readers exist** (`reader-both`). With neither: `PYTHON_DATA_SOURCE_ERROR`
    (`reader-missing`; `python/pyspark/sql/datasource_internal.py:43`). `spark.read` on such a source fails with the same class
    (`batch-read-of-stream-source`), an unknown name with `DATA_SOURCE_NOT_FOUND` (`unregistered`).

## Simple reader rules

1. **Spark reads in the planner**: `initialOffset`, `read(start)`, and no `read` in the worker, which gets the rows already
   read (`simple-one-run`; `python/PythonMicroBatchStream.scala:55`).
2. **A repeated batch uses `readBetweenOffsets(start, end)`** (`simple-replay`).
3. **Rows with an end offset equal to the start raise `SIMPLE_STREAM_READER_OFFSET_DID_NOT_ADVANCE`**
   (`reader-simple-offset-stuck`; `python/pyspark/sql/datasource_internal.py:113`).

## Writer rules

1. **`streamWriter(schema, overwrite)`, then `write(iterator)` per partition, empty ones too**, then a new `streamWriter` and
   `commit(messages, batchId)` (`writer-append`, `writer-partitions`; `python/PythonStreamingWrite.scala:52,67`).
2. **`overwrite` is False in append and True in complete mode**; update mode is refused (`writer-complete`, `writer-update`;
   `StreamExecution.scala:697`).
3. **A `write` error, or a result that is not a `WriterCommitMessage`, calls `abort([None], batchId)`**; a `commit` error calls
   `abort(messages, batchId)`. The next run repeats the batch id (`writer-*-raises`, `writer-message-*`;
   `python/PythonStreamingWrite.scala:77`).
4. **`DataSourceStreamArrowWriter` gets `RecordBatch` objects** (`writer-arrow`).

## Other versions

- **4.0 and 4.1 behave alike** in every case, except that 4.0 has no `DataSourceStreamArrowWriter` and that 4.1 writes offsets in
  query progress as Python text (`{'n': 3}`) where 4.0 and 4.2 write JSON. A missing start offset is `None` in 4.0 and 4.1,
  `null` in 4.2.
- **Before 4.2:** no read limits; `[None]` from `partitions` is accepted and reaches `read(None)`; a simple reader's offset that
  does not advance is accepted; `initialOffset` of a simple reader is called once, not again after `read`; a `write` error is
  reported as "Job aborted due to stage failure", not as `PYTHON_EXCEPTION`.
