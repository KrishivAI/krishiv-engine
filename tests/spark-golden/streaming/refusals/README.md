# Spark 4.2.0 streaming: what `start()` accepts and refuses (0.4 row DS-2a)

Observed on a real Spark run in local mode; `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_refusals_goldens.py` (usage in its docstring), never edited by hand. Source names are at tag
v4.2.0. A `query-*` case starts one SQL query over the stream `s` in one output mode; a `call-*` case is one DataFrame,
reader or writer call.

The rules live in `crates/krishiv-plan/src/analyzer/streaming.rs`.

## Rules the run shows

1. **The checks run at `start()`, over the analyzed plan** (`UnsupportedOperationChecker.checkForStreaming`), before any
   optimizer rule: `WHERE false` over a stream is still a stream.
2. **A subquery over a stream fails earlier, at analysis**, with `INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY`.
3. **`DISTINCT` is not an aggregate to the sort rule**: a sort over it is refused in complete mode, where a sort over a
   `GROUP BY` starts. For the output modes it is one.
4. **`EXCEPT` starts with a stream on the left**, `INTERSECT` never does, `UNION` needs streams on every side.
5. **`OFFSET` and `monotonically_increasing_id()` are refused on a batch side too**; sorts, limits and window functions
   there are not.
6. **A batch plan at `writeStream` is `WRITE_STREAM_NOT_ALLOWED`**, also with
   `spark.sql.streaming.unsupportedOperationCheck` off.
7. **Two stateful operators in update or complete mode** are the "correctness" error, and start when
   `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` is off.
8. **`collect`, `count`, `take`, `show` and the simple and formatted `explain` share one text**, without an error
   condition of its own; the extended and cost `explain` print. `write` and `writeTo` are
   `CALL_ON_STREAMING_DATASET_UNSUPPORTED` (`saveAsTable` also names `write`).

## Where Krishiv differs, and what was not run

- Spark raises `WRITE_STREAM_NOT_ALLOWED` when `writeStream` is read. Krishiv's `write_stream()` returns a builder and
  cannot fail, so the same error comes from `start()`, before any other check of the query.
- The run is Spark 4.2.0 only. Spark 3.5, 4.0 and 4.1 were not run, so nothing here says how their refusals differ.
- Spark refuses `cache()` and `persist()` at the call. In Krishiv they only register a request, so the same error comes
  from the next action.
- Not run in Spark: `CACHE LAZY TABLE` over a stream. Krishiv refuses it at the call, as it refuses `CACHE TABLE`.
