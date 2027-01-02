# Spark 4.2.0 and 4.3.0 streaming watermarks and output modes (0.4 row S5, step 0)

Status: **observed on real Spark 4.2.0 and 4.3.0 runs**. `spark-<version>.json` is written whole by
`tests/scripts/gen_streaming_watermark_goldens.py --version <version>`; nothing in it is hand-edited. The 4.2.0 run used
classic PySpark in local mode (`local[2]`, in-memory catalog, session time zone UTC, 2 shuffle partitions) inside
the pinned `apache/spark:4.2.0` image (digest in `bench/baselines/docker-compose.yml`), because the server has no
JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_streaming_watermark_goldens.py --version 4.2.0'
```

The 4.3.0 run (2026-12-27) is the same command with `--version 4.3.0` in
`apache/spark:4.3.0@sha256:3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63`.

(With a JDK on the host, `env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' ...` works.)

## What the file holds

- `runs`: scripted queries over JSON file sources. Each step writes at most one file per input stream, then runs
  the query once with `trigger(availableNow=True)` from the same checkpoint. Per batch that ran (a `foreachBatch`
  call): `batchId`, `numInputRows`, the progress `eventTime` block (`watermark`, `max`, `min`, `avg`), per stateful
  operator `numRowsTotal`, `numRowsUpdated`, `numRowsRemoved`, `numRowsDroppedByWatermark`, and the rows the batch
  emitted (`emitted`, sorted; a window is written `start/end`). Event times are seconds after
  2026-01-01 00:00:00 UTC. `observed.schema` is the query's output: each column's name, type and nullability.
- `output_mode_matrix`: 15 query shapes x {append, update, complete}: `started`, or the error from `start()`.
- `withWatermark_delay`: delay strings and a non-timestamp column, analysed with `withWatermark`.
- `multipleWatermarkPolicy_conf`: values set with `spark.conf.set`.

## Rules the run shows (source lines at tag v4.2.0, commit 32f7299)

1. **Start and per-operator value.** The global watermark starts at 0 (`1970-01-01T00:00:00.000Z` in progress).
   After a batch, each `withWatermark` node's value is `max(event time seen in the batch) - delay`, kept only if
   larger than its previous value; the node keeps `None` until it sees a row
   (`execution/streaming/runtime/WatermarkTracker.scala:85-140`). Run `decreasing-max-no-regress`: max 30 s gives
   20 s, a later batch with max 22 s leaves it at 20 s, max 35 s moves it to 25 s.
2. **Milliseconds.** Event-time stats are in ms, so a microsecond event time is floored: 10.123456 s minus 10 s
   is `00:00:00.123` (run `sub-ms-event-time`).
3. **Global value and policy.** The global watermark is the min (default) or max over the nodes, a node with no
   value counting as 0, and it never goes down (`WatermarkTracker.scala:37-82,128-139`). Run `union-policy-min`:
   it stays 0 until both inputs have seen data, then min(50-10, 40-5) = 35 s. Run `union-policy-max`: it moves as
   soon as one input has data (10 s), then max = 40 s. `MAX` is accepted (`union-policy-MAX-uppercase`); the conf
   reads back as set (`Max` reads back `Max`). `foo` and the empty string fail at `spark.conf.set` with
   `INVALID_CONF_VALUE.REQUIREMENT` (22022) (`internal/SQLConf.scala:3747-3762`).
4. **When it applies.** A batch uses the watermark computed at the end of the batch before it. When a stateful
   query's watermark moved, Spark runs a no-data batch (`numInputRows` 0) with the new value, which evicts and, in
   append mode, emits the finished windows (run `window-append`, batches 1, 3, 6, 8).
5. **Late rows.** A stateful operator drops a row when its event time (for a window, the window *end*) is
   `<= watermark` (`statefulOperators.scala:630-652`). Run `zero-delay`: watermark 10 s, a row at 9.999 s
   (window end 10 s) is dropped, a row at exactly 10 s (window end 20 s) is kept.
6. **The drop counter counts rows reaching the stateful operator**, after partial aggregation, not input rows
   (`statefulOperators.scala:505-513`). Run `union-policy-max` step 3: two late input rows in one window give
   `numRowsDroppedByWatermark` 1.
7. **No drop without state or in complete mode.** A query with `withWatermark` and no stateful operator passes
   late rows through and has no state operator in progress (run `stateless-wm-append`). In complete mode nothing
   is dropped or evicted: the late rows are counted into their windows (run `window-complete`).
8. **Chained aggregates in append mode** start, and a late row is dropped at the first aggregate (progress lists
   the outer operator first: run `chained-append`, `numRowsDroppedByWatermark` `[0, 1]`). In update and complete
   mode the same query fails with the global-watermark correctness check
   (`analysis/UnsupportedOperationChecker.scala:120-137`).
9. **Output-mode refusals** (`UnsupportedOperationChecker.scala:179-360`), as observed:
   `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` (42KDE) for complete mode without an aggregate, and for append
   mode on an aggregate without a watermark; `_LEGACY_ERROR_TEMP_3102` (no SQLSTATE) for sort without an aggregate
   or outside complete mode, limit in update mode, distinct aggregates and the chained-aggregate pattern. The
   exact messages are in the file.
10. **Delays.** `0 seconds`, `1 month`, `interval 2 seconds` and `1 minute 500 milliseconds` are accepted;
    `-1 seconds` fails with `IllegalArgumentException` "requirement failed: delay threshold (-1 seconds) should not
    be negative." (no error class); `abc` gives `CANNOT_PARSE_INTERVAL` (22006); a STRING column gives
    `EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE` (42K09).

11. **The start value 0 is a real watermark, from the first batch.** With `allowMultiple` (the 4.x default) every
    stateful operator's input watermark is `max(value, 0)`, and batch 0 uses 0 for late rows
    (`runtime/WatermarkPropagator.scala:281-311`). So a row whose window ends at or before 1970-01-01 00:00:00 is
    dropped even in batch 0, and an operator whose own value is negative still filters with 0 (runs
    `pre-1970-event-time`, `all-pre-1970`: the global watermark stays `1970-01-01T00:00:00.000Z`).

12. **A restart keeps only the global value.** Each step of a run is a restart (one `availableNow` run). Spark
    builds a new `WatermarkTracker` with every operator's value unset and sets only the checkpointed global value
    (`runtime/MicroBatchExecution.scala:766-767`). So under `min` the watermark stays put after a restart until every
    input has seen rows again: run `union-policy-min` keeps `1970-01-01T00:00:00.000Z` after step 1 although stream 0
    had data at step 0, then moves to 35 s when both inputs have data at step 2.

13. **`SELECT DISTINCT`** is an aggregate grouped on the child's output attributes, which keep the watermark
    metadata (`UnsupportedOperationChecker.scala:192`). Shapes `distinct_wm` and `distinct_no_wm`: with a
    watermarked column in the select list append mode starts; without one it is refused like any aggregate
    without a watermark.

## What changed in Spark 4.3.0

Watermarks, drop counts, emitted rows, the output mode matrix, delays and the policy conf are the same as in 4.2.0.
The only difference is `observed.schema[*].nullable`: the `window` and `count` columns of the window aggregates are
`false` in 4.2.0 and `true` in 4.3.0. `spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled` (internal,
new in 4.3.0, default true; `internal/SQLConf.scala:3947` at tag v4.3.0) makes every streaming stateful operator
report nullable output, nested fields included. It is pinned per query in the offset log, so a query started on an
older version keeps its schema.

No test in this repository compares this nullability yet.

## Rules ported from source and not yet run on Spark

The matrix here covers aggregates, deduplication, sort, limit, an inner stream-stream join, chained windows, unions
of two streams, `count(DISTINCT)` and `SELECT DISTINCT`. The join rules have their runs in the
[join goldens](../join/README.md) (`support_matrix`): every join type between two streams in each output mode, with
the watermark-bound refusal, and every join type between a stream and a static side. These rules of `check_node` in
`crates/krishiv-stream/src/output_mode.rs` were ported from `UnsupportedOperationChecker.scala:179-609` only, so
their message texts have no run behind them: stream+batch `Union`; `Except`; `Intersect`; `Sample`; `Offset`;
`GROUPING SETS`; `dropDuplicatesWithinWatermark` without a watermark;
`spark.sql.streaming.statefulOperator.checkCorrectness.enabled=false`. Add a shape to the generator for each before
relying on the text.

## Regenerating

The output must not change between runs (each step's files are read by one `availableNow` run, so batch
boundaries do not depend on timing). If a new Spark version is added, write `spark-<ver>.json` next to this one
and note the differences here.

## Columns, filters and batch inputs (`columns-<version>.json`)

Written whole by `tests/scripts/gen_streaming_watermark_columns_goldens.py --version <version>`, run on the host with
`env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==<version>' ...`. 79 cases: which column names
`withWatermark` accepts and the error for the others, delay strings, a batch input (the call changes nothing and the
column is never looked up, but a bad delay still fails), and which filters Spark moves below the watermark
(`filters`). The answers of 4.2.0 and 4.3.0 are the same.
