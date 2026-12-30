# Streaming LIMIT and ORDER BY goldens

Status: **observed on a real Spark 4.2.0 run**. `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_limit_goldens.py --version 4.2.0`; nothing in it is hand-edited. Two runs in separate
containers gave the same bytes. The run used classic PySpark in local mode (`local[2]`, in-memory catalog, session time
zone UTC, 2 shuffle partitions) inside the pinned `apache/spark:4.2.0` image (digest in
`bench/baselines/docker-compose.yml`), because the server has no JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_streaming_limit_goldens.py --version 4.2.0'
```

`--only <text>` prints the runs whose id holds the text and writes nothing.

## What the file holds

- `runs`: the micro-batches Spark ran for each input batch, with the event-time statistics, the counters of the state
  operators (downstream first) and the rows emitted. The input of a batch is one JSON file, so arrival order is the
  order of the rows. A run of kind `steps` stops and restarts the query between input batches; one of kind `one_run`
  reads one file per micro-batch in a single query.
- `ordered_shapes`: the shapes whose emitted rows are in Spark's order. The rows of every other shape are sorted.
- `support_matrix`: for every shape and output mode, whether the query starts, and the error when it does not.

## Rules the run shows

1. In append mode `limit(n)` emits the first `n` rows by arrival over the life of the query, the same with a restart
   between batches and in one query (`limit3-across`). Equal rows and NULL rows count one by one (`limit3-nulls`).
2. Its state (`globalLimit`) is one row once a row has passed. `numRowsUpdated` is 1 only in a batch that let a row
   pass. No row is removed or late.
3. After `n` rows, reached inside a batch (`limit3-inside`) or at its end (`limit3-exact`), later batches still run and
   emit nothing. The file reader stops early, so `numInputRows` can be less than the rows of the file.
4. `limit(0)` has no operator, no state and no output, and reads no rows.
5. A watermark does not change the limit, and no row is late for it (`limit3_wm`).
6. The order of the operators counts: `limit3_filter` counts the rows before the filter, `filter_limit3` those after it.
   Two adjacent limits become one with the smaller `n`; with a filter between them (`limit3_filter_limit1`) both stay.
7. A deduplication before a limit goes on storing keys after the limit is full (`dedup_limit3`). One after a limit sees
   only the rows that passed (`limit3_dedup`). Which rows pass a limit after a shuffle is the order in which they reach
   the single limit task, not the input order (`dedup_limit3-inside` emits `a`, `c`, `d`, not `b`).
8. A limit over a windowed aggregate in append mode counts windows when they close (`window_limit2`).
9. In complete mode a limit below the aggregate is stateful, and only the rows that passed are counted (`limit3_count`).
   A limit or a sort above the aggregate has no state of its own and is computed again from the whole result in every
   batch (`count_sort`, `count_sort_limit2`, `count_limit100`, `window_sort_limit1`).
10. The state counters of `count_sort` are twice the number of keys: the sampling of the range partitioning runs the
    aggregate a second time. They are not a rule to match.
11. All refusals come when the query starts, as an `AnalysisException`. Three have the class `_LEGACY_ERROR_TEMP_3102`:
    a limit in update mode, a sort that is not over an aggregate in complete mode (`sortWithinPartitions` too), and
    `offset` in every mode that gets as far as this check. `row_number`, `rank` and `dense_rank` give
    `NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING`.
12. The output mode is checked first: complete mode without an aggregate, and append mode with an aggregate that has no
    watermark, give `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` whatever else the query holds. In update mode
    `limit3_sort` reports the limit and `count_sort` the sort; `offset1_limit2` reports the offset.
