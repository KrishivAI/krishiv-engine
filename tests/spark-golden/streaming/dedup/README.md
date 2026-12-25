# Streaming deduplication goldens

Status: **observed on a real Spark 4.2.0 run**. `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_dedup_goldens.py --version 4.2.0`; nothing in it is hand-edited. The run used classic
PySpark in local mode (`local[2]`, in-memory catalog, session time zone UTC, 2 shuffle partitions) inside the pinned
`apache/spark:4.2.0` image (digest in `bench/baselines/docker-compose.yml`), because the server has no JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_streaming_dedup_goldens.py --version 4.2.0'
```

`--only <text>` prints the runs whose id holds the text and writes nothing.

## What the file holds

- `runs`: one streaming query each, fed step by step. A step has its input rows (`k`, `t`, `v`) and the micro-batches
  Spark ran for it, each with the event-time statistics, the counters of the state operators (downstream first) and the
  rows it emitted. Event times are seconds after 2026-01-01 00:00:00 UTC; the watermark delay is 10 seconds unless the
  shape says otherwise.
- `support_matrix`: for every shape and output mode, whether the query starts, and the error when it does not.
- `batch_input`: the same calls on a batch DataFrame.

Shapes named `dd_*` use `dropDuplicates`, `ww_*` use `dropDuplicatesWithinWatermark`.

## Rules the run shows

1. The first row of a key is kept. Later rows of the key are dropped and counted in `numDroppedDuplicateRows`, in the
   same batch or a later one (`dd_key-basic`). Without a watermark, or with one whose event time is not in the key
   (`dd_key_wm`), state is never removed.
2. A row is late when its event time is at or below the late watermark, which is the watermark of the previous batch.
   Late rows count in `numRowsDroppedByWatermark`, not as duplicates. `dd_key_wm` drops them too.
3. Eviction runs after the rows of the batch: a row that meets an entry expiring in that same batch is a duplicate
   (`ww_key_wm-expiry-no-data-off`, `ww_key_wm-basic-no-data-off`). With no-data batches on, the entry has already gone
   and the row is emitted.
4. `dropDuplicatesWithinWatermark`: an entry expires at the event time of its first row plus the delay and is removed
   when that is at or below the watermark. Duplicates do not extend it, and the first row in batch order sets it, not
   the smallest time (`ww_key_wm-expiry`, key `o`). With no delay it expires at its own time (`ww_zero_delay-basic`).
5. `dropDuplicates` with the event time in the key (`dd_key_time_wm`, `dd_time_wm`, `dd_all_wm`, `distinct_wm`): an entry
   is removed when its time is at or below the watermark. With a window in the key (`dd_window_wm`) the window end is
   the time, for late rows and for eviction.
6. NULL keys are equal. A row with a NULL event time is never late. `dropDuplicates` never removes an entry with a NULL
   time. `dropDuplicatesWithinWatermark` reads a NULL time as the epoch, so the entry leaves at the next eviction
   (`ww_key_wm-nulls`, `ww_all_wm-nulls`). `window(t, ...)` drops a row with a NULL `t` before the dedup, so such a row is
   in none of the dedup's counts (`dd_window_wm-nulls`).
7. A window as the event time of `dropDuplicatesWithinWatermark` (`ww_window_wm-basic`) also gives entries that leave at
   the next eviction, whatever the window. Late rows are still found by the window end.
8. `0.0` and `-0.0` are one key, and all NaN values are one key (`dd_key-float`, `ww_key_wm-float`).
9. `distinct()` equals `dropDuplicates()` over all columns (`distinct_wm-basic`, `dd_all_wm-basic`). Column names ignore
   case (`dd_upper_case`), and naming one twice changes nothing (`dd_twice_named`). Update mode emits and stores the
   same rows as append mode (`dd_key_wm-update`, `ww_key_wm-update`).
10. An empty column list starts and then fails with `STREAM_FAILED` (`dd_empty_list-basic`, `ww_empty_list_wm-basic`).
11. Complete mode is refused with `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` unless an aggregate follows. An aggregate
    before a deduplication (`count_then_dd`) starts only in append mode. `ww_no_wm` is refused because
    `dropDuplicatesWithinWatermark` needs a watermark, and an unknown column gives
    `UNRESOLVED_COLUMN_AMONG_FIELD_NAMES`.
12. On a batch DataFrame `dropDuplicatesWithinWatermark` is refused, with or without a watermark.
13. In a chain, dropped duplicates never reach the next operator. In `count_then_dd` the deduplication sees rows only
    when windows close, and stores and removes them in that batch. In `dd_then_dd` both operators evict by the same
    watermark.
