# State reader goldens

Status: **observed on a real Spark 4.2.0 run**. `spark-4.2.0.json` is written whole by
`tests/scripts/gen_streaming_state_reader_goldens.py --version 4.2.0`; nothing in it is hand-edited. The run used
classic PySpark in local mode inside the pinned `apache/spark:4.2.0` image (digest in
`bench/baselines/docker-compose.yml`), because the server has no JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_streaming_state_reader_goldens.py --version 4.2.0'
```

`crates/krishiv-stream/src/state_read/tests/goldens.rs` replays the `rows-*` cases of one operator, the `options`
case, and the `state-metadata` reads of every operator but the session window.

## What the file holds

Every case but `metadata-*` runs a deduplication over three batches and reads its checkpoint with `format("statestore")` and
`format("state-metadata")`. Event times are seconds after 2026-01-01 00:00:00 UTC; the watermark delay is 10 seconds.

- `rows-*`: the state after each batch, per shape of the key: `dropDuplicates` on a column, with the event time, on all
  columns and with a window; `dropDuplicatesWithinWatermark` on a column and on all columns; two operators in a chain.
- `second-operator`, `options`, `paths`, `retention`, `columns-and-filters`: the options, the ways to give the path,
  the batches that retention removed, and a query over the source.
- `metadata-options`: the options of `state-metadata` and queries over it.
- `metadata-<operator>`: the same batches through a query without state, an aggregate, a session window, a join, a limit,
  and an aggregate after a deduplication.

Rows are written with `to_json`, which leaves a NULL field out.

## Rules the run shows

1. The columns are `key`, `value` and `partition_id`, all nullable. The value of `dropDuplicates` is
   `struct<__dummy__: void>`, that of `dropDuplicatesWithinWatermark` is `struct<expiresAtMicros: bigint NOT NULL>`.
   A window in the key stays one struct column, which is not nullable.
2. Without `batchId` the newest committed batch is read. A batch that is not committed yet, or that retention removed, is
   `STDS_COMMITTED_BATCH_UNAVAILABLE`, and so is a folder that is empty or does not exist. An empty folder stays empty.
3. `storeName` other than `default` is taken for the name of a state variable, so on a deduplication the error names
   `stateVarName`. Blanks around a store's name do not count.
4. A number that cannot be read fails with Java's `NumberFormatException`, which has no error class. `+1` is a number,
   ` 1 ` is not.
5. Option names ignore case and unknown options are ignored. The values of `joinSide` do not ignore case.
6. No path, and more than one path, is `STDS_REQUIRED_OPTION_UNSPECIFIED`. A schema given by the user is refused.
7. `state-metadata` has one row per operator and store. Without a path `load()` succeeds and only a later action fails; a
   folder that is empty or does not exist gives no rows.
8. `state-metadata` names a store `default`, except for a stream-stream join, which has two stores per side.
   `numPartitions` is the configured number also for an operator without a key. `minBatchId` and `maxBatchId` are the
   oldest and the newest entry of `commits/`.
9. `state-metadata` reads `batchId` only when an action runs, and for these operators it changes nothing but that a text
   that is not a number fails. The column `_numColsPrefixKey` is hidden: `*` leaves it out. It is 0, and for a session
   window the number of its keys.
