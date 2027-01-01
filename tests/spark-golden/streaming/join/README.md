# Spark 4.2.0 and 4.3.0 stream-stream and stream-static joins (0.4 row S13, step 0)

Status: **observed on real Spark 4.2.0 and 4.3.0 runs**. `spark-<version>.json` is written whole by
`tests/scripts/gen_streaming_join_goldens.py --version <version>`; nothing in it is hand-edited. The 4.2.0 run used classic
PySpark in local mode (`local[2]`, in-memory catalog, session time zone UTC, 2 shuffle partitions) inside the pinned
`apache/spark:4.2.0` image (digest in `bench/baselines/docker-compose.yml`), because the server has no JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_streaming_join_goldens.py --version 4.2.0'
```

The 4.3.0 run (2026-12-28) is the same command with `--version 4.3.0` in
`apache/spark:4.3.0@sha256:3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63`.

The 4.3.0 run differs from the 4.2.0 run in these places only; `support_matrix` and `static_refresh` are the same:
- `stateOperators.numRowsRemoved` is higher in many batches (for example 7 where 4.2.0 reports 4, 3 or 0).
- The window-key joins' `lw` and `rw` output columns are nullable, and so are the struct keys in their `join_plan`.
- The `chain-join-join` error message carries the `[MULTIPLE_EVENT_TIME_COLUMNS]` prefix and its SQLSTATE.

The rules below were written from the 4.2.0 run. The runs `*-old-rows-*` and `*-held-back-*` (rules 19 to 21) are in
`spark-4.2.0.json` only: the 4.3.0 run is older than they are.

`--only <text>` runs only the scripted runs whose id contains the text and prints a summary (for debugging).

## What the file holds

- `conditions`: the join conditions by name, as SQL over the left `(lk, lt, lv)` and right `(rk, rt, rv)` columns.
  Both sides have a 10 s watermark unless a run says otherwise.
- `runs` (goldens 3-6, 8): scripted queries over JSON file sources, as in the S5 watermark goldens. Each step
  writes at most one file per side, then runs the query once with `trigger(availableNow=True)` from the same
  checkpoint. Per batch: `batchId`, `numInputRows`, the `eventTime` block, the join operator's `numRowsTotal`,
  `numRowsUpdated`, `numRowsRemoved`, `numRowsDroppedByWatermark`, and the rows emitted (`emitted`, sorted; a
  window is `start/end`). After each step, `join_plan` holds the join node of the executed plan; its
  `state cleanup [...]` part is the state watermark predicate Spark derived per side (golden 3). Checkpoint paths,
  run ids and expression ids (`#N`) are scrubbed. `schema` holds the output columns (name, `simpleString` type,
  nullable), the same for every batch, also one without rows. A run that fails holds the error instead.
- `support_matrix` (goldens 1-2): join type x condition x which side has a watermark x output mode, both sides
  streaming; and join type x which side is static x output mode. `started`, or the error from `start()`.
- `static_refresh` (golden 7): one running query (`processAllAvailable` per step) joining a stream to a static JSON
  path whose files change between batches.

Event times are seconds after 2026-01-01 00:00:00 UTC; the predicates in `join_plan` are microseconds since the
epoch (1767225600000000 is 2026-01-01 00:00:00).

## Rules the run shows

Support (goldens 1-2, `support_matrix`):
1. **Left anti between two streams is refused**, whatever the condition: `_LEGACY_ERROR_TEMP_3102` "LeftAnti joins
   with a streaming DataFrame/Dataset on the right are not supported" (runs `left_anti-*`). Left anti with a static
   right side is accepted.
2. Inner joins start with any condition and any watermark, including none (state then never expires: run
   `derive-equi_only`, cleanup `left = null, right = null`).
3. An outer or semi join starts when the state of its **preserved** side can expire: left outer and left semi need
   a bound on the left side derived from the right side's watermark (an interval with a watermark on the right or on
   both, `lt > rt - 8 s`, or a window key), right outer the mirror, full outer a bound on **either** side
   (`full_outer-lower_only`, `full_outer-upper_only`). Otherwise `_LEGACY_ERROR_TEMP_3102` "... without a watermark
   in the join keys, or a watermark on the nullable side and an appropriate range condition"
   (`left_outer-upper_only`, `right_outer-lower_only`; matrix rows with the watermark on the preserved side only).
4. Output modes: complete is refused for every join (`STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION`). With both
   sides streaming, update is accepted for inner and left semi joins and refused for outer joins; with a static side,
   update is accepted for every join type that starts.
5. Stream-static: full outer is refused; left outer and left semi/anti need the static side on the right, right
   outer on the left.

State watermark (golden 3, `join_plan` of `derive-*` and the other runs):
6. A two-sided interval gives a value predicate on both sides; a one-sided bound (`lt > rt - 8 s`) gives one on the
   bounded side only and `null` on the other, whose state never expires (`*-lower_only`, `*-upper_only`).
7. `lt = rt` and a window in the join key give **key** predicates (`derive-equal_time`, `*-window-key`).
   **A raw event-time key with a watermark on one side only still gives the key predicate on both sides**, at the
   global watermark, which is then that side's watermark (`derive-equal_time-wm-left`: `<= 00:00:20` after the left
   side reaches 30, where both watermarks give `<= 00:00:10`). Left, right and full outer joins on `lt = rt` start
   with the watermark on either side and are refused with none (`support_matrix` rows `equal_time`). A row of the
   side without a watermark that is already below the predicate is not dropped: a preserved side emits it
   null-extended in the batch it arrives in, without storing it (`right_outer-equal_time-wm-left` and
   `left_outer-equal_time-wm-right` batch 6, the `late` row).
8. A condition on `CAST(lt AS LONG)` derives the left bound but not the right (`derive-interval_cast_long`): the
   physical join reads the optimized condition, where `BETWEEN` is gone and the cast is a derived column without the
   watermark. The start check reads the analyzed condition, where `BETWEEN` remains and is solved on `lt` itself, so
   it bounds either side: the support matrix's `interval_cast_long` cells start a right outer join with only the
   left watermark, and refuse it with only the right one.
9. A condition with no time part (`lv <> rv`) gives no predicate on either side.

Per-batch behaviour (goldens 4-6, `runs`):
10. Matches are emitted in the batch where the second row arrives, whichever side it is on.
11. Outer null rows appear in the no-data batch that moves the watermark past the row's bound (`left_outer-interval`
    batch 5: `nol` at 16 s once the watermark is 48 s).
12. **Left semi emits a left row once, at its first match, and removes it from state** (`left_semi-interval` batch 4
    has `numRowsRemoved` 1; `left_semi-matched-twice` emits `a` once for two matching right rows).
13. Late rows (below the watermark of the previous batch) are dropped before the probe and counted in
    `numRowsDroppedByWatermark` (`inner-interval` batch 6: 2).
14. **NULL `=` keys on a preserved side are stored and null-extended at eviction** (`left_outer-nulls` batch 3,
    `right_outer-nulls` batch 3); on a side that is not preserved they never appear. `<=>` matches NULL with NULL
    (`inner-null-safe-key`).
15. **A row with a NULL event time is never null-extended**, and is not late (`t <= watermark` is NULL). The rest
    depends on where its event-time column is used:
    - in a window key (`window(t)`): dropped on every side, before the join (`*-window_key-null-time`);
    - in a time conjunct or as the raw `lt = rt` key: on a side that is not preserved, dropped before the join (an
      inferred `isnotnull` filter; `numInputRows` still counts it in `inner-equal_time-null-time` batch 0, 4 rows, 3
      stored); on a preserved side **stored, matching nothing and never evicted**, so it stays in `numRowsTotal` for the
      life of the query (`left_outer-nulls` and `left_outer-equal_time-null-time` end one row above their inner runs);
    - in no time conjunct (`lk = rk`, `lv <> rv` with watermarks): stored and matched by key in every epoch
      (`inner-equi_only-null-time` batches 0 and 1, `inner-non_time_residual-null-time`); an outer join there is refused
      (rule 3, `left_outer-equi_only-null-time`).
16. **A one-sided predicate (`lv = 'keep'`) that a preserved row fails null-extends it in the same batch, and the
    row is not stored** (`left_outer-one-sided-pred` batch 0, `numRowsTotal` 2).
17. Duplicate (key, event time) rows all match and are all kept (`*-duplicates`).
18. Chains: join then window aggregate runs in append mode (`chain-join-agg`). Join then join fails at run time
    while the first join's output keeps both `lt` and `rt` (`STREAM_FAILED`, "More than one event time columns",
    `chain-join-join`) and runs when one is dropped (`chain-join-join-one-time`).

Old rows on `lt = rt` when only one side has a watermark (runs `*-old-rows-wm-{left,right}`), and rows that arrive at the
watermark that evicts them (`*-held-back-wm-{both,left,right}`; their `wm` key names the sides with a watermark):
19. **A row of the side without a watermark finds no row that an earlier batch evicted**: Spark evicts row by row, at
    exactly the key predicate. Krishiv evicts whole buckets, so it skips the evicted rows that are still in a kept bucket.
20. A row that arrives already below its state predicate still matches the rows of its own batch and those not yet
    evicted, but is not stored, unless it is an unmatched row of a right or full outer join's right side.
21. **A left semi join does not return a left row whose only match expires in the batch both arrive in**
    (`left_semi-held-back-*`, left row `c`). Left semi reads the right side first; as rule 20 does not store its
    expiring row, the left row that arrives in the same batch finds no match, though it would in Spark's own inner join
    and in a batch query. Krishiv does the same, whichever side's rows it reads first.

Stream-static (golden 7, `static_refresh`):
22. **A file added to the static path after the query started is not seen** (step 2: `b` still null-extended); a
    file rewritten in place **is** read with its new content (step 3: `v2`). The file listing is fixed at the start;
    the contents are read every batch.
