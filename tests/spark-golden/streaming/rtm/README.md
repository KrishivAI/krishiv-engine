# Spark streaming Real-Time Mode: 4.2.0 and the 4.3.0 preview column (0.4 row S17, P4-T009)

Observed on real Spark runs against a Kafka broker; `spark-<version>.json` is written whole by
`tests/scripts/gen_streaming_rtm_goldens.py` (usage in its docstring). `beyond.json` is hand-written: the tests owed for what
Krishiv's continuous profile does beyond Spark. Source lines are at tag v4.2.0, commit 32f7299; no line is claimed for 4.3.0.

`ran` means Spark accepted the plan and completed an epoch. The Kafka source starts at the default `latest` offset, after the
record written before `start`, so the epoch may hold no rows: a `ran` case does not show that a row went through a stateful
operator or a join.

## Rules the 4.2.0 run shows

With `rt/` = `sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/`:

1. **Update output mode only**: `catalyst/analysis/UnsupportedOperationChecker.scala:643-646` under
   `sql/catalyst/src/main/scala/org/apache/spark/sql/`.
2. **The source must implement `SupportsRealTimeMode`**, which rejects the rate and file sources
   (`rt/MicroBatchExecution.scala:341-349,1049-1053`).
3. **Each source may appear once**: a union of identical sources is refused
   (`rt/MicroBatchExecution.scala:387-391`).
4. **Physical operators are an allowlist** (`rt/RealTimeModeAllowlist.scala:36-59`). It has the broadcast hash join and no
   aggregate, shuffle, state-store or stream-stream join operator, hence the rejections of aggregation, `dropDuplicates`
   and stream-stream joins. The sink has its own allowlist (`rt/RealTimeModeAllowlist.scala:88-97`).
