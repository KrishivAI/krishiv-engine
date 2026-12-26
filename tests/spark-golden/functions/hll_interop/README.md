# HLL interop with Spark (P3-T086, design §4)

- `fixture.json`: `gen.py` on Spark 4.2.0: `hll_sketch_agg` (lgK 12) over 100,000 distinct `int`, `bigint`,
  `string` and `binary` values (estimation mode), with Spark's printed `hll_sketch_estimate`.
- `krishiv-compact.json`: Krishiv's compact sketch of the same data (written by the test with
  `KRISHIV_HLL_INTEROP_DUMP=<path>`). `reverse.json`: Spark 4.2.0 reading those bytes: the same estimate alone and
  unioned with its own sketch. Regenerate: run the test with the dump variable, then
  `spark-submit gen.py reverse.json krishiv-compact.json` in `apache/spark:4.2.0`.
  The dump run still makes every check, so when Krishiv's bytes have changed it writes the file and then fails until
  both files are regenerated.
- `krishiv-compact-0.6.json`: the same sketches as Krishiv wrote them with `datasketches` 0.6.0. Never regenerate it:
  it checks that sketches stored before the 0.7 upgrade still read.
- Spark source, tag `v4.2.0`, under `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/`:
  estimate `datasketchesExpressions.scala:57` (rounded), union `datasketchesExpressions.scala:128-131`, the
  aggregate's bytes `aggregate/datasketchesAggregates.scala:190`.
- Test: `crates/krishiv-session/tests/aggregate_hll_sketches.rs` `spark_written_estimation_mode_sketches_agree_with_krishivs`.
- `hll.sql` #10 stays a known failure: `CAST(X'C1' AS STRING)` makes invalid UTF-8, which Krishiv's string carrier
  cannot hold.
