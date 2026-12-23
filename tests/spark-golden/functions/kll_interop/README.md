# KLL interop with Spark (E-SKETCH1)

- `fixture.json`: `gen.py` on Spark 4.2.0: `kll_sketch_agg_{bigint,float,double}` over 100 values (every value kept)
  and 20,000 values (compacted), with Spark's n, quantiles and ranks.
- `krishiv-compact.json`: Krishiv's sketches of the same data (written by the test with
  `KRISHIV_KLL_INTEROP_DUMP=<path>`). `reverse.json`: Spark 4.2.0 reading those bytes, alone and merged with its own.
  Regenerate: run the test with the dump variable, then `spark-submit gen.py reverse.json krishiv-compact.json` in
  `apache/spark:4.2.0`.
  The dump run still makes every check, so when Krishiv's bytes have changed it writes the file and then fails until
  both files are regenerated.
- `krishiv-compact-0.6.json`: the same sketches as Krishiv wrote them with `datasketches` 0.6.0
  (the same test's dump, engine code of commit 59da5507f). Never regenerate it: it checks that sketches stored before
  the 0.7 upgrade still read and merge.
- Below `k` both engines keep every value, but Krishiv stores them in another order than Spark, so `hex` differs from
  Spark's there too (same length and header).
- A compaction keeps a random half of the items, so the two engines' sketches of 20,000 values never have the same
  bytes. What is exact: either engine's answers from the same bytes. The rest is held to the rank error of k.
- Spark source, tag `v4.2.0`, under `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/`
  (the `BIGINT` lines; `FLOAT` and `DOUBLE` follow each in the same file):
  - count: `kllExpressions.scala:145`, `getN()`;
  - quantile: `kllExpressions.scala:345`, `getQuantile(rank)`;
  - rank: `kllExpressions.scala:541`, `getRank(quantile)`;
  - merge: `kllExpressions.scala:239-242`; the aggregate's bytes: `aggregate/kllAggregates.scala:160`.

  Spark passes no search criterion, so `datasketches-java` 6.2.0 (`pom.xml:222`) applies its default. The fixture
  shows that it is the inclusive one: the smallest value has rank 1/n, not 0 (`0.01` of 100 values, `5.0E-5` of
  20,000), the largest has rank 1.0, and the quantile of rank 0.0 is the smallest value.
- Test: `crates/krishiv-session/tests/aggregate_kll_sketches.rs`.
