# KLL interop with Spark (E-SKETCH1)

- `fixture.json`: `gen.py` on Spark 4.2.0: `kll_sketch_agg_{bigint,float,double}` over 100 values (every value kept)
  and 20,000 values (compacted), with Spark's n, quantiles and ranks.
- `krishiv-compact.json`: Krishiv's sketches of the same data (written by the test with
  `KRISHIV_KLL_INTEROP_DUMP=<path>`). `reverse.json`: Spark 4.2.0 reading those bytes, alone and merged with its own.
  Regenerate: run the test with the dump variable, then `spark-submit gen.py reverse.json krishiv-compact.json` in
  `apache/spark:4.2.0`.
- `krishiv-compact-0.6.json`: the same sketches as Krishiv wrote them with `datasketches` 0.6.0
  (the same test's dump, engine code of commit 59da5507f). Never regenerate it: it checks that sketches stored before
  the 0.7 upgrade still read and merge.
- Below `k` both engines keep every value, but Krishiv stores them in another order than Spark, so `hex` differs from
  Spark's there too (same length and header).
- A compaction keeps a random half of the items, so the two engines' sketches of 20,000 values never have the same
  bytes. What is exact: either engine's answers from the same bytes. The rest is held to the rank error of k.
- Test: `crates/krishiv-session/tests/aggregate_kll_sketches.rs`.
