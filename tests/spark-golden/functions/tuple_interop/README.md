# Tuple interop with Spark (E-SKETCH1)

- `fixture.json`: `gen.py` on Spark 4.2.0: `tuple_sketch_agg_{integer,double}` (lgNomEntries 8) over two sides of
  20,000 distinct keys that share half of them, with Spark's estimate and summary, alone and in a union, an
  intersection and a difference; and the bytes of empty sketches and empty differences (Tuple and Theta).
- `krishiv-compact.json`: Krishiv's compact sketches of the same data (written by the test with
  `KRISHIV_TUPLE_INTEROP_DUMP=<path>`). `reverse.json`: Spark 4.2.0 reading those bytes, alone and with its own sketch
  of the other side. Regenerate: run the test with the dump variable, then
  `spark-submit gen.py reverse.json krishiv-compact.json` in `apache/spark:4.2.0`.
  The dump run still makes every check, so when Krishiv's bytes have changed it writes the file and then fails until
  both files are regenerated.
- `datasketches` 0.6.0 wrote exactly the bytes of `krishiv-compact.json` (compared with the same test's dump, engine
  code of commit 59da5507f), so that file also checks that sketches stored before the 0.7 upgrade still read. If the
  bytes ever change, keep the old file beside the new one.
- Krishiv and Spark cut a full table at different rows, so they keep a different theta for the same data and their
  estimates differ within the sketch's error. What is exact: either engine's answers from the same bytes.
- Spark source, tag `v4.2.0`, under `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/`:
  estimate `tupleSketchEstimate.scala:57` and `:94`, summary `tupleSketchSummary.scala:80` and `:144`, union
  `tupleUnion.scala:369`, intersection `tupleIntersection.scala:275`, difference `tupleDifference.scala:198`, the
  aggregate's bytes `aggregate/tupleSketchState.scala:34`.
- Test: `crates/krishiv-session/tests/aggregate_tuple_sketches.rs`.
