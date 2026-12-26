# Tuple interop with Spark (E-SKETCH1)

- `fixture.json`: `gen.py` on Spark 4.2.0: `tuple_sketch_agg_{integer,double}` (lgNomEntries 8) over two sides of
  20,000 distinct keys that share half of them, with Spark's estimate and summary, alone and in a union, an
  intersection and a difference; and the bytes of empty sketches and empty differences (Tuple and Theta).
- `krishiv-compact.json`: sketches of the same data as earlier Krishiv builds stored them, not cut to the nominal
  size (281 to 436 entries). `reverse.json`: Spark 4.2.0 reading those bytes, alone and with its own sketch of the
  other side (`spark-submit gen.py reverse.json krishiv-compact.json` in `apache/spark:4.2.0`). Do not regenerate
  `krishiv-compact.json`: it checks that stored sketches still read. `datasketches` 0.6.0 wrote exactly these bytes
  too (engine code of commit 59da5507f).
- Krishiv's sketches now hold Spark's entries and theta for the same data, so the test compares them with
  `fixture.json`. Only the order of the entries in the bytes differs. To let Spark read the current bytes, run the test
  with `KRISHIV_TUPLE_INTEROP_DUMP=<path>` and give that file to `gen.py` as its second argument.
- Spark source, tag `v4.2.0`, under `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/`:
  estimate `tupleSketchEstimate.scala:57` and `:94`, summary `tupleSketchSummary.scala:80` and `:144`, union
  `tupleUnion.scala:369`, intersection `tupleIntersection.scala:275`, difference `tupleDifference.scala:198`, the
  aggregate's bytes `aggregate/tupleSketchState.scala:34`.
- Test: `crates/krishiv-session/tests/aggregate_tuple_sketches.rs`.
