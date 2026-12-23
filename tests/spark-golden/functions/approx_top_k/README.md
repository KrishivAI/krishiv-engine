# `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_estimate`, `approx_top_k_combine`

`fixture.json` is what Spark 4.2.0 answers for the statements of `gen.py`: results (`str()` of the collected rows
and the schema), serialized sketches byte for byte (`hex`, or `sha2` for the large ones), and errors with their class,
SQLSTATE and message parameters. A Java error with no error class is recorded as `<exception class>: <message>`.
Two runs on 4.2.0 gave identical files. `fixture-4.3.0.json` is the same run on Spark 4.3.0. It differs in three
cases:

- cases 92 and 94 (`approx_top_k_estimate` of a hand-built struct): 4.2.0 fails with
  `java.lang.NegativeArraySizeException`, 4.3.0 with `PARSE_SYNTAX_ERROR` (42601);
- case 114 (`approx_top_k_accumulate(id % 300, 100)`, a sketch that purges): the sketch bytes differ. Both images
  ship `datasketches-java-6.2.0.jar`. Spark 4.2.0's bytes are the partial buffer merged into a fresh buffer by the
  final aggregate (the merge re-adds items in slot order and purges again); Spark 4.3.0's are the partial sketch
  unchanged (`purged_sketch_bytes_match_spark` in `crates/krishiv-functions/src/sketch/approx_top_k.rs` checks
  both). Without a purge or a collision the two give the same bytes.

Regenerate: `spark-submit gen.py fixture.json` inside `apache/spark:4.2.0` (run as the image's user; write to `/tmp`
in the container, then copy out).

## What the bytes depend on

Spark keeps the items in DataSketches' Java `ItemsSketch` (frequencies). Its `ReversePurgeItemHashMap` places an item
by its Java `hashCode()`, and the serialized sketch and the order of tied items follow those slots (Spark's own doc
example returns `0, 4, 1` for three items counted twice). The Rust `datasketches` 0.6.0 `frequencies` module hashes
with Murmur3 over Rust's `Hash`, so it does not give Spark's bytes or tie order; the Java map's placement has to be
ported.

## Not matched (docs/concepts/known-differences.md)

- Bad constant `k` / `maxItemsTracked` are refused at planning; Spark refuses them at the first buffer, so a grouped
  input with no rows answers no rows in Spark 4.2.0 and raises here.
- Window use (`approx_top_k(..) OVER (..)`) is `KRISHIV_UNSUPPORTED_FEATURE`; Spark 4.2.0 answers it.

## Spark sources (tag `v4.2.0`)

- `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/ApproxTopKAggregates.scala`:
  `ApproxTopK` (76), the argument checks (`checkK`, `checkMaxItemsTracked`, 191-218), `isDataTypeSupported` (227),
  `calMaxMapSize` (237), `createItemsSketch` / `genSketchSerDe` (246-276), `ApproxTopKAggregateBuffer` (335: the null
  count beside the sketch; `eval` 396 merges the NULL entry by count), `ApproxTopKAccumulate` (502),
  `ApproxTopKCombine` (727).
- `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ApproxTopKExpressions.scala`:
  `ApproxTopKEstimate`.
