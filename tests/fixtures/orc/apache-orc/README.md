# Apache ORC example files

Three files from the `examples/` directory of [Apache ORC](https://github.com/apache/orc)
(Apache License 2.0), unchanged:

| File | SHA-256 | What it covers |
| --- | --- | --- |
| `TestOrcFile.test1.orc` | `03827180c09f7d3933f7e5d3d504f5b60d93958651473d60ee220c9aace8bea0` | every primitive type, a struct of a list of structs, a list and a map; 2 rows |
| `TestOrcFile.testStripeLevelStats.orc` | `d8a997d7a2d4ff2fe72938df827d930e1765b65f0dca1e6ed4d5f3894b765395` | several stripes (split ownership, row positions) |
| `TestOrcFile.testUnionAndTimestamp.orc` | `8e095079a5aa8e39f86207b5db629562caed2b6c694598bc4d4a9dbca2ca2b6c` | a union of int and string, timestamps, decimal(38,18); 5,077 rows, the first stripe 5,000 |

Read by `crates/krishiv-io/src/orc/format_tests.rs` and the stripe decoder tests in `orc/array_decoder/mod.rs`. Spark-written files and their goldens come from a
Spark run (F7 goldens step), not from here.
