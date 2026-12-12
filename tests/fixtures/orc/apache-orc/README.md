# Apache ORC example files

Files from the `examples/` directory of [Apache ORC](https://github.com/apache/orc)
(Apache License 2.0), unchanged:

| File | SHA-256 | What it covers |
| --- | --- | --- |
| `TestOrcFile.test1.orc` | `03827180c09f7d3933f7e5d3d504f5b60d93958651473d60ee220c9aace8bea0` | every primitive type, a struct of a list of structs, a list and a map; 2 rows |
| `TestOrcFile.testStripeLevelStats.orc` | `d8a997d7a2d4ff2fe72938df827d930e1765b65f0dca1e6ed4d5f3894b765395` | several stripes (split ownership, row positions) |
| `TestOrcFile.testUnionAndTimestamp.orc` | `8e095079a5aa8e39f86207b5db629562caed2b6c694598bc4d4a9dbca2ca2b6c` | a `uniontype` column: refused, as Spark 4.2.0 refuses it |
| `TestOrcFile.testTimestamp.orc` | `cfd4df40570d633a98ff0a1e4d294eca5bffd38326f52b6e727fb6339858662c` | a timestamp root (not a struct): refused |
| `TestOrcFile.emptyFile.orc` | `ce3d39efd750057845ec9b81f99a6192643cd726cba3a09ae333d5e075e82266` | no rows; nested schema |
| `over1k_bloom.orc` | `e2b38d20d3371c215eff112cfda9171b9e2c222666a041ffcecbf8505dbc0165` | every primitive Spark type, Bloom filters, timestamps |
| `TestOrcFile.testPredicatePushdown.orc` | `9e0aa4e02e4d1e38ec6bc08499436fe970d25d6e637a29a39d1351cf5034457a` | int and string, several row groups |
| `orc_index_int_string.orc` | `a79ae1d84b7d3e9f34f111fd23354259402ca7fb69f49d9386e08286aa968ec6` | int and string with row indexes |
| `decimal.orc` | `5b9715d9674bcb83ab4939ddfd0bf99eda611b84dc07e3321b8529445c12c496` | decimal(10,5) |
| `TestOrcFile.testDate1900.orc` | `9d8b1562150618e2fcd201e3dfbb22fef5f4761f10848312794e2c1e336275e3` | timestamps and dates in 1900 (America/Los_Angeles writer zone) |
| `TestStringDictionary.testRowIndex.orc` | `4e33cca24df5751770252cb24a2545b1aad6f41d3d26478806add8253c0bc812` | dictionary strings, many row groups |
| `TestOrcFile.testStringAndBinaryStatistics.orc` | `788cd6afa3fd5e0df45ac905245af2b2a2f7067252897f8ecb50ae4e8cf66969` | binary and string with nulls |
| `orc_split_elim_new.orc` | `9aaa431c77b0a385a5dcac3e4e8660f3b58440dc15af4436c861e57eb60068a0` | bigint, string, double, decimal(16,6), timestamps around 1970 |

`expected/` holds, unchanged, Apache ORC's printed rows of eight of them (`examples/expected/*.jsn.gz`),
from commit `b16842897e23167e63bd52f87b5297ca05739e69`. Spark 4.2.0 on a UTC JVM reads the same values (a
timestamp as the writer's wall clock read in UTC: `testDate1900` row 0 is `unix_micros` -2198229903900000),
checked by hand with `spark.read.orc` on 2026-12-12.

Read by `crates/krishiv-io/src/orc/format_tests.rs` and `apache_tests.rs`. Spark-written files and their goldens come from a
Spark run (F7 goldens step), not from here.
