# Apache Iceberg verification fixtures

Vendored from [apache/iceberg-verification](https://github.com/apache/iceberg-verification) at
`3f83b79df5a93e046cc40dbbbe8955c4965de0f7`, under the Apache License 2.0 (`LICENSE`, `NOTICE`).
`reference-tables/` (without the Java generator) and `table-spec/partition-transforms/` are copied unchanged.

Run by `crates/krishiv-connectors-iceberg/src/iceberg_v0/conformance_tests.rs`. The metadata names files under
`/tmp/iceberg-verification/`; the test maps that prefix onto this folder through its own object store, so
nothing is written or rewritten.
