# krishiv

**The compute engine for machine-generated data: run Spark SQL and DataFrames embedded, vectorized on Arrow, no JVM.**

Krishiv runs inside your process: no cluster and no JVM. Queries follow Spark's SQL and DataFrame semantics and
error classes, execute vectorized on Apache Arrow, and return Arrow record batches.

```bash
cargo add krishiv futures
```

```rust
use std::sync::Arc;
use krishiv::arrow::array::{Int32Array, RecordBatch};
use krishiv::arrow::datatypes::{DataType, Field, Schema};
use krishiv::functions::col;
use krishiv::Session;

let session = Session::new()?;
let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![3, 1, 2]))]).unwrap();
session.register_batches("t", schema, vec![batch])?;

// DataFrames and SQL run on the same engine.
let top = session.table("t").order_by([col("a").desc()]).limit(2);
let rows: Vec<RecordBatch> = futures::executor::block_on(top.collect())?;
assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
# Ok::<(), krishiv::Error>(())
```

Actions are `async` and run on the session's own executor, so any runtime (or none, with
`futures::executor::block_on`) can await them.

<!-- whats-new:begin -->
## What's new in 0.3

- **Windows.** Krishiv builds and runs on Windows x86_64, with Windows wheels and a Windows `krishiv` CLI binary.
- **JavaScript and TypeScript.** The npm package `krishiv` runs SQL and DataFrames over Arrow, against a Krishiv server or with the engine embedded in your process, with Spark error classes on errors.
- **One-line install.** `curl -fsSL https://krishiv.ai/install.sh | sh` (and `install.ps1` on Windows) installs the `krishiv` binary after verifying its checksum.
- **Clients get their own Spark behaviour.** Each Spark Connect session follows the Spark release its client declares: a PySpark 3.5 client gets Spark 3.5 answers, with ANSI mode off by default.
- **More Spark 4.3.** Nanosecond timestamps, more `TIME` support, `NEAREST BY` joins, KLL and Tuple sketch functions, `count_min_sketch`, `information_schema`, `CREATE FUNCTION` with `USING PYTHON` and grouped-aggregate pandas and Arrow UDFs over windows (embedded Python).
- **Lakehouse tables.** `INSERT` into a Delta table by its path, merge-on-read `DELETE`, `UPDATE` and `MERGE` with deletion vectors, delta-spark's write options, and Iceberg maintenance procedures (`rewrite_data_files`, `remove_orphan_files`, `rewrite_manifests`).
- **Faster queries.** Shared computation of repeated CTEs, better runtime filters and eager aggregation, faster joins on small dimensions, faster Parquet decoding and regular expressions, and memory returned to the operating system when the engine is idle.
- **A smaller, safer container image.** The image now runs on distroless Debian 12.
<!-- whats-new:end -->

## Cargo features

Reserved features: `kafka`, `iceberg`, `cdc`, `connect`, `flight-sql`, `mcp`, `python`, `wasm-udf`, `celeborn`
and `mimalloc` are reserved names that enable no code yet. Naming them is safe.

## Speed

Benchmark results against Spark 4.2.0 on TPC-H-derived queries (not official TPC results) are published with their
method and numbers at <https://krishiv.ai/benchmarks>.

## Status

Alpha. The embedded batch core works; streaming, incremental views, Spark Connect and distributed execution are
still being built. There is no stable API yet. Python users: `pip install krishiv`.

## Links

- Website: <https://krishiv.ai>
- Documentation: <https://krishiv.ai/docs>
- Source and issues: <https://github.com/KrishivAI/krishiv-engine>
- Releases and changelog: <https://github.com/KrishivAI/krishiv-engine/releases>

Licensed under Apache-2.0. Apache Spark is a trademark of the Apache Software Foundation; Krishiv is not
affiliated with it.
