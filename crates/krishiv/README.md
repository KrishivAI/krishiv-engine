# krishiv

**The compute engine for machine-generated data: run Spark SQL and DataFrames embedded, vectorized on Arrow, no JVM.**

Krishiv Data Engine runs inside your process: no cluster and no JVM. Queries follow Spark's SQL and DataFrame semantics and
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

- **Read-only sessions.** A Spark Connect or Flight SQL request with the header `x-krishiv-read-only: true` gets a session that only reads; every statement that changes state is refused, and each response says the header was applied.
- **Flight SQL bulk ingestion.** ADBC `adbc_ingest` (`CommandStatementIngest`) creates, appends to and replaces permanent or temporary tables, in bounded memory.
- **Krishiv Platform catalogs.** A declared Iceberg REST catalog can name `file://` locations under `krishiv.io.local.allowedRoots`, re-reads a token file for every request and can pass the statement's user with `option.actAsUser = true`.
- **Sorted-run aggregation on by default.** An aggregation grouped on the columns a Parquet file is sorted by runs without a hash table (`krishiv.exec.agg.sortedRuns`).
- **More Spark 4.3.** Spark 4.3.0's error wording under the default profile, and more of Spark 4.3's own test files pass.
- **Steadier under memory pressure.** Faster spilling of many small batches; a hash join under a tight budget spills in smaller slices instead of failing; a window read back from disk stays within its memory share.
- **Packaging.** The Python wheel carries the `LICENSE` and `NOTICE` files, and the npm package is `@krishivai/krishiv`.
<!-- whats-new:end -->

## Cargo features

`iceberg` (`krishiv::catalogs`), `connect` (`krishiv::connect`), `flight-sql` (`krishiv::flight_sql`), `kafka`
(`krishiv::kafka`, a preview) and `mcp` (`krishiv::mcp`) re-export the crate of that name; `delta`, `cloud`, `ui` and `full` add backends. The 0.3 names
`cdc`, `python`, `celeborn` and `mimalloc` did nothing and are removed in 0.4 (ADR 0066).

## Speed

Benchmark results against Spark 4.2.0 on TPC-H-derived queries (not official TPC results) are published with their
method and numbers at <https://krishiv.ai/benchmarks>.

## Status

Alpha. The embedded batch core and the single-node server (Spark Connect) work; streaming, incremental views and
distributed execution are still being built. There is no stable API yet. Python users: `pip install krishiv`.

## Links

- Website: <https://krishiv.ai>
- Documentation: <https://krishiv.ai/docs>
- Source and issues: <https://github.com/KrishivAI/krishiv-engine>
- Releases and changelog: <https://github.com/KrishivAI/krishiv-engine/releases>

Licensed under Apache-2.0. Apache Spark is a trademark of the Apache Software Foundation; Krishiv is not
affiliated with it.
