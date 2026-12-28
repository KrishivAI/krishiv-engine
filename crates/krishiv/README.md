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

- **A Spark Connect server.** `krishiv server` answers Spark Connect from a stock PySpark client (`pip install pyspark-client`): queries, DataFrame writes, `spark.catalog`, caching, artifacts, reattachable results and interrupts.
- **Arrow Flight SQL.** In the Docker image the same port serves Flight SQL, so ADBC and Arrow JDBC drivers run statements and prepared statements.
- **Lakehouse tables** (Delta is in the Docker image, the release binary and the Python wheels; Iceberg, with its REST catalogs, is in the Docker image and the release binary, see What each artifact includes).
- **Security and access control.** TLS and client certificates; OIDC token settings exist but no released build enables the `oidc` feature; server access by token role or an external policy service (`GRANT` and `REVOKE` work in Rust library sessions only, not in `krishiv server`; row filters and column masks are planned); confined file paths; trusted impersonation for a front end acting for a user.
- **Python UDFs in worker processes.** Scalar, pandas, Arrow, grouped, cogrouped and window UDFs, and table-function UDFs (registered from an embedded Rust session only; Python and Spark Connect clients cannot register one yet), run in sandboxed worker processes, kept apart per tenant.
- **Operate it.** Workload management with resource groups, draining on SIGTERM, an admin API, `krishiv doctor`, query history with partition advice, and a console with catalog, SQL editor, sessions and plan pages.
- **More Spark.** Many Spark 4.3 functions and syntax (`ASOF JOIN`, `TIME`, metric views, `JSON_TABLE`), the Python Data Source API (embedded sessions, not over Spark Connect), Avro and Protobuf functions, and a golden-test pass rate of about 90% against Spark 4.3.0.
<!-- whats-new:end -->

## Cargo features

`iceberg` (`krishiv::catalogs`), `connect` (`krishiv::connect`), `flight-sql` (`krishiv::flight_sql`), `kafka`
(`krishiv::kafka`, a preview) and `mcp` (`krishiv::mcp`) re-export the crate of that name; `delta`, `cloud`, `ui` and `full` add backends. The 0.3 names
`cdc`, `python`, `celeborn` and `mimalloc` did nothing and are removed in 0.4 (ADR 0066).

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
