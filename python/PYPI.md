# Krishiv Data Engine

**The compute engine for machine-generated data: PySpark and Spark SQL without the JVM.**

Krishiv Data Engine runs Spark SQL and a PySpark-style DataFrame API inside your Python process. No cluster, no JVM, no
server to start. Execution is vectorized on Apache Arrow, and results come back as Arrow tables you can hand to
pandas, Polars or DuckDB without copying.

## Install

```bash
pip install krishiv
```

Needs Python 3.11 or newer. `pyarrow` is installed with it. For `toPandas()` add the extra:
`pip install "krishiv[pandas]"`.

## 30-second example

```python
import krishiv
from krishiv.sql import functions as F

spark = krishiv.session()  # a PySpark-style SparkSession, in process

spark.sql("SELECT 1 AS answer").show()

df = spark.sql("SELECT * FROM VALUES ('east', 10.0), ('west', 20.0), ('east', 5.5) AS t(region, amount)")
df.groupBy("region").agg(F.sum("amount").alias("revenue")).orderBy("region").show()

table = df.toArrow()  # a pyarrow.Table; also pa.table(df), polars.DataFrame(df), duckdb.from_arrow(df)
```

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

## What works

- Batch Spark SQL and DataFrames, in process, over Arrow. `krishiv.sql` mirrors `pyspark.sql`
  (import paths and signatures); errors in `krishiv.errors` carry Spark's error classes.
- Spark's function library, with Spark's results (hashing, casts, null handling and error behaviour follow Spark),
  and Spark 4.3 as the default profile.
- Parquet, and Delta Lake tables (read, `INSERT`, `DELETE`, `UPDATE`, `MERGE`); Iceberg tables are read-only.
  `EXPLAIN` and `EXPLAIN ANALYZE` with per-operator rows, time and memory.
- `krishiv.start_local()` starts a Spark Connect server in your process, so a stock PySpark client can connect to it.
- Python UDFs (scalar, pandas, Arrow, grouped, window and table functions) run in sandboxed worker processes.
- `krishiv.testing`: `assertDataFrameEqual` and a pytest fixture, to run your PySpark tests without a JVM.

Streaming, incremental views and distributed execution are not included yet. The API is not stable before 1.0.

## Speed

Benchmark results against Spark 4.2.0 on TPC-H-derived queries (not official TPC results) are published with their
method, queries and raw numbers at <https://krishiv.ai/benchmarks>.

## Supported CPUs

The default wheels need an x86-64-v3 CPU (Intel Haswell, 2013, or AMD Zen and newer) or, on arm64, Armv8.2 (AWS
Graviton2, Apple silicon). On an older x86-64 CPU install `krishiv-compat` instead: the same package and the
same `import krishiv`, built for the plain x86-64 baseline (Linux only). Install one of the two, not both.

## Links

- Website: <https://krishiv.ai>
- Documentation: <https://krishiv.ai/docs>
- Benchmarks: <https://krishiv.ai/benchmarks>
- Source and issues: <https://github.com/KrishivAI/krishiv-engine>
- Releases and changelog: <https://github.com/KrishivAI/krishiv-engine/releases>

Krishiv is licensed under Apache-2.0. Apache Spark is a trademark of the Apache Software Foundation; Krishiv is
not affiliated with it.
