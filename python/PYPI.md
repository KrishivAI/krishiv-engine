# Krishiv

**The compute engine for machine-generated data: PySpark and Spark SQL without the JVM.**

Krishiv runs Spark SQL and a PySpark-style DataFrame API inside your Python process. No cluster, no JVM, no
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

- **Windows.** Krishiv builds and runs on Windows x86_64, with Windows wheels and a Windows `krishiv` CLI binary.
- **JavaScript and TypeScript.** The npm package `krishiv` runs SQL and DataFrames over Arrow, against a Krishiv server or with the engine embedded in your process, with Spark error classes on errors.
- **One-line install.** `curl -fsSL https://krishiv.ai/install.sh | sh` (and `install.ps1` on Windows) installs the `krishiv` binary after verifying its checksum.
- **Clients get their own Spark behaviour.** Each Spark Connect session follows the Spark release its client declares: a PySpark 3.5 client gets Spark 3.5 answers, with ANSI mode off by default.
- **More Spark 4.3.** Nanosecond timestamps, more `TIME` support, `NEAREST BY` joins, KLL and Tuple sketch functions, `count_min_sketch`, `information_schema`, `CREATE FUNCTION` with `USING PYTHON` and grouped-aggregate pandas and Arrow UDFs over windows (embedded Python).
- **Lakehouse tables.** `INSERT` into a Delta table by its path, merge-on-read `DELETE`, `UPDATE` and `MERGE` with deletion vectors, delta-spark's write options, and Iceberg maintenance procedures (`rewrite_data_files`, `remove_orphan_files`, `rewrite_manifests`).
- **Faster queries.** Shared computation of repeated CTEs, better runtime filters and eager aggregation, faster joins on small dimensions, faster Parquet decoding and regular expressions, and memory returned to the operating system when the engine is idle.
- **A smaller, safer container image.** The image now runs on distroless Debian 12.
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
