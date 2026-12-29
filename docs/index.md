---
description: "Krishiv Data Engine is a Rust-native, Spark-compatible engine for batch SQL and DataFrames, in process and with no JVM."
---

# Krishiv Data Engine documentation

Krishiv Data Engine is a Rust-native, Apache Spark-compatible compute engine for batch SQL and DataFrames.

- **Your PySpark code, UDFs included, runs on Krishiv.** DataFrames, Spark SQL, Python `@udf`, `pandas_udf` and
  `applyInPandas` keep working: you change the imports and the line that creates the session. What is not supported
  yet is listed in [compatibility](concepts/compatibility.md) and [known differences](concepts/known-differences.md).
- **`pip install krishiv` runs in your Python process.** No server to start, no cluster, no JVM: one vectorized,
  Arrow-native engine inside the program that calls it.
- **Delta Lake and Apache Iceberg tables.** Delta tables are read and written, including `MERGE`, `UPDATE` and
  `DELETE`; Iceberg tables are read from a REST catalog. See [lakehouse tables](guides/lakehouse-tables.md).

> **Krishiv 0.3 adds a server.** In-process batch SQL and DataFrames from Python and Rust, plus `krishiv server`: Spark
> Connect, Arrow Flight SQL and a web console from one process. Streaming, incremental views and distributed execution
> are not in this release. The APIs are not stable yet.

## Install

Krishiv is on PyPI: `pip install krishiv`. The [Quickstart](get-started/quickstart.md) has the steps.
You can also build the wheel from the repository (`maturin build` in `python/`).

## Where to start

**[Quickstart: your first query](get-started/quickstart.md)**

- **Start:** [Get started](get-started/index.md) installs Krishiv and runs a first query.
- **Guides:** [Guides](guides/index.md) for one task each.
- **Reference:** [Reference](reference/index.md): the [SQL language](reference/sql/index.md) and
  [functions](reference/sql/functions/index.md), the [Python package](reference/python-package.md) and
  [API](reference/python/index.md), every [setting](reference/config/index.md) and
  [error class](reference/errors/index.md), metrics and query profiles.
- **Concepts:** [Concepts](concepts/index.md): what is [supported](concepts/compatibility.md) against Spark and the
  [known differences](concepts/known-differences.md).
- **Coming from Spark:** [Migrate a PySpark job](guides/pyspark-migration.md).
- **What changed:** [Releases](releases/index.md).
