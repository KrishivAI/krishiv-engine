# krishiv-cli

The `krishiv` command-line binary of [Krishiv](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames
without the JVM. `cargo install krishiv-cli` builds the embedded CLI; `krishiv server` needs features, for example
`--features ui,flight-sql,connect,cloud,delta,iceberg,catalog-iceberg-rest`. The prebuilt binaries on the
[releases page](https://github.com/KrishivAI/krishiv-engine/releases) include all of these. To use the engine from Rust
code, depend on the [`krishiv`](https://crates.io/crates/krishiv) crate instead.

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

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
