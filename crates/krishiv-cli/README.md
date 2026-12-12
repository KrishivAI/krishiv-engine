# krishiv-cli

The `krishiv` command-line binary of [Krishiv](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames
without the JVM. `cargo install krishiv-cli` builds the embedded CLI; `krishiv server` needs features, for example
`--features ui,flight-sql,connect,cloud,delta,catalog-iceberg-rest`. The prebuilt binaries on the
[releases page](https://github.com/KrishivAI/krishiv-engine/releases) include all of these. To use the engine from Rust
code, depend on the [`krishiv`](https://crates.io/crates/krishiv) crate instead.

<!-- whats-new:begin -->
## What's new in 0.3

- **Read-only sessions.** A Spark Connect or Flight SQL request with the header `x-krishiv-read-only: true` gets a session that only reads; every statement that changes state is refused, and each response says the header was applied.
- **Flight SQL bulk ingestion.** ADBC `adbc_ingest` (`CommandStatementIngest`) creates, appends to and replaces permanent or temporary tables, in bounded memory.
- **Krishiv Platform catalogs.** A declared Iceberg REST catalog can name `file://` locations under `krishiv.io.local.allowedRoots`, re-reads a token file for every request and can pass the statement's user with `option.actAsUser = true`.
- **Sorted-run aggregation on by default.** An aggregation grouped on the columns a Parquet file is sorted by runs without a hash table (`krishiv.exec.agg.sortedRuns`; TPC-H q18 at SF10 takes about 35% fewer cycles).
- **More Spark 4.3.** Spark 4.3.0's error wording under the default profile, and more of Spark 4.3's own test files pass.
- **Steadier under memory pressure.** Faster spilling of many small batches; a hash join under a tight budget spills in smaller slices instead of failing; a window read back from disk stays within its memory share.
- **Packaging.** The Python wheel carries the `LICENSE` and `NOTICE` files, and the npm package is `@krishivai/krishiv`.
<!-- whats-new:end -->

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
