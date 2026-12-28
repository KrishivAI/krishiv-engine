# krishiv-cli

The `krishiv` command-line binary of [Krishiv Data Engine](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames
without the JVM. `cargo install krishiv-cli` builds the embedded CLI; `krishiv server` needs features, for example
`--features ui,flight-sql,connect,cloud,delta,catalog-iceberg-rest`. The prebuilt binaries on the
[releases page](https://github.com/KrishivAI/krishiv-engine/releases) include all of these. To use the engine from Rust
code, depend on the [`krishiv`](https://crates.io/crates/krishiv) crate instead.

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

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
