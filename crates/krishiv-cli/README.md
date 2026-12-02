# krishiv-cli

The `krishiv` command-line binary of [Krishiv](https://krishiv.ai), a Spark alternative in Rust: Spark SQL and DataFrames
without the JVM. `cargo install krishiv-cli` builds the embedded CLI; `krishiv server` needs features, for example
`--features ui,flight-sql,connect,cloud,delta,iceberg,catalog-iceberg-rest`. The prebuilt binaries on the
[releases page](https://github.com/KrishivAI/krishiv-engine/releases) include all of these. To use the engine from Rust
code, depend on the [`krishiv`](https://crates.io/crates/krishiv) crate instead.

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
