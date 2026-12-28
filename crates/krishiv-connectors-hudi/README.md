# krishiv-connectors-hudi

An internal crate of [Krishiv](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames without the JVM.
It reads and writes Apache Hudi tables for the engine. Its API is not stable and can change in any release.

The published crate has no Hudi code by default: that code needs a fork of `hudi-core` which is not on crates.io,
so Hudi support requires a build from the repository (feature `hudi`).

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
