# krishiv-assistant

An internal crate of [Krishiv](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames without the JVM.
It holds the data assistant's tools and the checks in front of them. It is not on crates.io; its API is not stable and can
change in any release. What its tools answer goes to the model provider, and the model can read the session's variables. For the engine use [`krishiv`](https://crates.io/crates/krishiv).

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
