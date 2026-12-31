# krishiv-assistant

An internal crate of [Krishiv](https://krishiv.ai), the compute engine for machine-generated data: Spark SQL and DataFrames without the JVM.
It holds the data assistant's tools and the checks in front of them. It is not on crates.io; its API is not stable and can
change in any release. What its tools answer goes to the model provider, and the model can read the session's variables. For the engine use [`krishiv`](https://crates.io/crates/krishiv).

## Ask a question

`BusinessAgent` answers a question in plain words from metric views and the tables you name. The answer comes with the SQL
that produced it. [`examples/business_agent.rs`](examples/business_agent.rs) asks one question about a small shop:

```bash
ANTHROPIC_API_KEY=... cargo run -p krishiv-assistant --example business_agent -- <model> "What was revenue on 2 January?"
```

- There is no default provider. The question, the names and types of the tables and the rows of each result go to the one you choose.
- A query on any other table, or one that calls a function you defined, is refused before it runs. When the tables cannot answer, the agent says so.
- Each question has limits on model calls, cost and bytes scanned (`BusinessLimits`). A provider that reports no price is
  not held by the cost limit; `BusinessAnswer::cost_unknown` says so.
- It is checked that a query ran, not that the text repeats its numbers correctly. Show the SQL with the answer.

[Website](https://krishiv.ai) · [Documentation](https://krishiv.ai/docs) · [Source](https://github.com/KrishivAI/krishiv-engine) · Apache-2.0
