---
description: "Write a batch source or sink in Rust against the Krishiv connector SDK: the traits, the gate, pushdown and writes. Experimental."
---

# Connector SDK

**Source: yes. Sink: yes.** Batch only, local execution. **Status:** experimental, behind `krishiv.experimental.connectorSdk`. The crate is `krishiv-connector-sdk` (re-exported as `krishiv::connector`), version line `0.0.x`; a trait change bumps it and there is no semver promise yet. This is the way to add a system in Rust that Krishiv has no connector for.

## The shape

A `Connector` has a name and opens a `Table` from options. A `Table` gives its Arrow schema, plans partitions (`plan_scan`), reads one partition as a stream of Arrow batches (`read`), and may take filters (`push_filters`) and writes (`begin_write`).

```rust
let session = Session::new()?;
session.conf().set("krishiv.experimental.connectorSdk", "true")?;
session.with_connector(Range)?;
let df = session.read().format("range").option("n", "10").load(Vec::<String>::new());
```

The complete connector is `crates/krishiv/examples/connector_range.rs`; run it with `cargo run -p krishiv --example connector_range`.

## What the engine does for you

- **Gate.** With the key off, reading a registered name fails. A name a built-in format already has is refused with `DATA_SOURCE_ALREADY_EXISTS`: a connector never shadows a built-in.
- **Partitions.** Each `Partition` is opaque bytes to the engine; every partition is read once, in parallel across drivers.
- **Projection and filters.** Filters stay above the scan unless the connector reports `FilterSupport::Exact` from `push_filters`, which runs once per plan, is not async and does no I/O (I/O belongs in `plan_scan`). `Inexact` and `Unsupported` filters are still applied by the engine. Only comparisons, `IN`, null tests, `AND`/`OR`/`NOT` over binary-collated strings and plain literals reach the connector; anything else stays above the scan.
- **Writes.** `df.write().format(name).save()` appends (`Append`) or truncates and writes (`Overwrite`); other modes are refused by the table's capabilities. One writer task per driver, one commit with one message per partition, an abort on any failure. A commit that returns `CommitError::StateUnknown` is not aborted: the error reaches the caller.
- **Errors and secrets.** A `ConnectorError` keeps its class and SQLSTATE. A `Secret` has no `Display` and prints as `Secret(..)`.

## Limits

No SQL `USING name` or `CREATE TABLE` routing yet: use `read().format(name)` and `write().format(name)`. No streaming, no distributed execution, no Python egress. See [Stability](../concepts/stability.md).
