# krishiv-connector-sdk

**Layer:** L1 (may depend only on crates in L1 or lower; `cargo xtask layering`).
**Status:** experimental, on crates.io with its own version line `0.0.x` (ADR 0065, design `0.4-IE-11d-connector-sdk.md`).

## Purpose
The contract for batch sources and sinks: `Connector` opens a `Table`; a table gives a schema, takes filters,
plans partitions, reads Arrow batches and may write (append, overwrite). Local execution only in 0.4.

## Layout
- `connector.rs` — `Connector`, `Table`, `OpenRequest`/`OpenMode`, `ConnectorVersion`.
- `scan.rs` — `ScanRequest`, `ScanPlan`, `Partition`, `ReadTask`, `Statistics`. `filter.rs` — `Filter`, `Literal`,
  `FilterSupport`, `PushdownResult`.
- `write.rs` — `Write`, `TaskWriter`, `WriteRequest`, `CommitSemantics`, `CommitError`.
- `stream.rs` — `StreamSource`, `SplitReader`, `SplitId`, `SourceOffset`, `ReadUnit`, `ReadLimit`, `SplitEvent`: the streaming
  side, for the engine's own connectors (`Connector::open_stream` refuses by default). `SplitEvent::SplitEnd` ends one
  split of a unit; the AvailableNow methods (`prepare_available_now`, `latest_offset_until`, …) refuse by default.
- `manifest.rs` — `Manifest`, `ConnectorProfile` (CN-E1). `check.rs` — the types of `Connector::check` and
  `discover` (CN-E2).
- `context.rs` — `PlanContext`/`ReadContext`/`WriteContext`/`StreamContext` over the engine-implemented `ContextHost`.
  `StreamContext` also hands out the source's files (`state`, `spool`) and runs work beside it (`spawn` → `Background`).
- `eval.rs` — `Filter::evaluate`, the reference evaluation of the filter semantics over a batch.
- `lookup.rs` — `LookupSource`, `LookupAnswer`: point reads by key for the streaming lookup join (S18 B).
- `options.rs` — `OptionSpec`, `Options`; `secret.rs` — opaque `Secret`; `error.rs` — `ConnectorError`.

## Invariants
- Plain data only in signatures: Arrow, `std`, SDK-owned types. No `krishiv-*` dependency; deps are `arrow-array`,
  `arrow-schema`, `futures-core` and nothing else.
- Typed Arrow at the workspace major (re-exported); a trait or Arrow-major change bumps `0.0.x`. No semver promise.
- Every public struct and enum is `#[non_exhaustive]`, built through constructors.
- `Secret` has no `Display`; `Debug` is `Secret(..)`; a `Table`'s `Debug` prints option keys only.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code.

## ADRs (in `../krishiv-internal/adr/`)
0065 (connector model), 0026, 0029

## Test
`cargo nextest run -p krishiv-connector-sdk` · `cargo clippy -p krishiv-connector-sdk --all-targets -- -D warnings`
