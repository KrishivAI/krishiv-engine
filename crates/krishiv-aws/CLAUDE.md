# krishiv-aws

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).

## Purpose
What Krishiv's own AWS clients share, instead of the AWS SDK: Signature Version 4 (`sigv4.rs`) and the
`application/vnd.amazon.eventstream` framing (`event_stream.rs`). Used by `krishiv-connectors-kinesis`.

## Invariants
- Secrets are never part of an error or of `Debug` output.
- Tests use the published vectors (RFC 4231, the AWS Signature Version 4 suite, botocore's event-stream cases).
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## ADRs (in `../krishiv-internal/adr/`)
0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, section 5.1.

## Test
`cargo nextest run -p krishiv-aws` · `cargo clippy -p krishiv-aws --all-targets -- -D warnings`
