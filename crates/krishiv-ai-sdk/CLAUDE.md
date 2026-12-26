# krishiv-ai-sdk

**Layer:** L1 (may depend only on crates in L1 or lower; `cargo xtask layering`).

## Purpose
The interface between the engine and a model provider: the `ModelProvider` trait, its request and answer types,
`ProviderError`, and the checks on what a provider returns. Implementations live in `krishiv-ai` (L4).

## Layout
`provider.rs` (trait, `ModelRef`, `Capabilities`, `CallContext`), `request.rs` (batches, `InputFile`/`FileKind`), `answer.rs` (`Outcome`,
`Completion`, `Embedding`, checks), `error.rs` (`ProviderError`, message cleaning).

## Invariants
- No HTTP client and no type of another project in the public API.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic`.
- A `ProviderError` message is always cleaned: the credential is removed before the text is cut.
- `Debug` of a request or an answer shows sizes, never prompt, answer or file content.
- A file's type comes from its first bytes, never a name; bytes of no known type make no `InputFile`.
- A provider sends each request once. Retries, budgets and concurrency belong to the caller, which must count
  every request.
- Provider output is not trusted: callers run `check_rows` and `check_embeddings` before using it.

## ADRs (in `../krishiv-internal/adr/`)
0026, 0029

## Test
`cargo nextest run -p krishiv-ai-sdk` · `cargo clippy -p krishiv-ai-sdk --all-targets -- -D warnings`
