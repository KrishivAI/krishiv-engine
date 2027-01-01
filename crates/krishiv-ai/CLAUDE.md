# krishiv-ai

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).

## Purpose
What the engine's AI functions need to reach a model: the `krishiv.ai.*` declarations of models and providers, and
the registry that finds the provider of a model. The provider trait is in `krishiv-ai-sdk` (L1).

## Layout
`config.rs` (declarations: one pure parser for the server's startup and the embedded session), `registry.rs`
(`Providers`, `Resolved`), `http.rs` (`HttpProvider`: servers with the OpenAI HTTP API, over `sarathi-provider`; tests in
`http_tests.rs`), `gateway.rs` + `gateway/` (provider `gateway`, the platform's AI gateway: `token.rs` a grant
exchanged once per query for a token kept in memory, `host.rs` where the provider may run, `errors.rs` the gateway's
answers as provider errors, `http.rs` `HttpTransport`, which sends the requests), `testing.rs` (feature `testing`: `FakeModelServer`, an OpenAI-compatible server on a
loopback port that counts requests and can answer late, wrong, too much or not at all).

## Invariants
- `AiDeclarations::parse` never connects, never reads a credential and never puts a value in an error unless that
  value cannot be a secret.
- A credential is a reference until the call: it is resolved on the machine that sends the request and is never in
  a plan, an error or a `Debug` text.
- On a runtime that serves other callers a session cannot set a provider's address or credential
  (`is_server_only_key`).
- A grant and a gateway token are never in a plan, an error or a `Debug` text; provider `gateway` is refused where
  user code could read them (`GatewayHost::check`).
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic`.

## ADRs (in `../krishiv-internal/adr/`)
0026, 0029, 0038, 0072

## Test
`cargo nextest run -p krishiv-ai` · `cargo clippy -p krishiv-ai --all-targets -- -D warnings`
