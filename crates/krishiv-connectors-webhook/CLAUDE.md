# krishiv-connectors-webhook

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Webhooks in and out (0.4 row `webhook-pgmq`; `design/0.4-queues.md` section 8). So far: the request signature and the
guard on outbound addresses. The endpoint, its inbox and the sink are not written; nothing uses this crate yet.

## Layout
- `src/signature.rs`: HMAC-SHA256 over the time and the raw body.
- `src/address.rs`: which hosts and addresses a webhook may be sent to.

## Invariants
- A tag is compared in constant time; a secret is never printed.
- The address check runs on the address that is dialled, not on an earlier DNS answer; a redirect is never followed.
- Both parts need a security review before an endpoint or a sink ships.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016

## Test
`cargo nextest run -p krishiv-connectors-webhook --no-tests=pass` · `cargo clippy -p krishiv-connectors-webhook --all-targets -- -D warnings`
