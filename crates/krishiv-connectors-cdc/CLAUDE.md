# krishiv-connectors-cdc

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Plan:** P4-T021; design `../krishiv-internal/design/0.4-postgres-cdc.md`.

## Purpose
Change data capture source connectors. Today: the PostgreSQL replication client and messages (feature
`postgres-cdc`, on by default so that PR CI and coverage run the tests); no source yet, so no artifact links the crate.

## Layout
- `src/postgres/client.rs` (tests in `client_tests.rs`): sign-in, simple queries, the replication stream, over any
  byte stream the caller opened.
- `src/postgres/lsn.rs`: log positions.
- `src/postgres/reader.rs`: bounds-checked reads and `ProtocolError`.
- `src/postgres/frame.rs`: `CopyData` bodies of the replication stream (data, keepalive, standby status).
- `src/postgres/pgoutput.rs`: `pgoutput` protocol 1 messages.
- `tests/golden.rs` over `tests/data/pgoutput-<major>.txt`, written by `tests/data/generate.sh` (needs Docker).
- `tests/live.rs`: the client against a real Postgres (ignored by default, needs Docker).

## Invariants
- Resume from `Commit::end`, never from `Begin::commit` or `Commit::commit`.
- `standby_status(durable)` lets the server drop its log: pass only a position whose commit is durable in every
  attached table.
- `Value::Unchanged` is not NULL, and the non-key values of `OldRow::Key` are not NULL either: both mean "not sent".
- Sign-in is SCRAM-SHA-256 only, and `AuthenticationOk` before the server's own proof is refused.
- After a half-read answer, a half-sent message or a stream message that cannot be read, the connection gives
  `ClientError::Broken` for good: reading on would mix answers up or lose a change.
- The crate opens no socket: address checks and TLS are the caller's (ADR 0068).
- Of `postgres-protocol` only SCRAM and the client messages are used. Its `backend::Message` does not know
  `CopyBothResponse` and reserves the length a server claims, so `client.rs` frames messages itself, with a limit.
- A decoder never panics and never allocates for a count the message cannot hold (fuzz target `pgoutput_decode`).
- Goldens come from a real server, never from memory.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code. `ProtocolError` is internal to the
  connector; the source maps it to a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0023, 0068

## Test
Live: `KRISHIV_TEST_POSTGRES_MAJOR=17 cargo nextest run -p krishiv-connectors-cdc --all-features --run-ignored only` ·
`cargo nextest run -p krishiv-connectors-cdc --all-features` ·
`cargo clippy -p krishiv-connectors-cdc --all-targets --all-features -- -D warnings`
