# krishiv-connectors-nats

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
NATS JetStream source, batch table and sink. Core NATS (no stream) is not here.
- `options.rs`: the options of the source, the table and the sink. `offset.rs`: the position in the checkpoint.
- `client.rs`: connects, logs in, retries reads. `error.rs`: what a failure is and whether to try again.
- `source.rs`: where a read starts and ends, and the data loss checks. `reader.rs`: fetches pages of messages.
- `table.rs`: a batch read between two positions. `sink.rs`: publishes rows and waits for the confirmations.
- `fake.rs`: a JetStream server in the test process.

## Invariants
- The position comes from the checkpoint only. Consumers are ephemeral, acknowledge nothing and may vanish at any time.
- A hole in the consumer's own sequence is a lost delivery: read again from the last position, never skip.
- Host names are resolved here and every address passes the egress scope; servers that a cluster announces are ignored.
- The sink is at least once. `Nats-Msg-Id` covers resends inside one writer only; do not claim more.
- No message, credential or server text in an error: only the operation and a code.
- No client type is public. `#![forbid(unsafe_code)]`; no `unwrap`, `expect` or `panic` outside tests.

## ADRs
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`.

## Test
`cargo nextest run -p krishiv-connectors-nats`

`tests/scripts/queue_servers.sh` runs `tests/real_server.rs` against real servers in Docker (nightly: `queue-servers`).
