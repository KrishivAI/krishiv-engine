# krishiv-connectors-redis

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Redis Streams source and sink over the `redis` crate's connection. `client.rs` connects, logs in, follows redirects, asks
the sentinel and retries; `reply.rs` reads the answers; `options.rs` holds the options of all three uses; `source.rs` cuts
micro-batches and finds lost entries, `reader.rs` reads one range, `table.rs` is the batch read, `sink.rs` writes;
`offset.rs` is the checkpointed position. `fake.rs` is the server the tests talk to.

## Invariants
- Reads use `XRANGE` from the checkpointed id. No consumer groups: the server keeps no state for a query.
- The position holds the count of entries ever added up to it, so entries that were trimmed or deleted unread are found.
  Without a known count (after a user-given id) only deletions are found, until the first full catch-up.
- Addresses are resolved here and pass the egress scope before a connection is made, those of redirects and sentinels too.
- The sink is at least once: `prepare` returns only after the server has taken every entry of the epoch. A writer whose
  flush failed or was dropped refuses further calls, because rows it was given may be missing.
- No entry, credential or text from the server in an error; the server's code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`.

## Test
`cargo nextest run -p krishiv-connectors-redis` · `cargo clippy -p krishiv-connectors-redis --all-targets -- -D warnings`

`tests/scripts/queue_servers.sh` runs `tests/real_server.rs` against real servers in Docker (nightly: `queue-servers`).
