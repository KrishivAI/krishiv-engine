# krishiv-connectors-rabbitmq

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
RabbitMQ sources and sink over two own clients. `connect.rs` and `broker.rs` open a connection through the egress policy and frame
it. `amqp.rs` and `amqp/` are AMQP 0.9.1: `consumer.rs` for queues, `publisher.rs` for the sink. `stream.rs` and `stream/` are the
stream protocol, reading only: `client.rs` subscribes, `chunk.rs` and `message.rs` decode. `queue.rs` feeds the inbox of
`krishiv-stream`; `source.rs`, `reader.rs`, `offset.rs` are the log source (no continuous query: a reader's position has no `Seen`); `table.rs` the batch read; `sink.rs` writes;
`options.rs` holds all options. `fake.rs` is the broker the tests talk to.

## Invariants
- A queue's message is acknowledged only after `confirm`, so after its segment is durable. The queue source is `may_duplicate`,
  never `may_lose`.
- A stream's position lives in the checkpoint only, as the next offset wanted. Offsets have gaps; an end is the end of a chunk.
- The broker moves an offset below the first chunk up without a word: compare with the first offset it has and report the loss.
- The sink is at least once: `prepare` returns only after every message is confirmed; `mandatory` makes an unroutable one an error.
- The connector declares nothing on the broker.
- No message content, credential or text from the broker in an error; the code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted, sizes are checked before memory is taken.

## Why own clients
`rabbitmq-stream-client` 0.11.0 cannot read compressed sub-batches; `lapin` 4.13.0 adds about 35 crates (ADR 0028).

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, the RabbitMQ part of section 8.

## Test
`cargo nextest run -p krishiv-connectors-rabbitmq` · `cargo clippy -p krishiv-connectors-rabbitmq --all-targets -- -D warnings`
`tests/scripts/rabbitmq_server.sh` runs `tests/real_server.rs` against a broker in Docker.
