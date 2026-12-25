# krishiv-connectors-pulsar

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Pulsar source and sink over an own client of the binary protocol. `frame.rs` cuts and checks frames, `connect.rs` opens a
connection (TLS, login), `connection.rs` shares it among requests, `client.rs` finds brokers, retries, and has the consumer
and the producer. `entries.rs` reads a partition across reconnects, `message.rs` unpacks batches and joins chunks,
`compression.rs` has the codecs. `source.rs` cuts micro-batches and `reader.rs` reads one partition of one; `table.rs` is the
batch read; `sink.rs` writes; `options.rs` holds the options of all; `offset.rs` is the checkpointed position. `fake.rs` is the broker
the tests talk to. `proto.pb.rs` is generated from `proto/pulsar/` by `tools/pulsar-protogen` (`-- --write`; CI runs `--check`).

## Invariants
- A stream's durable subscription exists, at or before the start position, before that position is recorded. It begins at the
  topic's start even for `latest`. It moves only in `committed`, never past the entry before the checkpoint's last one, and the
  connector never removes it.
- Data is read by non-durable readers from the checkpoint; the durable cursor is never a read position.
- A first entry in another ledger than the checkpoint's last one is a data loss, and so is a missing subscription at a restart.
- A position is an inclusive lower bound (ledger, entry, batch index). The offset is versioned; an unknown version is refused.
- The sink is at least once: `prepare` returns only after every message has a receipt. A writer whose call failed or was
  dropped refuses further calls, because rows it was given may be missing.
- No message content, credential or text from the broker in an error; the broker's code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.
  Decompressed sizes and chunk sets are bounded.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, section 5.2.

## Test
`cargo nextest run -p krishiv-connectors-pulsar` · `cargo clippy -p krishiv-connectors-pulsar --all-targets -- -D warnings`
`tests/scripts/pulsar_server.sh` runs `tests/real_server.rs` against a broker in Docker (the image is over 1 GB).
