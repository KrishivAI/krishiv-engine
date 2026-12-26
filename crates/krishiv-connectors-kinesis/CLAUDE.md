# krishiv-connectors-kinesis

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Kinesis source and sink over an own client (no AWS SDK). `client.rs` signs, sends and retries; `api.rs` has the operations;
`table.rs` is the batch read, `source.rs` cuts micro-batches and `reader.rs` reads one shard of one; `sink.rs` writes; `options.rs` holds the options of
both. `subscription.rs` is one fan-out subscription. `aggregation.rs` unpacks Kinesis Producer Library records,
`sequence.rs` and `shards.rs` order records and shards, `offset.rs` is the checkpointed position. `fake.rs` is the service
the tests talk to.

## Invariants
- A child shard is read only after all its listed parents have ended, so the order per key holds.
- An aggregate that decodes but has a key index or hash key that is not valid is an error, never skipped in silence. Data
  that does not decode as an aggregate is delivered as a plain record, even with a right checksum.
- With fan-out the cut still uses `GetRecords`. A subscription has its own connection, and at an epoch's end it is parked
  with the page both epochs need. A consumer is registered when missing and never deregistered.
- An empty page never means that a shard has no more data; only a closed shard or the cut's probe does.
- The sink is at least once: `prepare` returns only after the service has every record of the epoch. A writer whose flush
  failed or was dropped refuses further calls, because rows it was given may be missing.
- No record content, credential or text from the service in an error; the service's code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, section 5.1.

## Test
`cargo nextest run -p krishiv-connectors-kinesis` · `cargo clippy -p krishiv-connectors-kinesis --all-targets -- -D warnings`
