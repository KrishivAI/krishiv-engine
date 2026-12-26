# krishiv-connectors-fluss

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Apache Fluss source and sink for log tables, over an own client of the protocol. `connect.rs` opens a connection (TLS, login),
`connection.rs` shares it among requests, `client.rs` finds a bucket's leader and retries, `proto.rs` has the messages.
`schema.rs` reads a table's description, `log.rs` packs and unpacks the batches of its log (Arrow), `bucket.rs` places a row in a
partition and a bucket. `source.rs` cuts micro-batches and `reader.rs` reads one bucket of one; `table.rs` is the batch read;
`sink.rs` writes; `options.rs` holds the options of all; `offset.rs` is the checkpointed position. `fake.rs` is the server the
tests talk to.

## Invariants
- A position is (id of the log, next offset). The id is the partition's, or the table's: a table or partition made again has another
  one, and that is a data loss, never a read of the wrong rows. The offset is versioned; an unknown version is refused.
- The columns are fixed when a source is opened and matched by column id, not by name.
- The bucket and partition of a row follow Fluss's own clients exactly; what is not known to match is refused.
- The sink is at least once: `prepare` returns only after the server has confirmed every batch. A writer whose call failed or was
  dropped refuses further calls, because rows it was given may be missing.
- No row, credential or text from the server in an error; the server's code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## Not built
Primary-key tables, lookups, log segments in remote storage, the lake tier (union read), the INDEXED and COMPACTED log formats.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, section 5.3.

## Test
`cargo nextest run -p krishiv-connectors-fluss` · `cargo clippy -p krishiv-connectors-fluss --all-targets -- -D warnings`
