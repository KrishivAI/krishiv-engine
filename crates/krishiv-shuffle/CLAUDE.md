# krishiv-shuffle

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).
**Real code since:** P2-T176 unit 1 (local shuffle); remote tiers in P5.

## Purpose
Shuffle service and exchange tiers (local now; Celeborn client and a native service later).

## Key files
Paths are relative to this crate.
- `src/frame.rs` exchange frame format v1-unstable (design P2-T176 §2.4): 44-byte header (magic `KXFR`, version,
  kind, compression, exchange id, stage attempt, map, task attempt, sequence, reduce, body length, CRC32C), Arrow IPC
  body. No N/N−1 promise until P5 freezes it (owner, 2026-10-25).
- `src/local.rs` `LocalShuffle`: `krishiv_exec::exchange::Exchange` for one process; frames in memory or one file per
  map output attempt in a spill scope; commit before read, first committed attempt per map partition wins, a dropped
  or losing writer's file is removed; every read checks checksum, version, header identity and the `End` frame.
- `src/stream_wire.rs` (+ `stream_wire/tests.rs`) the wire form of stream channel messages (0.4 S0 §1.4):
  `meta` = `[frame_version, kind, fields LE]` (Flight `app_metadata`), `body` = Arrow IPC of one batch for `Data`
  only (weights as the last column `__krishiv_weight`, CRC32C in meta); `Credit` reverse (bytes, the sender's frames seen, and whether the queue was empty: an oversized row goes only right after an empty grant that saw every frame sent), `Hello` both ways with
  `negotiate` = min of the two highest versions. Becomes an on-disk format with unaligned checkpoints (T014). `Data` meta
  also carries the credit the sender charged and an oversized row's excess.
- `src/stream_remote.rs` (+ `stream_remote/tests.rs`) the remote stream channel (0.4 S1): `RemoteSender` (a
  `StreamSender` over a `WireTx`/`WireRx` pair, slicing by the credit it was sent with krishiv-exec's `next_slice`)
  and `bridge` (the receiving host's task: feeds a `LocalStreamChannel::bridged_input`, advertises its grants as
  `Credit`, charges each frame what its sender charged; a connection that ends before `End` fails the receiver).
  After `End` the sender reads until the bridge closes (closing with unread credit would make TCP reset the
  connection and could lose the `End`; found by `krishiv-sim/tests/stream_sim.rs`).
- `src/stream_flight.rs` (+ `stream_flight/tests.rs`, a real tonic server on loopback) the remote stream channel
  over Flight `DoExchange`: one call per `StreamInputKey` (query, generation, edge, from, to; a command descriptor
  on the first message); `WireMessage` = `app_metadata` + `data_body`. The receiving host registers each remote
  `BridgedInput` in `StreamInputs` and serves `StreamExchangeService` (`DoExchange` only); the bridge is polled by
  the call's response stream, so a cancelled call drops the input. `connect` gives the sending task its
  `RemoteSender`. Decoded message size is uncapped (credit bounds all but an oversized row).
- `src/node_http.rs` (+ `node_http/tests.rs`, real servers on loopback) HTTP/2 between nodes, the only place that makes
  a server or client for a node port (`cargo xtask source-guard`): `HttpProfile` sets every value from
  `krishiv.cluster.http2.*`, `bind` opens the listener (TCP keepalive; loopback only unless
  `krishiv.cluster.allowInsecure`).
  - `node_http/pool.rs` `ConnectionPool`: at most `per_peer` connections per peer and `limit` in all (`socket_share`); a
    stream waits for a full pool and never fails; a connection with an open stream is never closed. The limit must be at
    least the number of peers one task reads at once.
  - `node_http/stream.rs` `ExchangeStream`, the reader's end: dropping it sends a stop message, never a reset, and keeps
    the connection's place and the reservation until the stream has ended (5 s, then reset and counted).
  - `node_http/serve.rs` `serve_stream`, the holder's end: reads the reader's messages on a task of its own, also while the
    answers are blocked; on a stop it drops the answers and ends the stream normally.
- `src/tests.rs` format and commit tests.

## Invariants
- Shuffle files carry a format version; damage is `KRISHIV_SPILL_FILE_CORRUPT`, never wrong rows.
- Exchange routing is the plan's routing hash `H_kg` (krishiv-exec `route`); observable `repartition` hashing is
  Murmur3 seed 42 (ADR 0010) when that task exists.
- In memory, committed frames are not charged to a pool (tests and the simulation); files are not counted against
  the spill cap.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0013, 0020, 0021

## Test
`cargo nextest run -p krishiv-shuffle --no-tests=pass` · `cargo clippy -p krishiv-shuffle --all-targets -- -D warnings`
