# krishiv-proto

**Layer:** L7 (`publish = false`; no crate depends on it; `cargo xtask layering`).
**Status:** PRE-5 prototype of a real cluster. Lives on `p5/proto-cluster`, **never merged**: it answers questions for
the 0.5 design (`../krishiv-internal/design/0.5-pre-5-prototype-cluster.md`).

## Purpose
One binary, `krishiv-proto`, with the modes `coordinator`, `worker`, `submit` and `store`: TPC-H over real processes,
gRPC control calls and Arrow Flight reads. Loopback only; there is no authentication.

## Key files
- `src/messages.rs` the envelope (protocol, required features, term, trace parent) and its bodies; `src/node.v1.grpc.rs`
  is generated from the one-method service
- `src/sched.rs` `Sched`: the leader's decisions, pure (events and a time in, actions and records out)
- `src/leader.rs` the leader: one task owns the state, one ordered call queue per worker, the last stage runs here
- `src/worker.rs` a worker: runs map tasks, keeps outputs on disk until the query is released, resends reports;
  `--die-holding-outputs` ends the process at a point where its outputs are needed (tests)
- `src/flight.rs` `DoGet` server, `TaskExchange` (reads from the recorded locations), `PeerStream` (one stream per
  peer and task)
- `src/store.rs` `MetaStore`, the fenced log and lease a leader needs, and `FileStore`, a stand-in on one file;
  `src/store_net.rs` the `store` mode and its client. No result about a store may be taken from the stand-in
- `src/submit.rs` the client; `src/session.rs` tables and one process's engine; `src/task.rs` task descriptors
  (copied from krishiv-sim)
- `tests/processes.rs` starts real processes: 22 TPC-H queries at SF 0.01 on two workers equal one process,
  also when a worker dies

## Invariants
- A map output is read only from the worker, stage attempt and attempt that the leader recorded; the first committed
  attempt wins. An output that is lost (its worker, or three failed reads) is made again under a new stage attempt and
  takes the old one's place; only the lost partitions run again.
- Reports and heartbeats belong to an incarnation (one registration of a worker); those of an old one are dropped.
- Heartbeats run on a thread of their own, so busy tasks cannot delay them.
- The last stage runs again only while no row was sent to the client; after that the query fails. Result streams are
  never reopened.
- A worker refuses a call of an older term; the protocol and the required features are checked on every call.
- A query without an execution seed is refused: a task that runs again must repeat its rows.
- Every wait on another process has a time-out.
- `#![forbid(unsafe_code)]`.

## ADRs (in `../krishiv-internal/adr/`)
0013, 0029, 0040

## Tests
`cargo nextest run -p krishiv-proto` · `cargo clippy -p krishiv-proto --all-targets -- -D warnings`
