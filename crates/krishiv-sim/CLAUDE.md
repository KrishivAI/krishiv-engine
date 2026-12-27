# krishiv-sim

**Layer:** L7 test infrastructure (`publish = false`; product crates must not depend on it; `cargo xtask layering`).  
**Status:** P2-T176 unit 2: a simulated cluster on turmoil 0.7.2 (ADR 0029).

## Purpose
Deterministic simulation testing (DST): reproducible cluster runs from a seed, with fault injection (a killed map task
now; host crash/restart, partitions, clock skew and object-store errors in P5-T024).

## Key files
Paths are relative to this crate.
- `src/lib.rs` `simulate` (the turmoil world: worker hosts + a coordinator client), `ClusterConfig`, `SimConfig`
- `src/cluster.rs` `Coordinator` (`probe_features`: asks every worker which plan features it reads, keeps the
  intersection, publishes it as `Scheduler::reader_features`, cuts without cross-stage filters when a worker lacks
  them and refuses a map fragment some worker would refuse before any task runs; a worker that closes without a
  reply (or answers `Failed`) predates the probe and is treated as reading only the features of `legacy_level <= MIN_READER_VERSION`; the set is a snapshot:
  whoever owns membership probes again on a join, and a probe between planning and submit fails safe through the
  map-stage check): a `krishiv_exec::Scheduler` that ships fragments and task descriptors to workers, retries a failed task as its next attempt, runs the root stage, records a trace, releases each job's map outputs
- `src/worker.rs` `serve` (one worker host: own executor, pool, tables via `HostSetup`, one exchange and one
  `BroadcastTables` per job, so a broadcast join's table is built once per host and job, capped by the task's
  `krishiv.exec.join.sharedBroadcastBytes`) and `HostSetup` (`task_memory`: each task's pool limit, default none;
  `reader_features`: the plan features a host reads, default all, for rolling-upgrade scenarios;
  `answers_feature_probe`: false for a host built before the probe, which closes the connection without a
  reply;
  `starting`: called with a map task's `QueryContext` once it knows its attempt, before it runs)
- `src/exchange.rs` `HostExchange` (writes to the host's `LocalShuffle`, reads map partition `m` from worker `m mod W`, remotely over TCP), `Fault`
- `src/stream.rs` (0.4 S1) `tcp_wire`: krishiv-shuffle's stream `WireTx`/`WireRx` over one turmoil connection (meta and body lengths, then both); `tests/stream_sim.rs` the remote stream channel between hosts: order and credit slicing, an oversized row, a sender dropped or its host crashed before `End` fails the receiver, a stream hash exchange at 3 and 8 tasks (each key group at its owner, no-key rows at the owner of `EMPTY_KEY_GROUP`)
- `tests/stream_backpressure.rs` (0.4 S3) a `krishiv_stream::task::StreamTask` source sending to a slow sink host: the source runs at the sink's pace and its time is backpressured, the rows held between the tasks stay within the receiver's credit plus one frame, the source's unsent batch is charged to its in-flight reservation, cancelling a stalled source ends it and the sink frees its memory
- `src/wire.rs` the length-prefixed request/reply messages (`Reply::Done` carries a map task's partials and the bytes it read; the worker counts them with a `ReadBudget` of the task's own set on the task's `QueryContext`, which its scans charge through `IoContext::charging`, and the coordinator charges them to the query's `QueryContext::read_budget`, AGN2); `src/task.rs` the `krishiv.task.v1alpha` task descriptor
  (with the file splits the coordinator dealt, `Coordinator::deal_scans`; relation batches are refused)
- `tests/tpch_sim.rs` TPC-H on two workers with dealt scans equals one worker; same seed, same trace; a killed map
  task reruns, and its drivers see the descriptor's attempt; ASOF joins, `current_time` and grouped HLL/Theta sketches on two workers equal one (D-G10); a worker without the optimization features runs the masked plans (`a_cluster_with_an_older_worker_runs_the_masked_plans`); a two-worker write names files as Spark does and commits once; a file changed after listing fails; a nested grouping key is refused before any task runs; `krishiv.exec.join.sharedBroadcastBytes` reaches the workers (shared builds uncapped, every build falls back under a one-byte cap); a grouped aggregate under a 2 or 4 MiB limit spills (the one-worker breaker and the cluster's root stage, the final aggregate, counted by a spill-writer hook) and matches the unlimited rows on one worker and on the cluster; `the_scan_limit_sums_the_reads_of_every_workers_tasks` (AGN2: the coordinator's budget equals what the hosts read, and a quarter of it fails the query with `KRISHIV_QUERY_SCAN_LIMIT`)
- `tests/nested_split_sim.rs` split nested-loop joins (right/full outer, right semi/anti) on two workers equal one
  worker, and a killed task of the join's local stage reruns with the same rows

## Extension points
- New scenario: a test calling `simulate` with its own `HostSetup` (which must share nothing between hosts but the object store, and write-only observers such as a log `HostSetup::released` appends to: per released job and host, the broadcast builds and fallbacks).
- New fault: a field of `ClusterConfig` honoured by `HostExchange` or the worker.
- Memory pressure: `HostSetup::task_memory` plus spill scopes from `HostSetup::worker` (`tpch_sim.rs` `Tight`); the client's root stage takes the pool and context the test passes.

## Invariants
- Every run is reproducible from its seed: hosts use `TokioExecutor::deterministic` on turmoil's current-thread runtimes and memory pools on `TokioClock`; no wall clock, threads or ambient randomness.
- Nothing live crosses a host: plans as codec bytes, tasks as descriptors, rows as IPC frames.
- `#![forbid(unsafe_code)]`.

## ADRs (in `../krishiv-internal/adr/`)
0029, 0013, 0040

## Tests
`cargo nextest run -p krishiv-sim --no-tests=pass` (SF 0.1: `KRISHIV_SIM_TPCH_DIR=<dir from tests/scripts/gen_tpch_parquet.py 0.1>`) · `cargo clippy -p krishiv-sim --all-targets -- -D warnings`
