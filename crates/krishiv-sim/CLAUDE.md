# krishiv-sim

**Layer:** L7 test infrastructure (`publish = false`; product crates must not depend on it; `cargo xtask layering`).  
**Status:** a simulated cluster on turmoil 0.7.2 (ADR 0029; P2-T176), with host, network, leader, clock and store faults (P5-T024).

## Purpose
Deterministic simulation testing (DST): reproducible cluster runs from a seed, with fault injection (a killed map
task, host crash and restart, partitions, leader crashes, clock skew, object-store errors).

## Key files
Paths are relative to this crate.
- `src/lib.rs` `simulate` (the turmoil world: worker hosts + a coordinator client), `simulate_with` (the same under a `FaultPlan`), `ClusterConfig`, `SimConfig`
- `src/faults.rs` `FaultPlan`: `When` (a simulated time, a delay, a trace line) and `What` (crash, restart, partition, heal, hold, release) in order, the reply time-out that ends a request to an unreachable peer, the run's limit in simulated time
- `src/leaders.rs` `simulate_leaders`: the coordinator on hosts that can crash; each start has the next term and job ids of its own; who leads is up to the test's closure, and workers do not check terms or drop a crashed leader's map outputs
- `src/store.rs` `FlakyStore`: an object store whose nth or seeded-random requests fail, before or after taking effect; an upload with a failed part cannot complete, as with the cloud clients
- `src/clock.rs` `Skew` (offset and drift) and `SkewedClock`, given to a worker's memory pool by `HostSetup::clock`; a scenario with leases reads `Skew::wall` itself (nothing in the simulator does)
- `src/cluster.rs` `Coordinator`: a `krishiv_exec::Scheduler` that ships fragments and task descriptors to workers, retries a failed task as its next attempt, runs the root stage, records a trace, releases each job's map outputs
- `src/worker.rs` `serve` (one worker host: own executor, pool, tables via `HostSetup`, one exchange and one
  `BroadcastTables` per job, so a broadcast join's table is built once per host and job, capped by the task's
  `krishiv.exec.join.sharedBroadcastBytes`) and `HostSetup` (`task_memory`: each task's pool limit, default none)
- `src/exchange.rs` `HostExchange` (writes to the host's `LocalShuffle`, reads map partition `m` from worker `m mod W`, remotely over TCP), `Fault`
- `src/stream.rs` (0.4 S1) `tcp_wire`: krishiv-shuffle's stream `WireTx`/`WireRx` over one turmoil connection (meta and body lengths, then both); `tests/stream_sim.rs` the remote stream channel between hosts: order and credit slicing, an oversized row, a sender dropped or its host crashed before `End` fails the receiver, a stream hash exchange at 3 and 8 tasks (each key group at its owner, no-key rows at the owner of `EMPTY_KEY_GROUP`)
- `tests/stream_backpressure.rs` (0.4 S3) a `krishiv_stream::task::StreamTask` source sending to a slow sink host: the source runs at the sink's pace and its time is backpressured, the rows held between the tasks stay within the receiver's credit plus one frame, the source's unsent batch is charged to its in-flight reservation, cancelling a stalled source ends it and the sink frees its memory
- `tests/state_crash_sweep.rs` (0.4 DS-1) SlateDB state killed at every await and before and after every object-store
  request: a new process restores every published epoch and nothing later; each process is one paused tokio runtime; the seed is `STATE_CRASH_SEED` (nightly: the date)
- `tests/native_crash_sweep.rs` the same for the shared store `native` (own store, T2): several operators, one an epoch
  ahead of the seal, one ended, small buffers that spill, merges, releases and a sweep, every restart a rescale; at the
  end every file left is one the last checkpoint needs. `tests/crash/mod.rs` is the process that dies, for both
- `tests/native_killed_create.rs` (own store, T2) a process killed with SIGKILL while half of a file is in its staging file (a spill, a
  merged file, one uploaded in parts, a manifest): the next process verifies, restores and goes on.
- `tests/native_two_writers.rs` (+ `two_writers/{gate,query}.rs`; own store, T3) two processes of one query over the store `native`: the old one
  sleeps at every object-store request, a new one takes over or falls back, then the old one wakes, writes, commits, releases and sweeps; every
  checkpoint kept stays whole and a third process finds the right rows. Also: both asleep in turn, a sweep asleep through a fall-back, a late
  full check that finds damage, listings that leave out what changed
- `tests/stream_session_kill.rs` (Unix only) a streaming aggregate started through the session API over a checkpoint
  location, killed with SIGKILL in a real child process and restarted; its memory table must equal the answer computed here
- `tests/stream_kill.rs` (+ `stream_kill/{kill,sink,store,query,child,syncs}.rs`; CHAOS-1, Unix only) a streaming query in
  a real child process (this test binary again), stopped at a named point of its epoch or restart, killed with SIGKILL
  and restarted on the same directory; the sink's committed files must equal the output computed without the engine;
  two controls (a sink that appends, a sink that skips recovered epochs) must fail; a checkpoint damaged after
  the kill makes the next start fall back past it, also with a second kill during the fall-back. Also killed at the first
  state write, while it restores its state, during a compaction, and nine times in a row.
  `syncs.rs`: on a local location as a session opens it, one sync to disk fails: the process must end with an error that
  names it, never wait or go on, and the next one continues with exact output. `STREAM_KILL_SEED` /
  `STREAM_KILL_COUNT`: the random plans (nightly: 1,000)
- `tests/wide_state_sim.rs` (0.4 S8) wide keys (`krishiv_state::wide`) over SlateDb on a throttled object store: the host is killed around every barrier step and at every simulated millisecond of a commit, restarts from a retained epoch, and equals a plain model after each restore; every case also runs with the overlay's spill runs, whose files a killed host does not leave
- `tests/stream_join_oracle.rs` (0.4 S13) batch == stream for the join of two streams: random schedules (skewed and NULL keys, a side without a watermark,
  NULL times, crashes, 1 or 3 tasks) over `SymmetricJoin` equal the batch join; a new join type or bound joins `TYPES` / `On`
- `tests/stream_dedup_oracle.rs` (P4-T032) the same for `StreamDedup`: keys alone, with the event time, with a window, and within the watermark, against
  the first id per key of a batch query over the rows that are not late; at the end only entries that never expire are left
- `tests/stream_topn_oracle.rs` (P4-T034) the same for `StreamTopN`: without a partition, by key, by key and event time or window; changes, the
  whole result and closed partitions; ties, NULL, NaN and rows taken back, against the batch rank functions
- `tests/stream_oracle/mod.rs` what those three share: `Rng`, `batch_of`, `run_batch`
- `tests/stream_state_fixture.rs` (0.4 A3, ADR 0026) release N reads the checkpoints of N-1: every `tests/fixtures/stream-state/<version>/` (a whole
  checkpoint root of a stream-stream join under an aggregate, and `rows.txt` with its state and results) goes through the real start, runs on and
  restores again; `current` also has to be the state this build writes. An `#[ignore]`d test writes `current`; the release freezes it under its version
- `tests/lookup_join_sim.rs` (0.4 S18 part B) the lookup join over krishiv-testkit's `FakeLookupSource` while a seeded writer changes its values: each row joins values held during its call (with a cache, at most the TTL older), order and barriers hold, no call is in flight at a barrier, after a cancel at any await point or after a dropped `next`, a replay from the last barrier emits each row once more; the 1 h run is `#[ignore]`d
- `src/wire.rs` the length-prefixed request/reply messages (`Reply::Done` carries a map task's partials and the bytes it read; the worker counts them with a `ReadBudget` of the task's own set on the task's `QueryContext`, which its scans charge through `IoContext::charging`, and the coordinator charges them to the query's `QueryContext::read_budget`, AGN2); `src/task.rs` the `krishiv.task.v1alpha` task descriptor
  (with the file splits the coordinator dealt, `Coordinator::deal_scans`; relation batches are refused)
- `tests/tpch_sim.rs` TPC-H on two workers with dealt scans equals one worker; same seed, same trace; a killed map
  task reruns; a two-worker write names files as Spark does and commits once; a file changed after listing fails; a nested grouping key groups across stages; `krishiv.exec.join.sharedBroadcastBytes` reaches the workers (shared builds uncapped, every build falls back under a one-byte cap); a grouped aggregate under a 2 or 4 MiB limit spills (the one-worker breaker and the cluster's root stage, the final aggregate, counted by a spill-writer hook) and matches the unlimited rows on one worker and on the cluster; `the_scan_limit_sums_the_reads_of_every_workers_tasks` (AGN2: the coordinator's budget equals what the hosts read, and a quarter of it fails the query with `KRISHIV_QUERY_SCAN_LIMIT`)
- `tests/tpch_sim/faults.rs` TPC-H Q3 under faults: a worker crash and a partition end the query with an error and the next one is right after restart or heal; a held link only delays; store errors never give wrong rows and some queries still succeed; a second leader answers after the first crashes; same seed and faults, same run
- `tests/nested_split_sim.rs` split nested-loop joins (right/full outer, right semi/anti) on two workers equal one
  worker, and a killed task of the join's local stage reruns with the same rows

## Extension points
- New scenario: a test calling `simulate` with its own `HostSetup` (which must share nothing between hosts but the object store, and write-only observers such as a log `HostSetup::released` appends to: per released job and host, the broadcast builds and fallbacks).
- New fault: a `What` applied in `faults.rs` for hosts and links; an `Op` in `store.rs` for the store; a field of `ClusterConfig` honoured by `HostExchange` or the worker for a task.
- Not simulated yet: a paused host, seeded random message loss (links fail only by the plan's events).
- Memory pressure: `HostSetup::task_memory` plus spill scopes from `HostSetup::worker` (`tpch_sim.rs` `Tight`); the client's root stage takes the pool and context the test passes.

## Invariants
- Every run is reproducible from its seed: hosts use `TokioExecutor::deterministic` on turmoil's current-thread runtimes and memory pools on `TokioClock`; no wall clock, threads or ambient randomness. Exception: `tests/stream_kill.rs` runs real processes on real files; its seed fixes the kill plan, not the schedule. `tests/stream_session_kill.rs` does too, without a seed.
- Nothing live crosses a host: plans as codec bytes, tasks as descriptors, rows as IPC frames.
- `#![forbid(unsafe_code)]`.

## ADRs (in `../krishiv-internal/adr/`)
0029, 0013, 0040

## Tests
`cargo nextest run -p krishiv-sim --no-tests=pass` (SF 0.1: `KRISHIV_SIM_TPCH_DIR=<dir from tests/scripts/gen_tpch_parquet.py 0.1>`) · `cargo clippy -p krishiv-sim --all-targets -- -D warnings`
