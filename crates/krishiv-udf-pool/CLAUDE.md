# krishiv-udf-pool

**Layer:** L5 (`cargo xtask layering`): implements `krishiv-exec`'s `UdfRuntime`; depends on `krishiv-udf-sandbox`
(L1). Hosted by the server binary (`krishiv-cli` with `connect`, which also dispatches the trampoline subcommand);
never by the PyO3 module (`krishiv-python` keeps the in-process runtime, and the server must not need libpython).

## Purpose
The isolated Python UDF worker pool of server mode (P3-T014, PR-26b; design `design/P3-T014-connect-udfs-sandbox.md`
§3 in krishiv-internal). Workers are separate Python processes, one principal and one session each, started through
the sandbox trampoline, talking wire `krishiv.udf.wire.v2` over a `SOCK_SEQPACKET` socket with data in memfds.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-udf-pool/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/lib.rs` public surface and `run_trampoline_if_requested`
- `src/pool.rs` `Pool`, `PoolConfig`, `Launcher`, `Owner`
- `src/memory.rs` the workers' resident memory, charged to the query that leases them; idle workers to the process pool
- `src/worker.rs` one worker: handshake, `ensure_loaded`, `run_batch`, a relation task's messages
- `src/worker/stateful.rs` the worker's side of a stateful streaming task
- `src/wire.rs` control messages, memfds
- `src/runtime.rs` `SessionUdfs`: a session's payload store keyed by `(name, version)` as a `UdfRuntime`
- `src/relation.rs` the relation kinds: `prepare_relation` checks the payload's eval type
- `src/stateful/` `transformWithState` and `applyInPandasWithState`: the caller, the state protocol, its socket and pickles; `batch.rs` a batch query's `transformWithState`; `host.rs` `StatefulHost`, where the code runs (a worker, or the embedded session's process)
- `src/udtf.rs` `UdfRuntime::analyze_udtf` on the pool
- `src/source_read.rs` `PartitionRead`, a partition's batches one at a time, and its `BatchSender`
- `src/sources.rs` a Connect client's Python data sources
- `src/foreach.rs` `ForeachFunction`: the function of a streaming `foreach` sink, one call per micro-batch
- `src/streams.rs` `PythonStream`: the planning reader of a streaming query over one
- `src/stream_adapter.rs` `PythonStreamSource`, the same as a `StreamSource` (feature `streaming`)
- `src/stream_writes.rs` `StreamWriter`: one batch of a streaming write to one
- `src/stream_sink.rs` `PythonStreamSink`, the same as a `StreamSink` (feature `streaming`)
- Spark 4.1+'s result-schema check of the map kinds under `spark.sql.execution.arrow.pyspark.validateSchema.enabled` lives in `krishiv-exec` (`src/python_relation/schema_check.rs`)
- `src/calls.rs` `CallThreads`: the bounded call threads, and the relation task slots
- `src/artifacts.rs` a session's pyfiles and archives
- `src/inspection.rs` `Inspection`: the listed interpreters inspected on a thread of their own
- `src/interpreter.rs` the startup record of each listed interpreter and `choose`
- `src/package.rs` the embedded worker package and the `-c` bootstrap
- `worker/krishiv/_udf` a symbolic link to `python/krishiv/_udf` (`python/`)
- `python/krishiv/_udf/relations.py` the relation kinds' runners, Spark 4.2.0's per-eval-type loops of `worker.py` over the engine's frames
- `python/krishiv/_udf/stateful.py` the stateful kinds' runners over PySpark's own state client
- `tests/relations.rs` each relation kind through the pool with real workers
- `tests/stateful.rs` a stateful operator over the pool with real workers; `tests/stateful_batch.rs` a batch query's, against Spark's recorded run
- `tests/stateful_goldens.rs` (feature `streaming`; restarts need `streaming-state`) the streaming cases of Spark's recorded run through a session; `tests/stateful_cases.py` pickles their user code
- `tests/udtf.rs` the UDTFs through the pool: `eval`/`terminate` per kind, a partitioned `TABLE` argument, the `UDTF_*` errors
- `tests/window_iter_goldens.rs` PySpark 4.2.0's goldens for window aggregates and scalar iterators replayed as SQL on a `krishiv_session::Session`
- `tests/udtf_goldens.rs` PySpark 4.2.0's UDTF goldens replayed as SQL on a `krishiv_session::Session` over the pool
- `tests/pool.rs` real workers: needs `KRISHIV_TEST_UDF_PYTHON`

## Extension points
- A new message: both sides (`pool_worker.py` and `worker.rs`) and the module doc of `pool_worker.py`. A change a
  worker of the previous build cannot read raises `WIRE_VERSION` (the worker is part of the same binary, so the
  version guards mixed packages, not stored data).
- A new file in the worker package: an entry in `package::FILES` (the file itself lives in `python/krishiv/_udf/`).
- UDTFs and UDTF analyze (PR-26c-3 part B), Connect decode and registered functions (PR-26d) build on
  `SessionUdfs` and `Worker`.

## Invariants
- `#![forbid(unsafe_code)]`: the server never maps a memfd. Input is written and sealed; results are read with
  `pread` into one 64-byte-aligned Arrow buffer, capped (`max_result_bytes`), their framing checked by `check_frames` (verified
  flatbuffer headers, bodies and buffers in bounds, **no compression**: arrow-ipc 60 allocates a compressed
  buffer's declared length up front, so a 16 KiB stream could abort the server), then decoded by `arrow-ipc`'s
  validating `StreamDecoder`, whose columns are slices of that buffer (no second copy), and checked for one column of the declared type, one batch and the input's row count (a relation task's result: one batch with the declared schema's types, given the declared schema). Worker
  output is untrusted; fuzz target `fuzz/fuzz_targets/udf_result_ipc.rs` runs `decode_result` and `decode_batch`
  nightly.
- **No relation task waits behind its owner's own tasks** (design P3-T085 §3.3a, review 2026-11-16 finding 1): a
  task holds a worker while idle in `want`, so a queued one could hang its driver. The operator takes a slot per
  lane at once (`PoolSlots`) or waits holding none; a scalar call of the owner always has a worker left (the
  reserve), or with `maxPerSession` 1 fails fast. Tests: `calls.rs`, `relation.rs` unit tests, `tests/relations.rs`
  `*_beside_an_open_task_*`.
- **Memory outside the operator's accounting** (as on the scalar path): a frame's memfd copy while the worker reads
  it, and up to two decoded result batches per task (one in the channel, one the thread waits to hand over).
- **Divergence: map-kind results unlike the declared schema.** With
  `spark.sql.execution.arrow.pyspark.validateSchema.enabled` off (Spark's default; 3.5 and 4.0 have no such
  setting) Spark does not check a `mapInPandas`/`mapInArrow` result's types; the pool refuses it with
  `PYTHON_EXCEPTION` (and a null in a non-nullable declared column). Recorded in `docs/concepts/known-differences.md`.
  No Spark golden backs either form yet (the build host has no Spark): a spark-semantics golden is owed for
  `mapInArrow` with a wrong type at 4.1 and 4.2 and for `mapInPandas` with a non-nullable declared column (which
  the v4.2.0 source says Spark refuses under the setting: its pandas serializer makes every field nullable). The
  setting is not gated by Spark version (the pool does not know the client's).
- Every worker is started by the one `krishiv-udf-spawner` thread (the parent-death signal follows the starting
  thread), never in a process group of its own. Every signal goes through the worker's **pidfd** (opened before
  the child can be reaped), never a pid, so a late kill (a cancel racing the worker's own exit, or `Drop` after
  `exited` reaped it) reaches no other process. pidfds need Linux 5.3, so that is the pool's floor even with
  `krishiv.udf.sandbox=off` (the sandbox itself needs 5.13). A call's cancel kills only while the call holds the worker
  (`CallState.running`, cleared under its lock before the worker is given back). A starting worker's pidfd is
  set there before the greeting is awaited (`CallWatch::starting`), so a cancel kills it and the start ends at once.
- A worker that breaks the protocol (user code writing to fd 0, a result changed after it was sent) is
  `KRISHIV_PYTHON_WORKER_EXITED`; `INTERNAL_ERROR` is only for the server's own failures (memfd, socket calls).
- The bootstrap closes every descriptor above 2 before anything else (`close_range` through `ctypes`, or
  `os.closerange` up to the server's `RLIMIT_NOFILE`), and the interpreter runs with `-I` and an environment of
  `HOME`, `TMPDIR`, `LC_ALL`, `OPENBLAS_NUM_THREADS`, `OMP_NUM_THREADS`, `MKL_NUM_THREADS` (all `1`: one per
  core does not fit `RLIMIT_AS` on a many-core host) and the server's `TZ` (when set; `PoolConfig::time_zone`: a
  PySpark worker inherits the executor's zone) only. A free-threaded interpreter's workers get 2 GiB of address
  space when `krishiv.python.worker.memoryLimit` is unset (`PoolConfig::free_threaded_memory_limit`). With the sandbox off the bootstrap applies the rlimits itself.
- With the sandbox on and `allow_fork` off, the bootstrap's next statements stack a second seccomp filter that makes
  `execve`/`execveat` `EPERM` (`package::exec_deny_filter`), before `sys.path` changes: the parent-death signal is
  per thread, so an `exec` from any thread but the first (UDF calls run on such threads) would otherwise outlive
  the server. Test `udf_cannot_outlive_the_server_by_exec_from_a_thread`.
- **Tenants (P3-T072).** `Owner.tenant` (the principal's tenant, from Connect's `SessionOwner`; `None` in single-tenant
  servers) is part of the key, so a worker never serves two tenants (nor two sessions). The cap group is `Owner::group()`: the tenant, or the principal when it has no tenant and `Owner.capped` (authentication on; with it off every session is the one local principal and is in no group, so only `maxTotal`/`maxPerSession` bound it) (so one principal of a
  single-tenant server cannot take the pool either; threat model T-U4/T-D10). A group's live workers
  (`State::per_tenant`) and running calls (`calls.rs` `running_by_group`/`slots_by_group`, O(1) counters,
  `with_tenant_cap`) are capped by
  `krishiv.python.worker.maxPerTenant`, and its relation slots by one less (`slot_limit_for`), so one tenant cannot
  take the shared call threads and a tenant's tasks never wait behind its own. At the cap a tenant's longest-idle
  worker of another key is stopped, never another tenant's. `tenant_memory_limit` lowers `RLIMIT_AS` of tenant
  workers. A slot waiter of the same group holds back a later request of it (no starvation by the group's other
  sessions). An archive unpack runs under the general `memoryLimit`, not `tenantMemoryLimit`. Tests: `calls.rs` tenant tests, `tests/pool.rs` `*tenant*`.
- One worker serves one `Owner` (principal and session), one interpreter and one artifact set; reuse only within
  that key. Artifacts are reachable from the worker's working directory through links into a read-only directory
  (Spark's worker runs in a writable files directory): a recorded difference.
- Blocking work (spawn, socket I/O, waits) runs on the pool's threads, never on a compute worker.
- A relation task's server side writes to the worker only after the worker's `want`, so neither side blocks on a
  full socket while the other writes; the worker is given back before the task's results end.
- No `unwrap`/`expect`/`panic` in library code; errors carry an error class and SQLSTATE.

## Not here yet (design note §9 records why)
Per-query RSS accounting and `system.queries` visibility, the timing trailer, traceback shaping by the three
`spark.sql.execution.pyspark.udf.*Traceback*` flags, the memfd buffer ring, a `krishiv.*` key for the artifact
limit (the hosting server sets `PoolConfig::artifact_limit`) and the in-process opt-in:
PR-26c/26d, where the pool meets the session and the query. Also open (review 2026-11-13): the default-Docker
CI run of the sandbox suite.

## ADRs (in `../krishiv-internal/adr/`)
0022 (UDF isolation; process pool is the server default), 0046 (N1: client code is admin-only in server mode until
the sandbox is in use), 0029 (`unsafe` placement), 0028 (dependencies)

## Tests
`cargo nextest run -p krishiv-udf-pool --no-tests=pass` (unit tests need nothing; set `KRISHIV_TEST_UDF_PYTHON` for
`tests/pool.rs`) · `cargo clippy -p krishiv-udf-pool --all-targets -- -D warnings`.
