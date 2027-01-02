# krishiv-udf-pool: full map

Read on demand; not loaded with [`CLAUDE.md`](CLAUDE.md), which has one line per entry. Find an entry by file name.

## Key files
Paths are relative to this crate.
- `src/lib.rs` public surface and `run_trampoline_if_requested` (the binary's `__udf-worker` dispatch)
- `src/pool.rs` `Pool`, `PoolConfig` (from the `krishiv.python.worker.*` and `krishiv.udf.sandbox` keys), `Launcher`,
  `Owner`; the spawner thread, the caps, idle stop, `release`, and `Lease` (a worker handed to one call);
  `Pool::snapshot` (`PoolSnapshot`: live and idle workers, the three caps, `OwnerWorkers` per owner with a live
  worker; one short lock hold) and `Pool::monitor` (`PoolMonitor`, a weak view for the console's Resources page:
  `None` once the pool is gone, so a page never keeps workers running)
- `src/memory.rs` worker memory accounting. `Meter`: the reservation `python-worker` in the leasing query's pool, which
  follows `RssAnon + VmSwap` of the worker (and of its descendants when forks are allowed, at most 256 processes); one
  thread per pool reads every leased worker each 100 ms, and `settle` reads once more when the call ends. A refused
  growth kills the worker and the call fails with `KRISHIV_PYTHON_WORKER_MEMORY`. What was reserved for a worker killed for
  memory is given back after it is reaped (kept in its `Meter`, or in `Worker::refused_memory` after a refused lease). `Memory::attach` (from
  `Pool::attach_memory`) names the process pool that idle workers are charged to, as the spillable consumer
  `python-idle`: a spill request stops the workers idle longest. The thread never blocks on memory (a waiting growth is
  a future it polls). Not charged: data source calls, `foreach` and `foreachBatch` functions and a UDTF's `analyze`, which pass no query pool
- `src/worker.rs` one worker: handshake, `ensure_loaded` (a `udf` message), `run_batch` (a `batch` message), a
  relation task's messages (`start_task`, `task_event`, `send_frame`, `abandon`), the
  error mapping (`PYTHON_EXCEPTION`, `KRISHIV_PYTHON_WORKER_EXITED`, `KRISHIV_UDF_SANDBOX_UNAVAILABLE` for a trampoline
  that exits 125 before the worker greets the server; afterwards, or with the sandbox off, 125 is an ordinary exit) and the validating result readers `decode_result` (scalar) and `decode_batch` (a relation task's result, given the declared schema); `refuse_variant` refuses a VARIANT at any depth in a relation task's batches and in an `analyze` call
  that exits 125 before the worker greets the server; afterwards, or with the sandbox off, 125 is an ordinary exit) and the validating result readers `decode_result` (scalar) and `decode_batch` (a relation task's result, given the declared schema); `refuse_variant` refuses a VARIANT at any depth in every batch sent to a worker
  (a frame refused this way abandons the worker, which still waits for it)
- `src/worker/stateful.rs` the worker's side of a stateful streaming task (G19): `start_stateful` (the `stateful`
  message with two descriptors: the spec, sealed, then the state socket), `send_call`, `send_states` and
  `stateful_event`. The host writes only after the worker's `want` or `want_state`; an event out of turn is
  `KRISHIV_PYTHON_WORKER_EXITED`. Results are checked as a relation task's are; `change_schema` is that of the 208
  state changes
- `src/wire.rs` control messages (JSON, `SCM_RIGHTS`), memfds (`sealed_memfd`, `read_untrusted`)
- `src/runtime.rs` `SessionUdfs`: a session's payload store keyed by `(name, version)` as a `UdfRuntime`; its runner conf read at each `prepare` and `prepare_relation` from a `ConfSource` (`with_conf_source`, the session's live conf) or set with `set_runner_conf`; the session's DDL parser for the schemas of state variables (`with_schema_parser`; without one a stateful kind in a batch query is refused); a call of another kind than the payload's eval type (the store finds payloads by name and version only) is `KRISHIV_PYTHON_UDF_EVAL_TYPE_MISMATCH` before any worker starts (`check_eval_type`; a scalar call takes any scalar payload, `runs_as_scalar`: 100 or a `PythonEvalType::is_scalar` code, pinned to `worker.py`'s wrappers by a test, and the worker runs the payload's own eval type on purpose, since Connect registers a plain `@udf` as 100 and plans it as 101; a relation call needs its exact code, but for a grouped aggregate over a window, 202 as 203 and 252 as 253, `relation.rs` `runs_as`); each call
  runs on a pool call thread and is cancelled (worker killed, even one still starting) when its future is dropped
  (`with_worker`, shared with the relation tasks)
- `src/relation.rs` the relation kinds (PR-26c-2: map 205/207, grouped map 201/209/215/216, cogrouped map 206/210,
  grouped aggregate 202/217/252/254; PR-26c-3: window aggregate 203/253, run over a 202/252 payload as Spark runs
  one over a window, and scalar iterator 204/251; part B: the UDTFs 300/301/302, whose task message carries the
  call's `udtf` part, `udtf_message`: argument offsets and names, partition child indexes, `TABLE` offsets, the
  declared struct as Spark's JSON and `analyze`'s pickled result in hex; a UDTF payload's command is the
  cloudpickled class alone): `prepare_relation` checks the payload's eval type (the task
  message carries the kind it runs as), `open` starts one task per
  driver on a call thread that holds one worker for the task (wire `task`: frames on the worker's `want`, results
  as they come, `done`); `send`/`next` are two bounded channels (`send` resolves once the thread took the frame);
  dropping the task cancels it; a thread that ends without `done` or a failure (a panic, a job dropped unrun) is
  `INTERNAL_ERROR` (`Ending`), never a clean end; a `want` after `end` is a protocol break. `PoolSlots`: the
  session's relation slots, the call sites' capacity hint (design P3-T085 §3.3a)
- `src/stateful/` stateful Python streaming (G19, P4-T033; design `0.4-T033-stateful-python.md` §5), on every platform but
  for the worker side.
  `host.rs` `StatefulHost`, where the code runs (`reserve` a place, `launch` with a `TaskPort`), and `TaskPort`, the
  code's side of one task: calls and group states in, results, changes and state requests out. `krishiv-python`
  implements the host for an embedded session. Every wait of a port ends when the operator drops the caller.
  `worker_host.rs` (Linux) the host over the pool: a thread per task that copies between a port and a worker.
  `batch.rs` `transformWithState` of a batch query as a relation call (`RelationCallSpec::stateful`): a `BatchTask`
  runs krishiv-stream's operator for one epoch over a state in memory. It opens with its first frame, joins frames to
  about 8,192 rows or 16 MiB in fresh buffers (`joined_frames`: the operator charges whole buffers; a waiting frame is
  charged the buffers it keeps, a slice much smaller than those is copied first, and no room for the next one ends the
  wait), reads -1 as the watermark,
  fires the timers up to the time of `prepare` once after the rows, and ends the worker in order (`Order::End`), so
  that it is back in the pool; it needs `SessionUdfs::with_schema_parser` (PySpark sends state schemas as DDL).
  `caller.rs` `StatefulCallSpec` and krishiv-stream's `ProcessorCaller` over a host: with the pool one worker and one
  relation slot for the streaming task's life, taken at once or not at all (tasks never give theirs back, so waiting could
  hang the query); dropping the caller kills the worker. Each call's header has the epoch's number: the worker loads
  the function again for each epoch. `protocol.rs` `StateProtocol`: answers PySpark's own
  `StatefulProcessorApiClient` from a `KeyedStateServer`; our worker names a key by its
  number in the call or among its expired timers (`key_at`), since the values the code sees (a local time, `nan` for a
  null) may not lead back to it; it refuses keys outside the current call, ended iterators and another protocol version,
  and pages lists and maps (1 MiB or 1,000 rows; a
  page whose entries have all expired is skipped, not sent empty). A variable's TTL goes to krishiv-stream as it came. An error of the user's code (SQLSTATE
  class 0A, 22 or 42, or a reproduced Spark internal error) is answered with status 1 and raised by PySpark in that
  code, which may catch it; any other error (a breach, state, memory, cancellation) ends the attempt. `socket.rs` the framed state socket: a
  **socket pair**, not Spark's port or path, because a sandboxed worker may open neither; a length over 64 MiB fails
  the attempt before anything is allocated. `pickle.rs` and `convert.rs` the rows of the state as PySpark pickles them:
  a reader for plain values only, which runs no code and refuses every other opcode. `state.pb.rs` is generated from
  `proto/spark-state` by `tools/state-protogen` (`-- --write`): never edit it by hand
- `src/udtf.rs` (PR-26c-3 part B) `UdfRuntime::analyze_udtf` on the pool: a 300/301 payload's static `analyze`
  run on a worker of the owner on a call thread (wire `analyze`/`analyzed`), its answer read as a `UdtfAnalysis`
  (untrusted: an unreadable one fails the analysis); a Python failure is
  `TABLE_VALUED_FUNCTION_FAILED_TO_ANALYZE_IN_PYTHON` with Spark's message (the text after the traceback's last
  `PySparkValueError:`, `worker.rs` `analyze_message`); 302 has no `analyze` (`KRISHIV_PYTHON_UDF_EVAL_TYPE_MISMATCH`).
  The call's constants (a one-row Arrow batch, `analyze_input`) and the result (JSON) travel in memfds, never in
  a control message, the result capped at `MAX_ANALYZE_RESULT` on both sides (the analyze class); the worker
  converts each constant as Spark does (internal value, then `fromInternal`). A UDTF task's call data goes in a
  memfd too (`udtf_len`)
- `src/sources.rs` (P4 I6, IE-11c; design P3-T040 part 2 §5.3) a Connect client's Python data sources:
  `SourcePayload` (one per registration: a worker loads its class once), `SessionUdfs::source_class`, then
  `SourceClass::create` -> `SourceInstance::plan` (filters offered, partitions; no rows) -> `SourceRead::open`
  (one partition, a `PartitionRead` stream; `count()` of them, read in parallel as far as the pool's caps allow),
  each on a call thread, its worker killed when it is dropped (wire `source`/`sourced`; a read sends `result` per
  batch and waits for `next`; the class loads under eval type -1). Pickled state stays opaque bytes here, so steps may run on
  different workers; the reader is pickled before `partitions()` and each partition reads with a reader of its own, as
  in Spark. A `create`/`plan` failure is `PYTHON_DATA_SOURCE_ERROR` with Spark's action and type, a `read` one
  `PYTHON_EXCEPTION`, a stalled read over `SourceReadLimits::max_spill_bytes` on disk `KRISHIV_PYTHON_DATA_SOURCE_LIMIT`. The server's own bounds on an answer: 16 MiB pickled (no reservation counts it)
  and 1 MiB of typed JSON. Python side:
  `python/krishiv/_udf/source.py`; `tests/sources.rs`. `for_session` moves an instance or a planned read to another
  session's workers and files (a cloned session's views). Not here yet: memory accounting of a batch (the caller's
  scan reserves it), writes. No caller yet: Connect register and read come next
- `src/streams.rs` (P4, `pyds-streaming`) the planning reader of a streaming query over such a source:
  `SourceInstance::open_stream` -> `PythonStream` (`initial_offset`, `latest_offset`, `plan_batch`, `commit`; `read` of a
  partition, `fetched_rows` of a simple reader). Spark keeps one reader object per query and sources keep state on it,
  so the planner holds its worker, and one relation task slot, until it is dropped or a call fails (after the reader's
  `stop()`); that worker is never reused. Offsets are Python's JSON text, never parsed here. Failures:
  `PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR` with Spark's action, `PYTHON_DATA_SOURCE_ERROR` (`plan`, `initialize source`) for a
  source without a reader. Python side: `python/krishiv/_udf/stream_source.py`; tests in `tests/sources.rs`
- `src/stream_adapter.rs` (feature `streaming`) `PythonStreamSource`, a `PythonStream` as `krishiv-stream`'s `StreamSource`:
  one split; `commit` is deferred to the next batch's planning and a restart first plans the empty batch at its start,
  both as Spark does. No session starts such a query yet
- `src/stream_writes.rs` (P4, `pyds-streaming`) one batch of a streaming write to such a source:
  `SourceInstance::stream_writer` -> `StreamWriter::write` per partition -> `commit` or `abort` with the pickled
  messages, each step a call of its own with a writer of its own, as in Spark. `StreamWriteRows` collects a partition's
  rows first (16 MiB in memory, not reserved, then an unlinked temporary file up to `max_spill_bytes`), so no worker
  waits for rows that another call of the session has to make. The worker asks for them with `want` (`Worker::source_write`).
  Python side: `python/krishiv/_udf/stream_sink.py`; tests in `tests/sources.rs`
- `src/stream_sink.rs` (feature `streaming`) `PythonStreamSink`, the same as `krishiv-stream`'s `StreamSink`, at least once per
  batch: each task's commit message is its `PreparedTxn` payload (versioned), so a manifest that holds them lets a
  restarted query commit with a new writer; an epoch this run wrote that is missing from a commit's transactions is
  committed from the messages in memory; a commit that fails comes again under its batch id. A task without an
  input partition and without rows writes nothing and has no message; an epoch no task wrote is not committed. An
  aborted (declined) epoch is forgotten. A failed `write` or `commit` aborts the epoch once; a failed `abort` too gives Spark's
  "Writing job failed.". No session starts such a query yet
- `src/source_read.rs` `PartitionRead` and its `BatchSender`: one batch waits in memory for the consumer, and the
  worker makes the next only when that one was taken. A read stalled for `GRACE` while others wait for the pool
  (`CallThreads::contended`) writes its batches to an unlinked temporary file instead, so reads that nobody takes
  from never hold every worker (a merge or a join that drains one partition first would hang). Spilled batches are
  read back in `poll_next`, on the consumer's thread, and their disk is given back by whole file-system blocks from
  where the last hole ended (`Spill::given_back`: a punch frees no part of a block, so small batches add up first);
  the file is created outside the state lock
- Spark 4.1+'s result-schema check of the map kinds under
  `spark.sql.execution.arrow.pyspark.validateSchema.enabled` lives in `krishiv-exec`
  `src/python_relation/schema_check.rs` (`ARROW_TYPE_MISMATCH`, compatible nullability), shared by both runtimes
- `src/calls.rs` `CallThreads`: the bounded call threads (at most `maxTotal` threads, at most `maxPerSession`
  running calls per owner; the rest wait in a FIFO queue, not on a thread), and the relation task slots: at most
  `min(maxPerSession, maxTotal) - 1` per owner (all of them when that is 1) and `maxTotal - 1` in all (the threads
  are shared across sessions), taken all at once or waited for in arrival order (a `TaskTicket` per waiter,
  dropped when it stops waiting; no grant passes a waiter ahead of the same owner, or one waiting for room in
  all; with `maxTotal` 1 no task is granted while another owner's scalar call that arrived before it waits for the
  thread: tickets and queued calls share one arrival sequence, so neither kind starves the other).
  While a `foreachBatch` callback of an owner runs, the owner's requests (any may come from inside it) pass the
  other owners' waiters ahead: those may wait for the callback's own slot. Waiters of the same owner keep their
  turn, so later requests never starve the callback's, except one that callbacks and streaming queries leave no
  room for (`served_by_waiting`) and the owner's next callbacks (they may wait behind an owner that waits for the
  running one). The callback's slot itself is taken in arrival order, so the passed waiters get
  their turn. `try_take_now` is the no-wait form (no ticket, no waker) for slots kept for a streaming query's life
  (`take_slots`, never queued). Such a slot comes back only when its query ends, so `take_slots` refuses a request
  that only that could serve (`SlotTake::TooMany`, `KRISHIV_PYTHON_WORKER_LIMIT`) instead of letting it wait, and
  `try_take_now` wakes the waiters it may have blocked, which then refuse themselves (the check and the
  waiter's place in the queue are under one lock). A `foreach` call holds no slot but its caller waits for it on a
  thread (`submit_waited`): it is refused when the streaming queries' slots leave it no call, and dropped from the
  queue when a later query takes the last one (`foreach.rs` reports both as `KRISHIV_PYTHON_WORKER_LIMIT`,
  with the setting that refused the call: `calls.rs` `Bound`). A task with
  its slot is submitted ahead of the queue (`submit_task`); with
  `maxPerSession` 1 a scalar call beside an open task is `KRISHIV_PYTHON_WORKER_LIMIT`
- `src/artifacts.rs` (PR-26c-3) a session's pyfiles and archives (`SessionUdfs::set_artifacts`, `PythonArchive`
  with its `#fragment` alias): paths checked by the first call that needs them, not when set (absolute, lexically canonical, a regular file opened by
  `openat2` with `RESOLVE_NO_SYMLINKS`: no symbolic link anywhere, `INVALID_ARTIFACT_PATH`; an alias plain, not
  empty, hidden or with a `/`, `INVALID_ARTIFACT_PATH`; one name once across pyfiles and archives,
  `ARTIFACT_ALREADY_EXISTS`; the device and inode pinned then), prepared once per set by the first worker start into
  a directory of the pool (each file opened again the same way and refused unless it is the file checked; `py/`,
  the files directory, holds the pyfile copies and each archive unpacked into `py/<alias or file name>/`: the
  archive copied to `in/` and that copy unpacked by `unpack.py` with the worker interpreter, sandboxed when the
  sandbox is on, killed through its pidfd on a cancel; `tarfile`'s `data` filter, a hard or symbolic link counted
  at its target's size), within `PoolConfig::artifact_limit` (`KRISHIV_PYTHON_ARTIFACT_REFUSED`; the disk peaks at
  twice the limit while the last archive's copy and its unpacking coexist); only a failure about the artifacts is
  kept for the set (`Failure::lasting`, and the `MAX_TIMEOUTS`th timeout), a cancel, timeout or server I/O failure
  is retried by the next call, and the set's lock is not held while it is made; the directory is the worker's only
  extra read path; `py/` and each zip or egg go on `sys.path` (index 1, Spark's `add_path`) after the worker's own
  imports, an unpacked archive does not (as Spark); each entry of `py/` is linked into the worker's own working
  directory (`pool.rs` `link_files`); the pool key carries the set's id (a worker never serves another set)
- `src/inspection.rs` `Inspection`: the listed interpreters inspected on a thread of their own, started by
  `Pool::new` so the server's listeners open before Python has imported its libraries; `checkout` waits for it
  (cancellably), `Pool::interpreters` and `Pool::refusal` wait for it (`PoolMonitor::refusal` does not: the server's start-up notice
  polls it); no usable interpreter is `KRISHIV_PYTHON_WORKER_MODULE_MISSING` when a listed interpreter ran but lacks `pyspark` or
  `pyarrow` (it names the missing modules), else `KRISHIV_PYTHON_WORKER_UNAVAILABLE` (none listed, or none could be
  inspected; the reason is each interpreter's) (the client reads the fix, never the paths: `PoolMonitor::operator_refusal`
  adds each rejected interpreter's path and reason for the server's start-up line on standard error); a thread that unwinds leaves an
  `INTERNAL_ERROR` refusal, never a waiter waiting for ever; the pool's drop (`Inner`) stops it and joins its
  thread, so no inspection process outlives the pool (its timeout lives on that thread)
- `src/interpreter.rs` the startup record of each listed interpreter (version, read paths, packages) and `choose`;
  the inspection runs in a process group of its own, its output read while it runs (capped, under the timeout)
- `src/package.rs` the embedded worker package and the `-c` bootstrap (`bootstrap_for`: the worker with its
  artifact paths, or `unpack.py` for one archive)
- `worker/krishiv/_udf` a symbolic link to `python/krishiv/_udf` (one copy of the Python code; `cargo package`
  copies the files through it; one link rather than one per file, so ruff, which lints them under `python/`, does
  not lint them again without that config). The worker program is `python/krishiv/_udf/pool_worker.py`; `_host.py` switches the
  wrappers' names between the `krishiv` facade (in-process) and `pyspark` (here)
- `python/krishiv/_udf/relations.py` (through the link) the relation kinds' runners, Spark 4.2.0's per-eval-type
  loops of `worker.py` over the engine's frames (host-agnostic: the in-process runtime of PR-48 can reuse them)
- `python/krishiv/_udf/stateful.py` (through the link) the stateful kinds' runners: 211 to 214 hand the state socket
  to PySpark's own client and call the processor's `init`, `handleInputRows`, `handleExpiredTimer` and `close`; 208
  reads the group states in pages and returns the changes. A processor is unpickled again for every epoch, as Spark
  does. The message formats are in the module doc of `pool_worker.py`
- `tests/relations.rs` each relation kind through the pool with real workers (same interpreter rule as below)
- `tests/stateful.rs` a `StatefulOperator` over the pool with real workers: state, timers and timeouts over epochs, a
  user error, no free worker (same interpreter rule as below; `transformWithState` needs a client of Spark 4.1+)
- `tests/stateful_goldens.rs` (feature `streaming`; `streaming-state` adds the cases that reuse a checkpoint) the 40
  cases of `tests/spark-golden/streaming/stateful-python` run through a session and a real worker, compared with what
  Spark gave: rows per batch, error class, end of the query. `tests/stateful_cases.py` records each case's calls and
  input files with the generator's own code; `stateful_goldens/recorded.rs` reads one file per batch, as the
  generator did. `KRISHIV_TEST_CASE=<id>` runs one case. One test restarts a recorded query with other values (goes on)
  and with another key type (refused)
- `tests/udtf.rs` the UDTFs through the pool: `eval`/`terminate` per kind, a partitioned `TABLE` argument, the
  `UDTF_*` errors, `analyze` and its result reaching `__init__`, large and oversize `analyze` data, constants of
  each type; `python/krishiv/_udf/udtf.py` is the Python side (a port of pyspark 4.2.0's `read_udtf` and
  `analyze_udtf.py`)
- `tests/window_iter_goldens.rs` PySpark 4.2.0's goldens for window aggregates and scalar iterators
  (`python/tests/pyspark_udf/window_iter/goldens.json`) replayed as SQL on a `krishiv_session::Session` over the
  pool, and grouped-aggregate UDFs in SQL `GROUP BY` with the shapes Spark refuses
- `tests/udtf_goldens.rs` (PR-26c-4) PySpark 4.2.0's UDTF goldens (`python/tests/pyspark_udf/udtf/goldens.json`)
  replayed as SQL on a `krishiv_session::Session` over the pool: `export_cases.py` (run by
  `KRISHIV_TEST_PYSPARK_PYTHON`, a full PySpark 4.2.0) records each case's UDTFs, cloudpickled, and its SQL;
  `KNOWN_GAPS` and `INCOMPATIBLE` (recorded in known-differences) must still differ. A 300 UDTF's rows are
  converted as Spark's JVM converts them (`udtf.py` `_from_java`); the JVM's own errors come back as the worker
  error kind `spark` (`worker.rs` `spark_error`: `STRUCT_ARRAY_LENGTH_MISMATCH`,
  `NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION`). The same file replays every statement of Spark 4.2.0's
  `udtf/udtf.sql.out` with the suite's own test UDTFs (`python/tests/pyspark_udf/udtf/suite_udtfs.py`, exported by
  `export_suite.py` to `tests/goldens/udtf_suite.json.gz`); it is the cover of the golden runner's
  `divergence-python-test-udtfs` cases
- `tests/pool.rs` real workers: needs `KRISHIV_TEST_UDF_PYTHON` (Python >= 3.11 with `pyspark-client`, `pyarrow`,
  `pandas`); without it the tests pass with a note unless `KRISHIV_UDF_POOL_REQUIRED` is set (the CI job sets both)
