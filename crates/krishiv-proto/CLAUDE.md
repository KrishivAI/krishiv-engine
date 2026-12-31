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
- `src/leader.rs` the leader: one task owns the state, one ordered call queue per worker, the last stage runs here.
  `--pause-at output:2` stops it for good at a saved record (tests). `--exchange pipelined` lets stages stream to each
  other where `src/edges.rs` allows it; the event `query_exchanges` lists every exchange with the reasons
- `src/sched/gang.rs` groups of stages joined by pipelined exchanges: all tasks start together, or start again together
- `src/version.rs` the wire version of a process (`--wire-version`, reads its own and the one before) and the active
  version (`--active-version`, what a leader writes); `src/sched/pin.rs` ties a query to workers of one version
- `src/sched/slow.rs` which worker is slow, from task times and read times, and what is done: `--slow-worker
  exclude,duplicate,rerun` (off by default). `--slow FACTOR[:TASK_MS[:READ_MS]]` makes a worker slow (tests)
- `src/pipe.rs` `PipeExchange`: the streams of one task (`DoExchange` with credits), other exchanges go to the kept one
- `src/journal.rs` the records a leader saves and the state a standby rebuilds from them; `src/lease.rs` how long a
  leader may give orders
- `src/commit.rs` puts the rows of a query (`submit --into DIR`) in files and one commit `_commits/<version>`, made by a
  hard link that fails if the version is taken; `src/leader/write.rs` the leader's part of it
- `src/worker.rs` a worker: runs map tasks, keeps outputs on disk until the query is released, resends reports;
  `--die-holding-outputs` ends the process at a point where its outputs are needed, `--damage-output` damages one
  committed output, `--fault fail|die|slow:stage.partition[:ms]` acts in the first attempt of one task (tests)
- `src/flight.rs` `DoGet` server, `TaskExchange` (reads from the recorded locations), `PeerStream` (one stream per
  peer and task)
- `src/net.rs` how map outputs travel (E14): `--shuffle-codec`, `--link-gbit` (a limit per process and direction) and
  `--shuffle-store` (one object per map output in an S3 store; readers ask the worker only for the place). `tests/experiments/e14.rs`
- `src/store.rs` `MetaStore`, the fenced log and lease a leader needs, and `FileStore`, a stand-in on one file;
  `src/store_net.rs` the `store` mode and its client. No result about a store may be taken from the stand-in
- `src/submit.rs` the client; `src/session.rs` tables and one process's engine; `src/task.rs` task descriptors
  (copied from krishiv-sim). `Host::cut` cuts a plan into stages and tasks, for the leader and for the edge list
- `src/edges.rs` which exchanges may be pipelined under PRE-9's rules, with the reasons against the others.
  `tests/edges.rs` lists the edges of the 22 queries (`KRISHIV_PROTO_DATA`,
  `KRISHIV_PROTO_TEST_SLOTS`, `KRISHIV_PROTO_MAX_PARTITION_BYTES`)
- `tests/processes.rs` starts real processes: 22 TPC-H queries at SF 0.01 on two workers equal one process,
  also when a worker or the leader dies. The runs on larger data are in
  `tests/experiments`: `experiment.sh NAME`, with their pass lines in `EXPERIMENTS.md`

## Invariants
- Rows of a pipelined exchange are never kept: a failure in a group starts all of its stages again with a higher
  generation. Only the group's last stage has outputs that are recorded. A task whose stream broke reports `broken`,
  and the leader waits a short time for the task that has the real reason.
- An order to cancel stops the tasks given before it; the query's later tasks may run. Only a release is final.
- After a takeover a query goes on with blocking exchanges: workers stop its tasks with streams before they say what
  they hold.
- Streamed rows come in no fixed order. A stage that deals its rows by their order (round robin, range) therefore reads
  no stream; `first` or `collect_list` over a stream may differ between two runs, as in Spark after a shuffle.
- A map output is read only from the worker, stage attempt and attempt that the leader recorded; the first committed
  attempt wins. An output that is lost (its worker, or three failed reads) is made again under a new stage attempt and
  takes the old one's place; only the lost partitions run again.
- Tasks of one job on a worker share their broadcast tables, and a failed build stays failed. So a task that fails
  replaces the job's tables, and a loss that one task meets is reported by each task that shared them.
- Nothing follows from a decision before its record is saved: not the answer to a submit, not the next stage, not the
  first row to the client, not the release of outputs. A leader stops by its own clock (`STEP_DOWN`) before the store
  gives the lease to another (`LEASE`).
- A new leader rebuilds its queries from the log and asks the workers what they hold; a worker that does not come back
  in time loses its outputs. Attempt numbers of the n-th takeover start at n × 1024, so no two leaders
  give out the same.
- An error that would come again (SQLSTATE classes 0A, 21, 22, 23, 42) ends the query at once; others are tried again.
- Reports and heartbeats belong to an incarnation (one registration of a worker); those of an old one are dropped.
- Heartbeats run on a thread of their own, so busy tasks cannot delay them.
- The last stage runs again only while no row was sent to the client; after that the query fails. After a
  takeover it runs again only if no `Released` record was saved; otherwise the client gets `KRISHIV_RESULT_STREAM_LOST`.
- A worker refuses a call of an older term; the protocol and the required features are checked on every call.
- A query without an execution seed is refused: a task that runs again must repeat its rows.
- Every wait on another process has a time-out.
- An attempt that lost to its second attempt counts against its worker if it ran too long already; else second attempts
  would hide a slow worker for ever.
- A slow worker is never lost for being slow: it gets no new tasks for a while and keeps its outputs. A second attempt
  runs on another worker, the first to commit wins, the other is cancelled. Tasks of a group get no second attempt.
- A query runs on workers of one version, saved as `Pinned`; when none is left it goes on with the other version.
  Versions too far apart are refused by name (`KRISHIV_VERSION_MISMATCH`), and such a worker or leader ends.
- A leader that cannot read the log's version does not lead. The switch of the active version is a restart of the
  leaders after every process reads it.
- A write goes: files, `Intent` record, commit, `Committed` record, `Ended` record, answer. Once its intent is saved the
  query is out of the scheduler and nothing may fail it; a later leader looks for the write in the history first and
  commits only if it is not there. If the history since the intent's base has a gap, the outcome is
  `KRISHIV_COMMIT_STATE_UNKNOWN` and the files stay.
- The id of a write comes from the client's key, not from the query id: a restored store may give out an id again.
- `#![forbid(unsafe_code)]`.

## ADRs (in `../krishiv-internal/adr/`)
0013, 0029, 0040

## Tests
`cargo nextest run -p krishiv-proto` · `cargo clippy -p krishiv-proto --all-targets -- -D warnings`
