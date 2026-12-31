# krishiv-scheduler

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).
**Real code since:** P2-T176 unit 1 (fragmenter, in-process stage runner); coordinator, AQE and fault tolerance
follow (P2-T176 unit 2, P5).

## Purpose
Distributed scheduler: plans cut into stages, stages run as tasks, later across workers.

## Key files
Paths are relative to this crate.
- `src/fragment.rs` `fragment()`: cuts a `PhysicalPlan` at every exchange into `Stage`s (dependency order, root
  last); `PhysNode::ExchangeSource` in each exchange's place. Shared-plan and recursive-CTE bodies are not cut and run
  whole; a stage holding one, a `range`, a gather read by its rows, or a build-emitting join over a broadcast is
  `single`. A runtime filter whose producer and scan are in different fragments is dropped on both sides until
  P2-T177 unit 2 carries values across stages. Refuses unpinned hash exchanges, a hash exchange on a key the routing hash cannot hash
  (`HashScheme::routes`: nested, 256-bit decimal, time of day, day-time and month-day-nano intervals; checked when
  the plan is cut, so no map task fails on it), and a nondeterministic shared plan read by several stages. `Stage::dealable` lists the scans its tasks may split (`streaming_scans`: probe sides only);
  `stage_tasks` refuses splits dealt for any other scan, and a task without an entry for one of these.
- `src/split.rs` `split_nested_loops` (design P2-T052b, 2026-11-06): before fragmenting, a nested-loop join returning
  build rows over a broadcast becomes `Union[Exchange(RoundRobin)(NLJ{marks}), Exchange(RoundRobin)(UnmatchedBuild)]`;
  its local stage runs N tasks, each publishing a build-match bitmap; the runner ORs them (`merge_partials`, a missing one
  fails the query) and ships them in `TaskSpec::marks` to the one-task `UnmatchedBuild` stage. Needs `plan_schemas`
  (probe columns). `tests/nested_split.rs`.
  `plan_data_schemas`: the exchange and probe columns the planner wrote into the plan (`ExchangePlan::schema`,
  `NestedLoopPlan::probe_schema`); the runner and the simulated coordinator instantiate the plan unrun only when some
  are missing (a plan written without them). `tests/tpch_stages.rs` checks they equal the instantiated ones.
- `src/deal.rs` `ScanDealer`: a `StageSplits` dealing each scan by `ScanId` (`ScanDeal`: files or batches, in contiguous ranges); `TableDealer`: the listed files of named tables (P2-T178), used by the tests
  and the simulation's coordinator.
- `src/stages.rs` `StageRunner`: a `krishiv_exec::Scheduler` running the stages bottom-up over a `LocalShuffle`
  (on disk in the worker's spill scope), each task its own instantiation from a `TaskSpec`; the root stage is one
  task on the caller's query context. `StageSplits` deals leaf scans to tasks (the session's split planning plugs in
  here). One `BroadcastTables` per query: a broadcast join's table is built once and shared by the query's tasks
  (P2-T177 unit 3; `StageRunner::shared_builds` counts them). `with_broadcast_limit` caps their pool (else the query's
  `krishiv.exec.join.sharedBroadcastBytes`); a build past it falls back to one build per task (`broadcast_fallbacks`
  counts those). A map task's metrics end with it, so the runner sums its spill bytes (`task_spill_bytes`) and its
  operators' named counters (`task_counter`, e.g. `broadcast_shared` / `broadcast_fallback`, `spilled_partitions`).
- `src/metadata/` the cluster's metadata: what a new coordinator needs to go on after the old one is lost. Records in
  a fenced log, and one pure function that applies them. Rust types only so far: the stored form is not written yet.
  - `record.rs` `Record` (kinds 100 to 112: terms, origin, workers, queries, catalog, quotas, keys, notices); `query.rs`
    `Submit` and `QueryChange`, all that can happen to one query; `ids.rs` ids, `Secret` and `Opaque` (their `Debug`
    prints no content), `PayloadRef` (large values stay outside of the log).
  - `state.rs` `ClusterState::check` / `apply`: the rules of the cluster, `Refusal` and `Effect`; `rules.rs` the rules of
    one query: one winner per map and stage attempt, nothing but the outcome after a commit intent, a restore ends
    every query and keeps writes with an unknown outcome to look up. A refused record changes nothing.
  - `ledger.rs` `Ledger`: the state that is saved and the state ahead of it. A new record is checked against the latter,
    so it meets the ones on their way; one batch is in flight at a time.
  - `store.rs` `MetaStore`: the log with its terms, `StoreError` (`Unknown`: the batch may be saved, send the same one
    again), `Replica` (the store's own copy of the state, for snapshots).
  - `testing/` (feature `testing`) for the tests of every store: `suite.rs` `check_store` (random steps with faults from a
    seed), `memory.rs` a store in memory with `Defect`s that the suite has to find, `faulty.rs` lost and late answers,
    `events.rs` random records. Tests: `src/metadata/tests/`.
- `src/recovery/` what happens when a task attempt or its worker fails. `mod.rs` `Recovery`: one query's state machine,
  `on_event(Event, now)` gives `Order`s; no I/O or clock, nothing calls it yet. It holds the limits: failures, deaths of
  workers with proof, losses of workers, attempt numbers (takeover number times 1,024, plus a count), and a query in
  which all attempts wait. `failure.rs` `Failure`: the error class decides whether a task runs again and what counts; a
  test wants a decision for every `KRISHIV_*` class that worker code raises. `stall.rs` `StallWatch`: the worker's own
  watch over attempts without progress. A lost output ends the query for now.
- `src/workload/` `SlotShares`: divides the slots of a cluster between resource groups. Pure: number of slots, demand and
  clock in, the group for the next free slot out (`next_grant`). `mod.rs` counters and API; `entitle.rs` the slots each
  group should hold now; `pick.rs` which slots are open to a group and who is next; `amount.rs` slots in units of 10^-12,
  never floating point. `tests.rs` simulates tasks on its own clock and checks every grant on random trees against the
  rules written out a second time. Nothing calls it yet.
- `tests/tpch_stages.rs` TPC-H SF0.01 on stages (4 partitions, whole and dealt scans; 8 partitions under a 16 MiB
  pool) equals one worker.
- `tests/split_dealing.rs` every dealable source at several tasks: each row read once, a retried task reads the same
  rows, and the tasks in order give the one-task order.

## Invariants
- Tasks get only bytes-shaped inputs: the fragment (plan data) and a `TaskSpec`; nothing live crosses a task but the
  worker's `Exchange`.
- Tested with deterministic simulation (turmoil, ADR 0029) for crashes and partitions from P2-T176 unit 2.
- Hard subsystem: Opus.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0004, 0006, 0013, 0020

## Test
`cargo nextest run -p krishiv-scheduler --no-tests=pass` · `cargo clippy -p krishiv-scheduler --all-targets -- -D warnings`
