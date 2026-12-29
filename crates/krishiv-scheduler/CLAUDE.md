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
  `fragment_with(.., FragmentOptions)`: `exchange_filters: false` (a live worker lacks plan feature
  `exchange_filters`, ADR 0040) keeps the cross-stage filters off the exchanges, dropped on both sides.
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
- `src/connectors.rs` `ConnectorDealer`: a `StageSplits` dealing the partitions of the planned SDK connector scans as contiguous ranges
  (a task with none gets an explicit empty entry), other scans left to the dealer it wraps. `StageRunner` plans them once per query;
  a connector write is in the root stage, so it is one task. `krishiv-sim`'s cluster does not plan connector scans.
- `src/stages.rs` `StageRunner`: a `krishiv_exec::Scheduler` running the stages bottom-up over a `LocalShuffle`
  (on disk in the worker's spill scope), each task its own instantiation from a `TaskSpec`; the root stage is one
  task on the caller's query context. `StageSplits` deals leaf scans to tasks (the session's split planning plugs in
  here). One `BroadcastTables` per query: a broadcast join's table is built once and shared by the query's tasks
  (P2-T177 unit 3; `StageRunner::shared_builds` counts them). `with_broadcast_limit` caps their pool (else the query's
  `krishiv.exec.join.sharedBroadcastBytes`); a build past it falls back to one build per task (`broadcast_fallbacks`
  counts those). A map task's metrics end with it, so the runner sums its spill bytes (`task_spill_bytes`) and its
  operators' named counters (`task_counter`, e.g. `broadcast_shared` / `broadcast_fallback`, `spilled_partitions`).
- `tests/connector_stages.rs` an SDK connector on stages: planned once, each partition read once, one commit or one abort.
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
