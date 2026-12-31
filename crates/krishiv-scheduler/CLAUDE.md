# krishiv-scheduler

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).
**Real code since:** P2-T176 unit 1 (fragmenter, in-process stage runner); coordinator, AQE and fault tolerance
follow (P2-T176 unit 2, P5).

## Purpose
Distributed scheduler: plans cut into stages, stages run as tasks, later across workers.

## Key files
Paths are relative to this crate.
- `src/fragment.rs` `fragment()`: cuts a `PhysicalPlan` at every exchange into `Stage`s (dependency order, root
  last); `PhysNode::ExchangeSource` in each exchange's place. The body of a shared plan is a stage of its
  own, run once: it writes a kept exchange and each `SharedRead` becomes its source (`StageInput::dealt`: every read is in
  the streaming pipeline, so the stage's tasks share the partitions). A recursive CTE is not cut and runs whole, with the
  shared plans that read its table; a stage holding one, a kept exchange read both ways, a `range`, a gather read by its rows, or a build-emitting join over a broadcast is
  `single`. A runtime filter whose producer and scan are in different fragments is dropped on both sides until
  P2-T177 unit 2 carries values across stages. Refuses unpinned hash exchanges, a hash exchange on a key the routing hash cannot hash
  (`HashScheme::routes`: nested, 256-bit decimal, time of day, day-time and month-day-nano intervals; checked when
  the plan is cut, so no map task fails on it). `Stage::dealable` lists the scans its tasks may split (`streaming_scans`: probe sides only);
  `stage_tasks` refuses splits dealt for any other scan, and a task without an entry for one of these.
- `src/fragment/indeterminate.rs` `Reason`: why a second run of a stage's task may give other rows (`Stage::indeterminate`).
  A stage is marked unless every node, scan and its exchange are known to repeat, so a missing rule costs a larger rerun,
  never wrong rows. Judged from the plan when it is cut; the coordinator may still set the mark before the stage's first
  task is sent (a connector that decides when the query runs). Nothing reads the mark yet.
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
  An exchange has one reader (`one_reader_each`; a second is an internal error), except a broadcast and a kept exchange
  (`Partitioning::Kept`, codec feature `exchange_kept`: one partition per writing task). A stage that
  deals one runs as many tasks as it has partitions (at most `partitions`) when nothing else splits the stage; the runner
  deals by committed bytes (`deal_partitions`), `stage_tasks` by number; `Kept { ordered: true }` goes whole to task 0. Any
  other read takes all of it. A plan whose `SharedPlan::schema` is missing takes it from `with_shared_schemas`.
- `src/workload/` `SlotShares`: divides the slots of a cluster between resource groups. Pure: number of slots, demand and
  clock in, the group for the next free slot out (`next_grant`). `mod.rs` counters and API; `entitle.rs` the slots each
  group should hold now; `pick.rs` which slots are open to a group and who is next; `amount.rs` slots in units of 10^-12,
  never floating point. `tests.rs` simulates tasks on its own clock and checks every grant on random trees against the
  rules written out a second time. Nothing calls it yet.
- `tests/tpch_stages.rs` TPC-H SF0.01 on stages (4 partitions, whole and dealt scans; 8 partitions under a 16 MiB
  pool) equals one worker.
- `tests/shared_bodies.rs` shared plans read by several stages: one run, the same rows, each partition read once.
- `tests/split_dealing.rs` every dealable source at several tasks: each row read once, a retried task reads the same
  rows, and the tasks in order give the one-task order. `split_dealing/task_ids.rs`: ids and random draws do not repeat between
  tasks or stages, and an attempt run again draws the same.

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
