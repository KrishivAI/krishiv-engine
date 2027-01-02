# krishiv-exec

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).  
**Real code arrives:** P2; hash tables/spill: Opus.

## Purpose
Batch execution engine: operators, pipelines, morsel scheduling within a node.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-exec/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout (P2-T050)
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `operator.rs` Source/Operator/Sink traits
- `pipeline.rs` ExecNode + PipelineBuilder
- `driver.rs` the pipeline driver
- `input_coalesce.rs` the driver's `InputCoalesce`
- `runner.rs` QueryRunner / Scheduler
- `channel.rs` bounded result stream
- `executor.rs` Executor seam + TokioExecutor
- `idle.rs` `QueryRun` and the `krishiv-release` thread
- `context.rs` QueryContext/TaskContext/MemoryHandle
- `kept.rs` what blocking work holds while it runs (`keeping`, `kept`): a session action stays listed until the work ends
- `morsel.rs` cursor + finalize countdown
- `testing.rs` test operators
- `numbering.rs` the partition index each operator of a `UNION ALL` group sees
- `output_spill.rs` spill hook of finished breaker output
- `cohort.rs` `reserve_in_cohort`: a request the pool refuses waits while another member of a query cohort holds memory it frees on its own
- `loom_model.rs`
- `operators/` stateless operators: `scan.rs` MemoryScan + `ScanPushdown`
- `bad_rows.rs` `BadRows`, the rows skipped under `onBadRecord=skip` or `dead_letter`; `physical/instantiate/bad_records.rs` which operators skip
- `filter.rs`
- `project.rs`
- `limit.rs`
- `sample.rs`
- `union.rs`
- `spilled_scan.rs` `SpilledScan`, one driver streaming a spill file a batch at a time under its own consumer
- `partitioned_scan.rs` `PartitionedScan`, a source's partitions read in parallel
- `expr.rs` the `Predicate`/`ScalarExpr` evaluator interface the physical planner plugs in
- `select.rs` `Selection` and `RowSelect`
- `hash.rs` shared hash-table blocks
- `aggregate/` hash aggregate: `mod.rs` spec + Spark result types, `bitmap.rs` the bitmap aggregates, `hll_sketch.rs` the DataSketches HLL aggregates
- `file_scan.rs` FileScan/FileScanSource over any `krishiv_io::FileFormat`
- `file_write.rs` FileWriteSink + FileWrite. End-to-end tests over the mock format
- `join/` hash join: `mod.rs` API + Spark semantics
- `keys.rs` row-format keys, seeded foldhash, radix partitions
- `table.rs` row arena + `JoinTable`
- `build.rs` build sink
- `direct.rs` the direct index of a small build
- `probe.rs` probe operator + match cursor
- `probe/held.rs`: the survivors of a fused row stage that keeps under a quarter of a batch, copied into one held buffer and probed once a full batch
- `grace.rs` spill partitions, flush-phase grace join
- `block.rs` a partition's chunks kept few: the probe side's tiered merge, the build side's cut into the arena's 2^14-row blocks
- `output_cap.rs` `OutputCap`: a hash join output batch ends at `batch_size` rows or a byte target
- `nested/build.rs` the nested-loop join's build sink, `nested/build/combined.rs` the spill hook of its ended drivers' rows
- `broadcast.rs` `BroadcastTables`, a worker resource
- `planner/aggregate.rs` aggregate lowering; a `GROUP BY` key that other column keys determine is not hashed (`tests/planner/dependent_keys.rs`)

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `src/change_source.rs` a table's changes between two versions, which `TableProvider::change_source` returns
- `src/connector/mod.rs` the registry of SDK connectors, their options and errors
- `src/connector/plan.rs` `plan_connector_scans`: a plan's connector scans planned once, on the driver
- `src/physical/connector_splits.rs` `ConnectorSplits`, a task's part of a planned connector scan; `src/physical/task_secrets.rs` `TaskSecrets`
- `src/mv_table.rs` the MV table contract the lake connectors implement; `src/mv_table/writer.rs` the writer in a sink's mark
- `src/mv_table/lost_mark.rs` what a sink does with a group commit when its mark is lost
- `src/profile/scans.rs` `profile_scans`: the named tables a plan scans and the columns its filters compare with values by `=`/`IN`
- `src/carrier.rs` moves a value between decimal, string, binary and list carriers and between the calendar struct and `Interval(MonthDayNano)`
- `src/operator.rs` Source, Operator and Sink traits
- `src/driver.rs` the pipeline driver: yields, memory waits, spill servicing, cancellation
- `src/runner.rs` `QueryRunner` and the scheduler
- `src/files.rs` `FileReads`: reads by path listed and their schema inferred, or taken from a user schema; `src/files/left_out.rs` the unlisted and missing files of a commit log
- `src/profile/hints.rs` `hints(plan, metrics, settings)`, the advisor
- `src/profile/diagnosis.rs` `diagnose(profile, settings)`: why a finished query was slow, from its saved profile alone
- `exchange/stream/` the stream exchange: `route.rs`, `align.rs` `EpochAligner` (the one alignment state machine), `reader.rs`, `writer.rs`
- `src/physical/mod.rs` `PhysNode` and `PhysicalPlan` as serializable data
- `src/physical/stream.rs` the incremental-view stream nodes and the streaming source as plan data
- `src/physical/instantiate/stream_ops.rs` a streaming plan's filters, projections and generators as operators, compiled again per epoch
- `src/planner/incremental.rs` `plan_incremental`: a view's change plan to the incremental physical nodes
- `src/physical/instantiate/stream_join.rs` `stream_join_predicates`: the compiled one-sided conditions and residual of a `StreamSymmetricJoinPlan` (S13); `delta_join_residual`: the compiled residual of a delta join (0.4 M1)
- `src/planner/event_time.rs` `withWatermark` as `PhysNode::StreamWatermark`: numbers a query's watermarks
- `src/planner/stream_dedup.rs` a stream's deduplication as `PhysNode::StreamDedup`
- `src/physical/stream.rs` `StreamDedupPlan`: a stream's `dropDuplicates` / `dropDuplicatesWithinWatermark` as plan data (P4-T032)
- `src/physical/stream.rs` `StreamLimitPlan`, `StreamTopNPlan`, `StreamWindowPlan`: a stream's LIMIT, per-partition top-N and window functions as plan data (P4-T034)
- `src/planner/mod.rs` physical planner; `src/planner/runtime_filter.rs` runtime-filter sites
- `src/planner/transfer.rs` predicate transfer (F-39, off by default): `src/physical/transfer.rs` its steps, `src/physical/instantiate/transfer.rs` their run
- `src/planner/build.rs` `Planner::demand`: a projection or an aggregate passes the columns it reads down through filters, aliases
- `src/planner/build_project.rs` an exact, narrowing expression above an inner hash join computed on the build input before its table is built
- `src/planner/subquery.rs` uncorrelated scalar and `EXISTS` subqueries: one sink per deterministic plan, one per occurrence otherwise
- `src/operators/mod.rs` stateless operators
- `src/aggregate/mod.rs` hash aggregate; `src/join/mod.rs` hash join
- `src/rows/mod.rs` row-table layout and pages shared by aggregate and join
- `src/rows/row_value.rs` `RowValue v1`: a full row stored as a state value
- `src/ivm/agg_state.rs` the invertible aggregate state `IncAggregateOp` wraps
- `src/ivm/weighted.rs` the weighted multiset under the per-row IVM states
- `src/loader/` the ML data loader below its Python surface (ADR 0081): `rng.rs` generator and `order.rs` lanes, windows, steps (order version 1, recorded in `tests.rs`: never edit, add a version), `defaults.rs` lanes and window, `bounds.rs` memory per rank, `state.rs` resume, `units.rs` row groups listed, counted, bound to today's files and read in order, `gather.rs` `RankLoader`, a rank's steps, `plan.rs` the plan file and its hashes, `summary.rs` the read hash's facts, `marks.rs` the expressions and operators a loader query may hold
- `src/ivm/arrangement.rs` the join arrangement `DeltaJoinOp` wraps
- `src/ivm/match_count.rs` the matches of a preserved row (outer, semi, anti, existence joins; `StreamMatchJoin` wraps it)
- `src/ivm/recompute.rs` `RecomputeGroupsOp`'s state
- `src/ivm/partitions.rs` `RecomputePartitions`: the same recompute with several output rows per key (windows)
- `src/ivm/ordered.rs` the ordered states: `TopN` (`ORDER BY` under a `LIMIT`), `AsOf` (as-of joins) and `ThetaJoin` (joins with no equality), over one key layout in sort order
- `src/ivm/fixpoint.rs` a recursive CTE's change level by level (`LoopState`), and `LoopJoin`, the join state inside its recursive term
- `src/ivm/distinct.rs` `DistinctOp`'s state: `distinct` = `norm(key) ‖ RowValue(key, every float normalized)` → weight
- `src/ivm/serve_index.rs` `ServeIndexOp`'s state: `norm(pk)` → the full output row
- `src/ivm/temporal.rs` `TemporalFilterOp`'s state: rows that appear or expire as the refresh time moves
- `src/rows/norm_key.rs` `norm v1`: the IVM state key's lookup prefix in Krishiv's own prefix-free
- `src/window/mod.rs` window operator and plan types
- `src/operators/file_scan.rs` and `file_write.rs` file scan and write operators over `krishiv-io`
- `src/planner/write.rs` `WriteMode`, `WriteRequest` and `TableCapabilities`
- `src/planner/ingest_mark.rs` `IngestMark` and `IngestMarks`, the push-ingest offsets a write moves with its rows
- `src/python_udtf.rs` the UDTF call data a relation call carries and the `analyze` seam
- `src/python_eval.rs` the UDF seam for Python and WebAssembly: `UdfRuntime::prepare`, `PreparedUdf` `start`/`call`/`finish`
- `src/result_ipc.rs` checked reading of an Arrow IPC result untrusted code wrote
- `src/python_relation.rs` the Python relation seam
- `src/planner/row_level.rs` the row-level interface
- `src/physical/mod.rs` `PhysNode::TableWrite`: the rows of its input written into a table provider's sink
- `src/planner/ndv_sample.rs` `FileTable::sample_distinct`
- `src/planner/key_count.rs` `FileTable::discover_unique`

## Extension points
- New operator: follow skill `krishiv-operator`; stateless ones go in `src/operators/`, stateful ones next to aggregate or join.
- New plan node: a `PhysNode` variant in `src/physical/mod.rs` with its builder in `src/physical/instantiate.rs`; the planner validates it with the same builder.
- `src/physical/order.rs` `PhysNode::order_insensitive`: may one lost task of a stage run again alone. Its matches name every operator, aggregate and window function, so a new one needs a decision; when in doubt, `false`.

## Invariants
- All memory through krishiv-memory reservations; every spill path tested with tiny-memory tests.
- Only the driver yields, awaits memory, spills or checks cancellation; `execute`/`sink` stay sync and bounded.
  Exception: a breaker's finished in-memory result, owned by no driver, spills on a task of its own
  (`output_spill.rs`: aggregate and sort results, an aggregate's combined driver tables until `finalize` (`aggregate/sink/combined.rs`), a nested-loop build's combined rows until `finalize` (`join/nested/build/combined.rs`), and a hash join build's finished tables until the first probe driver
  reads them, `join/build.rs` `IdleBuild`); the coordinator drops a finalized state after its last reader.
- At query end (success, error, cancel) the query pool is empty: tests assert it.
- Cancellation-safe, no blocking in async; metrics feed EXPLAIN ANALYZE. Exception: the idle round's closures (`idle.rs`) wait up to 5 ms on a worker for their peers, only while no query runs, and end within 1 ms of a query start.
- New operators follow skill `krishiv-operator`.
- Physical plans are serializable data: plan types in `physical/` hold no `Arc<dyn …>`, locks, atomics or cells
  (`PlanData`, `cargo xtask source-guard`); scan sources, spill scopes, runtime-filter and subquery cells are
  created at instantiation. Review question for every change: does this assume one process?
- Security barriers (E14): `planner/barrier.rs` plans a barrier's input with no node of its own, adds its scans to the planner's guarded set and clears its runtime-filter sites (no join's build filters a scan inside it; a barrier's own rows may still filter another scan); probe fusion skips a guarded scan; a scan that decides once (a Python data source) is not asked to decide under a barrier (`Planner::barriers`): it reads with nothing pushed and the whole policy `Filter` stays above it, so no user code takes a policy conjunct out of the plan; one that can only read through its decision (`decides_without_filter`: a table its catalog plans) is asked with nothing offered; `PhysicalPlan::guarded` carries the set (coordinator-side, not in the codec: `without_guarded` for a round-trip comparison; `into_write`/`into_table_write` keep it), and `profile_scans` lists no compared column for a table any guarded scan reads. A pass that reads the set runs on the coordinator; one elsewhere needs a codec mark first (P5). Tests `tests/planner/barrier.rs` and `tests/planner/decided_scan.rs` (the deciding scan).
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0006, 0007, 0011, 0013

## Tests
`cargo nextest run -p krishiv-exec --no-tests=pass` · `cargo clippy -p krishiv-exec --all-targets -- -D warnings` ·
loom models: `RUSTFLAGS="--cfg loom" cargo test -p krishiv-exec --lib --release loom_model::` (use a separate target dir) ·
benches: `cargo bench -p krishiv-exec --bench pipeline` · `--bench operators` · `--bench routing_hash` (per-row
`H_kg` vs the row layout's table hash and seeded foldhash)

## Split modules (T193)
Files split to stay under 2,000 lines; the parent file keeps the types and the entry points.
- `aggregate/accumulator/` `fold.rs` (the batch fold match), `dense.rs` (dense folds of integer `sum`, integer-like `min`/`max`, `count(col)` and double `sum`/`avg` for unmasked unit-weight rows; `dense_tests.rs` against the per-row loop), `output.rs` (state and result columns), `results.rs` (percentile and struct-extremum results), `rows.rs` (the nested kinds' one-row arrays and their heap count: a running window's snapshots share a group's row, counted once, and a row a group gave up stays counted, as retired, while a snapshot holds it), `helpers.rs` (decimal proofs, column readers, decimal text), `tests.rs`, `proof_tests.rs`; `aggregate/rowtable/` `probe.rs` (lookups), `merge.rs` (merging tables, the salted index), `recur.rs` (`Recur`, the sampled run-start set that returns an append-only table to its index), `tests.rs`; `aggregate/hll/tables.rs` (bias tables); `aggregate/chained.rs` (`ChainedRows`: the batches `collect_list`, `collect_set`, `listagg` and `mode` keep, with a chain of row runs per group instead of an array per group; a running window's snapshot copies the chain's ends, `mode`'s the winner, kept as the rows come by its `Leader`); `aggregate/mode/table.rs` (`SparkTable`: the slots of Spark's `OpenHashMap`, checked against Spark 4.2.0 and 4.3.0, which decide a tie of `mode`: filled once for a window, three times for an aggregation, `Accumulator::in_phases`, as Spark's two phases do); `aggregate/kept.rs` (`Kept`: the values, bytes and, for nested distinct values, encoded bytes and the longest row `mode` hashes that a batch adds to those stores, per radix partition, for `rowtable/projection.rs`); `aggregate/sink/states.rs` (a spill's state batches in frames of `SPILL_FRAME`: halved by rows, then one heavy group's lists cut into several rows of its key while a list is larger than the key and empty states each piece repeats, so readers must merge by key and never assume one row a key); `aggregate/sink/held.rs` (the breaker's reservation helpers); `aggregate/sink/output.rs` (writing finished groups, and the reserved copies of count-min sketches); `aggregate/sink/metrics.rs` (the aggregate's `EXPLAIN ANALYZE` counters); `aggregate/sink/sorted_runs.rs` (design `P3-sortagg-morsel-runs.md` §3, §4, `krishiv.exec.agg.sortedRuns`: per driver a run table of a proved-sorted key's runs, committed once their row group is passed, their output rows held on a consumer of their own whose hook spills them and read before the hash output; a decrease, a spill or a refused commit at the input's end moves pending runs to the hash table as states; instantiation hands the scan and the aggregate one `SortedBounds` cell, `physical/instantiate/aggregate.rs` `note_sorted`; metrics `sorted_*`; tests `aggregate/tests/sorted_runs.rs`, `tests/planner/sorted_runs.rs`); `join/build/tests.rs` (the build sink's tests); `views.rs` (`compact_views`, `has_views`: string and binary views copied out of the page buffers they share, also inside structs, lists and maps, for rows held in memory: TopN, join spill chunks, the sort's held rows, aggregate kept values); `planner/build/order.rs` (sort, top-N and local limit planning); `planner/build/util.rs` (plan-building helpers); `planner/eval/hof/sort.rs` (the sort-with-comparator function); test modules of `aggregate/tests/`, `window/tests/` in `partN.rs`.

## Vector carrier (P3-T075)
`carrier::fixed_to_list` turns a vector carrier into a plain list (shared values, offsets 0,N,2N; null rows get empty slots); `recarried_array` has the FSL to List branch. Expressions never see the carrier: `column()` and `Column::eval` (`planner/eval/mod.rs`) convert on input, while a bare projected column keeps it. Grouping and join keys on lists stay unsupported, vector or not.

`aggregate/one_phase.rs` whether an aggregate folds in one phase, as Spark 4.3 does over a single partition (`mode` tie order).

`aggregate/theta_sketch.rs` (+ `theta_sketch/` tests) the Theta aggregates (`ThetaSketchAgg`, `ThetaUnionAgg`, `ThetaIntersectionAgg`): the partial state is the serialized sketch; wired through `accumulator`/`fold`/`output`; window use is refused.
