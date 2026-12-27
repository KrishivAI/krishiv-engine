# krishiv-stream

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).  
**Real code arrives:** P4.

## Purpose
Streaming runtime: three execution profiles, watermarks, barriers/checkpoints, IVM operators.

## Invariants
- batch == stream invariant holds for every supported query (CI test).
- Delivery guarantees and watermark semantics per ADR 0016; checkpoints/barriers are Opus work.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## Layout (0.4 S0 skeleton 2; interfaces are internal, ADR 0026)
- `ack.rs`: `BarrierAck`, `EventTimeStats` (S0 §2.2).
- `context.rs`: `StreamTaskContext` (identity, generation, fixed confs, key-group range, exec `TaskContext`).
- `operator.rs` (+ `operator/tests.rs`): `StreamStateOp`, `PrefetchStep` (a batch may be processed in budgeted slices),
  `EmitTrigger`, `EmitStep` (S0 §3.2).
- `join.rs` + `join/` (S13): `bounds.rs` (a side's state bound and probe range), `config.rs` (`stateBucketMs`),
  `layout.rs` (state keys, buckets, `join_meta`), `lower.rs` (`join_spec`: the plan node to a `SymmetricJoinSpec`), `overlay.rs` (writes held until the next checkpoint, read merged with
  the committed state),
  `symmetric.rs` (`SymmetricJoin`, the inner, outer or left semi join of two streams bounded on both ends: probe in budgeted slices, store,
  evict whole buckets at every barrier, commit at a checkpoint) with `symmetric/input.rs` (a side's key, event time and
  late rows; a window key is its start and end columns, and so must the exchange in front of it be keyed).
  `symmetric/outer.rs`: the matched markers' use at a barrier, which rows of a preserved side are returned with NULLs
  before they are evicted (in steps: the driver calls `emit` again after `Batch` and `Continue`).
  `symmetric/tests/goldens.rs` replays the runs of `tests/spark-golden/streaming/join/spark-4.2.0.json` batch by
  batch (rows, late, stored, removed); the key-first conditions are skipped by name until that layout exists.
  `symmetric/tests/outer.rs`: outer and semi joins over barriers, restores, more tasks and a full pool.
  `symmetric/tests/recovery.rs`: restores, more tasks over the same state, a hot key larger than memory, an hour of rows.
- `columns.rs`: what the stateful operators read from a batch: key columns (a window by its fields) and event times.
- `dedup.rs` (P4-T032): `StreamDedup`, `dropDuplicates` and `dropDuplicatesWithinWatermark` (`DedupKind`): the first row
  of a key passes, an entry leaves when its time (or expiry) is at or below the watermark, after the batch's rows; written at
  a checkpoint through the join's overlay. An empty key list is refused. `dedup/tests.rs`: against a reference model,
  restores, more tasks, fewer tasks refused, a full pool; `dedup/tests/goldens.rs` replays `tests/spark-golden/streaming/dedup/spark-4.2.0.json`.
  `dedup/lower.rs`: `dedup_spec`, the plan node to a `StreamDedupSpec`.
- `aggregate.rs` (P4-T030, S12 part B): `StreamAggregate`, a plain `GROUP BY` in update mode (every group the epoch touched)
  or complete mode (the whole state every batch); a group's state is krishiv-exec's partial-aggregate row
  (`KeyedAggregate`), written at a checkpoint through the join's overlay. An aggregate without keys has its row on the
  task that owns the empty key's group, before any input too. `aggregate/tests.rs`: against a reference model, restores,
  more tasks, a full pool; `aggregate/tests/goldens.rs` replays the plain runs and the functions of
  `tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json`; windows and sessions are skipped by name.
  `aggregate/lower.rs`: the plan node to a `StreamAggregateSpec`.
- `limit.rs` (P4-T034): `StreamLimit`, the first `n` rows to arrive over the query's life; one count, on the task that
  owns the empty key's group, written at a checkpoint when it changed. `limit/tests/goldens.rs` replays the limit runs of
  `tests/spark-golden/streaming/limit/spark-4.2.0.json`; the shapes that need more than a limit are skipped by name.
  `limit/lower.rs`: `limit_spec`, the plan node to a `StreamLimitSpec`.
- `topn.rs` (P4-T034): `StreamTopN`, the rows of each partition whose `row_number`, `rank` or `dense_rank` is at most `n`
  (`TopNOutput`: changes, the whole result, or once when a partition closes). Insert-only input keeps only the top rows
  (`n` a partition for `row_number`; `rank` and `dense_rank` keep every tie, without a bound), retracting input keeps
  all. `topn/order_key.rs`: ORDER BY as bytes that sort; `topn/partition.rs`: the state key and
  the ranking walk over one partition. `topn/tests.rs`: against a reference model, restores, more tasks, a full pool.
  `topn/lower.rs`: `topn_spec`, the plan node to a `StreamTopNSpec`.
- `window.rs` (P4-T034): `StreamWindow`, the window functions of a stream: a barrier feeds each partition the epoch changed
  from state through krishiv-exec's `Window` and sends the rows whose values changed, or (`WindowOutput::Append`) a
  partition once, when it closes. Ties are ordered by the row's bytes. `spill` spills the exec window of the partition
  under way, so a partition may be larger than memory when the spec has a scope. An aggregate UDF is refused.
  `window/entry.rs`: the rows and the results sent, one table; `window/tests.rs`: against a reference model, restores,
  more tasks, a full pool, a spilled partition. `window/lower.rs`: `window_spec`, the plan node to a `StreamWindowSpec`.
- `delta_join.rs` (0.4 M1): `StreamDeltaJoin`, the inner join of two or more change streams on one key: an epoch's changes
  are held (charged, not spilled) and joined at the barrier against the stored rows of the keys they touch, one namespace and
  one snapshot per input; writes wait in the join's overlay for a checkpoint. `delta_join/lower.rs`: `delta_join_spec`, the
  plan node to a `StreamDeltaJoinSpec`. `delta_join/tests.rs`: against a full join, restores, a full pool.
- `match_join.rs` (0.4 M1): `StreamMatchJoin`, the outer, left semi, left anti and existence join of two change streams over
  the delta join's state: a preserved row is shown, padded or flagged by whether it has a match, read before the epoch's
  changes are stored. A residual adds one namespace and one snapshot per preserved side, the match counts; other join types
  are refused. `match_join/lower.rs`: `match_join_spec`, the plan node to a `StreamMatchJoinSpec`. `match_join/tests.rs`:
  against a full join for every type and condition, restores, a full pool.
- `recompute.rs` (0.4 M1): `StreamRecomputeGroups`, `GROUP BY` over a change stream with aggregates that cannot be inverted
  (`min`, `max`, a float `sum`): the groups an epoch touches are evaluated again from their stored rows at the barrier, a chunk
  of rows at a time; two namespaces and two snapshots, the rows and the last output. `recompute/lower.rs`: `recompute_spec`,
  the plan node to a `StreamRecomputeSpec`. `recompute/tests.rs`: against a full `GROUP BY`, restores, a full pool.
- `aggregate/incremental.rs` (0.4 M1): `StreamIncAggregate`, `GROUP BY` over a change stream with aggregates that can take a
  row out (`count`, `sum`, `avg` and their `try_` forms, over exact types): a group's totals are changed at the barrier and
  its old and new rows sent when they differ; one namespace, and one more for the spellings of a collated key. A late
  retraction is an error under every policy. `aggregate/incremental/lower.rs`: `inc_aggregate_spec`, the plan node to a
  `StreamIncAggregateSpec`. `aggregate/incremental/tests.rs`: against a full `GROUP BY`, restores, a full pool.
- `distinct.rs` (0.4 M1): `StreamDistinct`, `SELECT DISTINCT` and `UNION` over a change stream: `+1` for a row's first copy,
  `-1` when its last one is retracted.
- `delta_scan.rs` (0.4 M1): `StreamDeltaScan`, the changes of a table between two versions as a `StreamSource`, over a
  caller's `ChangeSource` (its units and readers); `delta_scan` builds it from the plan node. `delta_scan/tests.rs`: a table in memory.
- `ivm.rs` (0.4 M1): `ivm_operator`, the plan node of an incremental operator to the operator a task runs (`IvmEnv`: what
  the operators of a task share); it does not cut a plan into fragments. `ivm/tests.rs`: scan, distinct and aggregate in one
  `BarrierStep` over two refreshes, and the nodes it refuses.
- `ivm_state.rs`: what these three share: `Table` (a namespace and its overlay, entries whose value is a weight), and the
  changes of an epoch as one set of columns (`concat`).
- `source.rs`: `StreamSource`, `SplitReader`, `ReadLimit`, `ReadUnit`, `SplitEvent` (S0 §6.1; `SplitEnd`: the unit and its split ended, S2 R3).
- `sink.rs`: `StreamSink`, `StreamSinkWriter`, `PreparedTxn`, `TxnPayload`, `StreamCommit`, `StreamCommitOutcome`,
  `Delivery` (S0 §6.2).
- `checkpoint_file.rs` (+ `checkpoint_file/tests.rs`): the file form of every checkpoint file (header line: kind,
  format version, length, `writer`, CRC32C over the header and the body, S0 r28); `WriterId` (design D6); a newer
  version is `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`, damage is `is_corrupt` (D5).
- `checkpoint_root.rs` (+ `checkpoint_root/tests.rs`): `CheckpointRoot`, create-if-absent with read-back (D6:
  identical bytes are its own create, other bytes `CONCURRENT_STREAM_LOG_UPDATE`); becomes S2's store impl (D7).
- `checkpoint_log.rs` (+ `checkpoint_log/tests.rs`): `CheckpointLog`, the typed layer over the root (D7): manifests and
  generation files created by one writer, listed and read back; the D5 check against the store.
- `generation.rs` (+ `generation/tests.rs`): `generations/<g>`, `.restore`, `.end` (S0 §5.1) and the downgrade
  check of S0 §5.4 step 3 (`check_downgrade`, design D5).
- `recovery.rs` (+ `recovery/tests.rs`): the rules a start applies before it opens state (S0 §5.4, §5.5):
  `FailedStarts`, the failed-start count (r30) behind `krishiv.stream.recovery.maxFailedStarts`.
  `recovery/start.rs` (+ `recovery/start/tests.rs`): `start`, S0 §5.4 steps 1-3a (metadata check, generation and its
  verify depth, commit-marker assert, D5 downgrade check, D3 limits, D1/D2 plan check, fall-back, `.restore`);
  the plan and state checks come from the caller (`StartChecks`). A refused start writes its own `.end`.
  `recovery/background.rs` (+ `recovery/background/tests.rs`): the background `Full` check of a `Structure` start
  under `previous` (`Started::background`, `BackgroundCheck`: the manifests held until it passes, `run` over
  `FullCheckFiles`, `VerifiedFiles` kept across in-run retries; a bad file ends as `state_read_error`, `pending`);
  `Started::end_verify` gives the end record's `verify`.
- `plan_check.rs` (+ `plan_check/tests.rs`): D1/D2, `OperatorKind` (Spark's short names), `OperatorDescriptor`,
  `Matching::{Ordinal, Lineage}`, `match_operators` / `check_operators`, `StoredOperator` and
  `check_manifest_operators` (the manifest's operators in ordinal order; `LINEAGE_VERSION`); Spark 4.2.0 goldens
  `tests/fixtures/spark-4.2.0/stream-state-schema.json`.
- `manifest.rs` (+ `manifest/tests.rs`): `Manifest` (S0 §5.2) with `operators` / `next_operator_id` (D1, D2; schemas
  as Spark's `DataType.json` strings), `engine_version` and `plan_features` (E22: ADR 0040 ids; `start` refuses a
  manifest whose features this build lacks, `KRISHIV_STREAM_CHECKPOINT_PLAN_FEATURES`, never falling back); its JSON form
  lives only in the private `wire` module.
- `sources.rs` + `sources/`: the built-in sources; `rate.rs` is `rate-micro-batch`, `memory.rs` the in-process memory source, `file.rs` the file directory source (`FileSource` over a caller's `FileStore` and `FileDecoder`; its log is in memory, `log()`/`restore()` are how the coordinator persists it).
- `sinks.rs` + `sinks/`: `console.rs` (Spark's `show` text), `memory.rs` (named in-process tables, output modes, restart rule), `foreach.rs` (`foreach` row-scoped, `foreachBatch` batch-scoped).
- `task/` (S3): `run.rs` `StreamTask` (the long-running loop: `FrameInput` -> `FrameStep` -> `FrameOutput`, the S2 §2
  seam: `FrameInput::next` yields `(input index, frame)` and `barrier_cut`; `FrameStep::accept` then `next_output`
  one output at a time, each sent before the next is asked for (one output in flight per task); after a sent `Barrier`
  or `End` the step's `take_ack` goes to the `AckSink` (`with_acks`) as `AckKind::Barrier` / `Ended`, and an ack with
  no sink is an `INTERNAL_ERROR`; it sends
  before it reads again, so backpressure reaches the sources through the awaits; every wait races the query's
  cancellation; `TaskMeter` times reads as idle, the step as busy and sends as backpressured on the executor's
  `Clock`, ST-8(a), with the barrier step's share and a held-bytes gauge; a pending send is raced only against
  cancellation, never dropped otherwise; `with_in_flight` charges the unsent output to a reservation; `for_operator` also counts the step's busy time, rows and batches as an operator's `OperatorMetrics` (`compute_time`), merged once into the query's metrics when `run` returns (`QueryContext::merge_operator_metrics`);
  `PassThrough` until S2's barrier step), `align.rs` `TaskAligner` (S2 R4: a task's edges, each a merged `FrameInput`, under one krishiv-exec `EpochAligner`; a blocked or ended edge is not polled, the others race with `select_all`, so an edge's `next` must be cancel-safe; a `Data` frame carries its edge index), `barrier.rs` `BarrierStep` (S2 §2: the `FrameStep` over a chain of `Stage`s, stream-safe exec operators and `StreamStateOp`s; one output per `next_output`, deepest pending stage first; `EpochStart` opens stateful state once and rebuilds stateless state from the per-epoch `EpochContexts` factory, emits `EpochStart` last stage first; `WatermarkFrom::Record` applies the record's watermark at the barrier, `InBand` each advancing watermark; at a barrier finish/flush stateless, watermark/tick/barrier emits stateful, then the ack with state only at checkpoints; `End` mid-epoch checkpoints it with an Ended ack; `barrier_tests.rs`), `source.rs` `SourceInput` (a continuous source task's input: the `SplitReader`
  raced against a control input for barriers, `Idle` backs off on the clock, `position()` is the barrier's cut, `with_unit` makes it the unit's `barrier_cut`, `SplitEvent::SplitEnd` puts the split in the cut's `ended_splits`) and `EpochSourceInput` (S2 R3, epoch-batched: `SourceControl::StartEpoch` -> `EpochStart(e)`, each unit read to its end in order, then its own `Barrier(e)`; empty `units` still start and end the epoch; control read only between epochs; `Release` kept as `released_through`, a `BarrierRequest` refused) and `ContinuousControl` (R3 continuous: `SourceControl::BarrierRequest` -> `Barrier(e)` then `EpochStart(e+1)`, its `units` (R2 new splits) kept for `take_assigned`, `Release` kept, `StartEpoch` refused; a `SourceInput`'s control input; `starting_at(first)` emits `EpochStart(first)` first and makes each request close the open epoch; `source_tests.rs` T5, T6), `continuous_source.rs` `ContinuousSourceInput` (R2 task side: a continuous task's readers over its start units and each unit a `BarrierRequest` assigns, opened after the `EpochStart` that follows; readers race each other from a rotating first one and the control input first; the opens race the readers and the control input, and a `Barrier` or `End` is held until every unit is open; an `Idle` reader waits its backoff alone, the wait kept with it; nothing read before the first `EpochStart`; every cut holds each open unit's position, a `SplitEnd` unit is in one cut with its split ended, then dropped; an `at_units_end` request (R10 replay) is held, the control input unread, until every unit ended, and after its cut the ended units are dropped); the loop takes `FrameInput::barrier_cut` (`SourceCut`: positions + ended splits) at every `Barrier` and `End`, so an Ended ack holds the source's position too, `lookup_join.rs` `LookupJoinInput` (0.4 S18 part B: the lookup join as a `FrameInput` adaptor over the task's input, racing it against the `LookupSource` calls in flight; null keys make no call, distinct keys in calls of at most `max_batch_keys`, `capacity` keys of unemitted batches before the input is no longer read, one timeout over a call's attempts and a fixed `retry_delay` on the `Clock`, `retry_on_miss` asking again for the keys with no row, the last failure `KRISHIV_LOOKUP_FAILED`; `Ordered` or `Unordered` but no row passes a control frame; after a `Barrier`/`End` nothing is read until it is out, its cut taken when the input returned it; output = input columns ++ source columns; `LookupJoinType` and `LookupOutputMode` are krishiv-exec's plan enums, and `LookupJoinConfig::from_plan` reads a `PhysNode::StreamLookupJoin`'s settings; `lookup_join_tests.rs`), `lookup_cache.rs` `LookupCache` (`with_cache`: per-task LRU by bytes under a `Reservation`, evicts or leaves an entry out on a refusal, never spills or fails the query; TTL from the start of the call that read the entry; missing keys cached when `missing_keys`; not checkpointed), `config.rs` `channel_config` (the channel budget from
  the run's confs, `krishiv.stream.*`), `tests.rs`.
- `coordinator/` (S2, S3-B): `adapt.rs` the adaptive epoch policy, pure (`EpochSizer`: doubles while the bottleneck's
  per-epoch work is over half the interval and a task is backpressured, halves back after 3 calm epochs under a tenth;
  integer shares so replays agree), `CheckpointTimer` (a checkpoint barrier once `krishiv.checkpointInterval` has
  passed, S0 §2.4 as amended), `epoch_ceiling` (`krishiv.stream.maxEpochInterval`, at most the checkpoint interval),
  `epoch_batched_adapts` (`krishiv.experimental.stream.adaptEpochs`).
- `record.rs` (+ `record/tests.rs`): the epoch record file `epochs/<e>.json` (`encode_record` / `decode_record`, S0 §2.1, R1, R2) and the continuous cut file `epochs/<e>.cut.json` (`EpochCut`, R10: positions and the splits ended in the epoch); `PINNED_SPARK_CONFS` / `pinned_conf` (Spark 4.2.0 `relevantSQLConfs`, the line's defaults, keys a line lacks left out); T18 against `tests/fixtures/spark-4.2.0/stream-offset-log.json` (generator `tests/scripts/gen_stream_offset_log.py`).
- `marker.rs` (+ `marker/tests.rs`): the commit marker `commits/<c>` (`encode_marker` / `decode_marker`, S0 §5.2, §5.3 step 4; the body names its group).

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
