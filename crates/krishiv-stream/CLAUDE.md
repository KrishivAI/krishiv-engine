# krishiv-stream

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).  
**Real code arrives:** P4.

## Purpose
Streaming runtime: three execution profiles, watermarks, barriers/checkpoints, IVM operators.

## Invariants
- batch == stream: a bounded replay gives the batch answer. The CI test (`krishiv-testkit`,
  `batch_stream.rs`) covers what a streaming query can run today, projections and filters over
  `rate-micro-batch`; add each operator there when it runs.
- Delivery guarantees and watermark semantics per ADR 0016; checkpoints/barriers are Opus work.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## Layout (0.4 S0 skeleton 2; interfaces are internal, ADR 0026)
- `ack.rs`: `BarrierAck`, `EventTimeStats` (S0 §2.2).
- `context.rs`: `StreamTaskContext` (identity, generation, fixed confs, key-group range, exec `TaskContext`).
- `operator.rs`: `StreamStateOp`, `EmitTrigger`, `EmitStep` (S0 §3.2).
- `source.rs`: `StreamSource`, `SplitReader`, `ReadLimit`, `ReadUnit`, `SplitEvent` (S0 §6.1; `SplitEnd`: the unit and its split ended, S2 R3).
- `sink.rs`: `StreamSink`, `StreamSinkWriter`, `PreparedTxn`, `TxnPayload`, `StreamCommit`, `StreamCommitOutcome`,
  `Delivery` (S0 §6.2).
- `checkpoint_file.rs` (+ `checkpoint_file/tests.rs`): the file form of every checkpoint file (header line: kind,
  format version, length, `writer`, CRC32C over the header and the body, S0 r28); `WriterId` (design D6); a newer
  version is `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`, damage is `is_corrupt` (D5).
- `checkpoint_root.rs` (+ `checkpoint_root/tests.rs`): `CheckpointRoot`, create-if-absent with read-back (D6:
  identical bytes are its own create, other bytes `CONCURRENT_STREAM_LOG_UPDATE`); also the coordinator's `CheckpointStore` (D7).
- `checkpoint_log.rs` (+ `checkpoint_log/tests.rs`): `CheckpointLog`, the typed layer over the root (D7): manifests and
  generation files created by one writer, listed and read back; the newest `.restore`; the D5 check against the store; `open_metadata` creates or reads `metadata` (missing beside epochs is refused).
- `metadata.rs` (+ `metadata/tests.rs`): the `metadata` file, the query's id and creation time; `new_query_id`.
- `generation.rs` (+ `generation/tests.rs`): `generations/<g>`, `.restore`, `.end` (S0 §5.1) and the downgrade
  check of S0 §5.4 step 3 (`check_downgrade`, design D5). `.restore` holds the run's `sources` and `next_source_id`
  (D9), checked on decode; the newest `.restore` is never deleted.
- `source_ids.rs` (+ `source_ids/tests.rs`): D9, pure: `SourceEntry`, `PlanSources::{Named, Unnamed}`, `match_sources`
  (the plan's sources against the newest record's list, else the newest `.restore`'s; an id is never given twice).
- `recovery.rs` (+ `recovery/tests.rs`): the rules a start applies before it opens state (S0 §5.4, §5.5):
  `FailedStarts`, the failed-start count (r30) behind `krishiv.stream.recovery.maxFailedStarts`.
  `recovery/start.rs` (+ `recovery/start/tests.rs`): `start`, S0 §5.4 steps 1-3a (metadata check, generation and its
  verify depth, commit-marker assert, D5 downgrade check, D3 limits, D1/D2 plan check, D9 source ids, fall-back,
  `.restore`; it refuses a checkpoint with epoch records until it reads their sources);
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
- `ttl.rs` (+ `ttl/tests.rs`): state TTL (S14): `StateTtl`, `TtlClock`, `TtlState` (expiry stamps, expiry index, read
  filter, sweep over a `StateHandle`); the manifest's operator entry holds the TTL, with the checkpoint-only plan
  feature `state-ttl` (`manifest::STATE_TTL_FEATURE`). `ttl/check.rs`: `TtlQuery` and `StateTtl::of_query`, the confs
  read at a query's start and the refusals there; `ttl/tests/model.rs`: the property test against a reference model.
- `sources.rs` + `sources/`: the built-in sources; `rate.rs` is `rate-micro-batch`, `rate_per_second.rs` is `rate` (offset: whole seconds and the creation time; `with_clock` for tests), `memory.rs` the in-process memory source, `socket.rs` is Spark's `socket` source (tests only), `file.rs` the file directory source (`FileSource` over a caller's `FileStore` and `FileDecoder`; its log is in memory, `log()`/`restore()` are how the coordinator persists it; an `AvailableNow` run cuts from the listing taken at its start and lists no more, so a file that vanishes fails its read); `file/sink_log.rs` reads a directory through Spark's `_spark_metadata` sink log, the `AvailableNow` listing included.
- `lower.rs` (+ `lower/tests.rs`, DS-2b): `lower`, a physical plan of source, projections and filters to a source and
  stateless operators (any other node is `KRISHIV_UNSUPPORTED_FEATURE` naming it); `LoweredQuery::tasks`.
- `local.rs` (+ `local/tests.rs`, DS-2b): `LocalQuery` runs a lowered query's tasks in this process, `LocalIo` is their
  `CoordinatorIo` and `CheckpointStore`, `LocalCancel` stops it; epoch-batched and triggered profiles only.
- `query.rs` (+ `query/tests.rs`, DS-2b): `run_query`, one whole run: `metadata`, `start`, the open group committed
  again, the replay, new epochs, `.end`. The session's only entry; `Stateless` is the
  `StartChecks` of a query without state. Refuses continuous triggers, state and fall-back.
- `sinks.rs` + `sinks/`: `console.rs` (Spark's `show` text), `memory.rs` (named in-process tables, output modes, restart rule), `foreach.rs` (`foreach` row-scoped, `foreachBatch` batch-scoped).
  `file/log.rs` (+ `file/log/tests.rs`): the format of `_spark_metadata` (file names, compaction interval, compaction,
  expiry, Krishiv's commit mark and `krishiv.json`), a port of Spark's rules without I/O; change it only with a golden.
  `file/commit.rs` (+ `file/commit/tests.rs`): `FileCommitter`, one group's commit over a caller's `FileLogStore`
  (create-if-absent of the next log file, commit mark, `onLostCommitMark`, cleanup); errors get their classes in the sink.
- `stateful/` (G19, T033): the operator of `transformWithState` and `applyInPandasWithState`; the user's code is behind
  `ProcessorCaller` (`mod.rs`). `operator.rs` buffers an epoch's rows and calls the code at the barrier (initial state,
  data by key, timers or timed-out groups, complete), `server.rs` answers the code's state requests (value, list, map),
  `timers.rs` timers and what is due, `group_state.rs` one state per group and its timeout, `overlay.rs` the writes since
  the last commit over the state handle, `layout.rs` the key and value bytes (the table is in its module doc).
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
  raced against a control input for barriers, `Idle` backs off on the clock, `position()` is the barrier's cut, `with_unit` makes it the unit's `barrier_cut`, `SplitEvent::SplitEnd` puts the split in the cut's `ended_splits`) and `EpochSourceInput` (S2 R3, epoch-batched: `SourceControl::StartEpoch` -> `EpochStart(e)`, each unit read to its end in order, then its own `Barrier(e)`; empty `units` still start and end the epoch; control read only between epochs; `Release` kept as `released_through`, a `BarrierRequest` refused) and `ContinuousControl` (R3 continuous: `SourceControl::BarrierRequest` -> `Barrier(e)` then `EpochStart(e+1)`, its `units` (R2 new splits) kept for `take_assigned`, `Release` kept, `StartEpoch` refused; a `SourceInput`'s control input; `starting_at(first)` emits `EpochStart(first)` first and makes each request close the open epoch; `source_tests.rs` T5, T6), `continuous_source.rs` `ContinuousSourceInput` (R2 task side: a continuous task's readers over its start units and each unit a `BarrierRequest` assigns, opened after the `EpochStart` that follows; readers race each other from a rotating first one and the control input first; the opens race the readers and the control input, and a `Barrier` or `End` is held until every unit is open; an `Idle` reader waits its backoff alone, the wait kept with it; nothing read before the first `EpochStart`; every cut holds each open unit's position, a `SplitEnd` unit is in one cut with its split ended, then dropped; an `at_units_end` request (R10 replay) is held, the control input unread, until every unit ended, and after its cut the ended units are dropped); the loop takes `FrameInput::barrier_cut` (`SourceCut`: positions + ended splits) at every `Barrier` and `End`, so an Ended ack holds the source's position too, `config.rs` `channel_config` (the channel budget from
  the run's confs, `krishiv.stream.*`), `tests.rs`.
- `trigger.rs` (+ `trigger/tests.rs`, S4 §1): `StreamTrigger` (Spark's trigger as given; `real_time` is
  `trigger(realTime=...)`'s check, `parse_interval_ms` an interval text in milliseconds, `check_at_start` `start()`'s `X
  (`of_trigger`, `kind`), `TriggeredKind`, `ContinuousParity`, `spark_time` (Spark `timeConf` text;
  a negative value is `None` there, but `check_at_start` accepts one as Spark does).
- `coordinator/drive.rs` (+ `drive/tests.rs`, S4 §2, §3, §7): `drive` runs an epoch-batched or triggered profile on an
  `EpochRunner` (`EpochBatchedLoop`) and a `DriverEnv` (clock, R8 view, `Progress` facts, Spark's WARN/INFO lines):
  the `next_batch_time` grid (one clock reading per epoch) and `falling_behind` WARN, `pollingDelay`, the idle-progress throttle, `Once`
  (`CutBound::All`, or the stored record alone), `AvailableNow` (targets, `CutBound::UpTo`, the degrade to Once,
  the wrapper key); `DriverEnv::tick` / `idle` tell the caller of a trigger and of one without data, `before_epoch` may end the query between epochs (the open group is committed first), a `Stop` (`DriveEnd::Stopped`: the open group is committed first); `DriverConf::from_settings`. The loop's `CutBound` and `available_now_targets` are in `run.rs`;
  `StreamSource::{supports_available_now, prepare_available_now, latest_offset_until}` (memory, file: true).
- `coordinator/` (S2, S3-B): `adapt.rs` the adaptive epoch policy, pure (`EpochSizer`: doubles while the bottleneck's
  per-epoch work is over half the interval and a task is backpressured, halves back after 3 calm epochs under a tenth;
  integer shares so replays agree), `CheckpointTimer` (a checkpoint barrier once `krishiv.checkpointInterval` has
  passed, S0 §2.4 as amended), `epoch_ceiling` (`krishiv.stream.maxEpochInterval`, at most the checkpoint interval),
  `epoch_batched_adapts` (`krishiv.experimental.stream.adaptEpochs`),
  `source_commit.rs` (+ `source_commit/tests.rs`) `SourceCommits`: which manifest's positions a source's `committed`
  gets after a commit marker (its own epoch's; one manifest behind for a destructive source under
  `destructive_hold_back`), and the one repeat after a restart (S0 §5.4 step 3a, §6.1).
- `watermark.rs` (+ `watermark/tests.rs`): `WatermarkTracker`, `WatermarkPolicy`, `floor_to_ms` (S5 step A; Spark's
  `WatermarkTracker`, tested against `tests/spark-golden/streaming/watermark/`).
- `output_mode.rs` (+ `output_mode/tests.rs`): `OutputMode`, `ShapeNode`, `JoinKind`, `check_streaming` (S5 step D;
  Spark's `UnsupportedOperationChecker.checkForStreaming` over a plan summary, tested against the goldens' `output_mode_matrix`).
- `late.rs` (+ `late/tests.rs`): `late_filter`, `late_split`, `EventTimeColumn`, `LateFiltered`, `LateSplit` (S5 step B; the late-row filter every
  stateful operator applies, Spark's `applyRemovingRowsOlderThanWatermark`; drop counts tested against the goldens).
- `delivery.rs` (+ `delivery/tests.rs`): `DeliveryMode`, `requested_delivery` (sink option `krishiv.delivery`, else
  `krishiv.stream.delivery`, else auto) and `effective_delivery` (checked against the sink's `Delivery`; S5 step E).
- `late_rows.rs` (+ `late_rows/tests.rs`): `LateRowsPolicy` (`krishiv.stream.lateRows`), `QuerySurface`, `LateRowsTally`,
  `LateRowsAlert`, `side_output_rows`/`side_output_schema`/`side_output_table` (S5 step C: late rows are counted per
  operator from `BarrierAck::late_rows`, alerted per epoch, and optionally written to `<target>__late`).
- `propagate.rs` (+ `propagate/tests.rs`): `operator_views`, `PropNode`, `OutputWatermark`, `StatefulOpId` (S5 step B;
  each stateful operator's input watermark, Spark's `PropagateWatermarkSimulator`).
- `join_bounds.rs` (+ `join_bounds/tests.rs`): `Conjunct`, `TimeTerm`, `JoinInputs`, `StateCleanup`, `state_value_watermark`,
  `state_cleanup`, `watermark_bound` (S13 part A; Spark's `StreamingJoinHelper` and `getStateWatermarkPredicates` over a
  summary of the analyzed join condition; tested against every join plan of `tests/spark-golden/streaming/join/`).
- `record.rs` (+ `record/tests.rs`): the epoch record file `epochs/<e>.json` (`encode_record` / `decode_record`, S0 §2.1, R1, R2) and the continuous cut file `epochs/<e>.cut.json` (`EpochCut`, R10: positions and the splits ended in the epoch); `PINNED_SPARK_CONFS` / `pinned_conf` (Spark 4.2.0 `relevantSQLConfs`, the line's defaults, keys a line lacks left out); T18 against `tests/fixtures/spark-4.2.0/stream-offset-log.json` (generator `tests/scripts/gen_stream_offset_log.py`).
- `coordinator/sweep.rs` (+ `sweep/tests.rs`; design D3): `Sweeper`, the pass over the state backend that removes instances
  of older generations no retained manifest names; the first pass waits for this generation's first manifest, then one
  every `SWEEP_PERIOD`. An unreadable manifest stops the pass. Nothing spawns `run` yet (the run driver will).
- `released.rs` (+ `released/tests.rs`): `ReleasedThrough`, the newest epoch the coordinator released, shared with the
  tasks; `commit` commits an epoch of a state handle, then releases its departed snapshots.
- `marker.rs` (+ `marker/tests.rs`): the commit marker `commits/<c>` (`encode_marker` / `decode_marker`, S0 §5.2, §5.3 step 4; the body names its group).

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
