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
- `operator.rs`: `StreamStateOp`, `EmitTrigger`, `EmitStep` (S0 §3.2).
- `source.rs`: `StreamSource`, `SplitReader`, `ReadLimit`, `ReadUnit`, `SplitEvent` (S0 §6.1; `SplitEnd`: the unit and its split ended, S2 R3).
- `sink.rs`: `StreamSink`, `StreamSinkWriter`, `PreparedTxn`, `TxnPayload`, `StreamCommit`, `StreamCommitOutcome`,
  `Delivery` (S0 §6.2).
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
  raced against a control input for barriers, `Idle` backs off on the clock, `position()` is the barrier's cut, `with_unit` makes it the unit's `barrier_cut`, `SplitEvent::SplitEnd` puts the split in the cut's `ended_splits`) and `EpochSourceInput` (S2 R3, epoch-batched: `SourceControl::StartEpoch` -> `EpochStart(e)`, each unit read to its end in order, then its own `Barrier(e)`; empty `units` still start and end the epoch; control read only between epochs; `Release` kept as `released_through`, a `BarrierRequest` refused) and `ContinuousControl` (R3 continuous: `SourceControl::BarrierRequest` -> `Barrier(e)` then `EpochStart(e+1)`, its `units` (R2 new splits) kept for `take_assigned`, `Release` kept, `StartEpoch` refused; a `SourceInput`'s control input; `source_tests.rs` T5, T6); the loop takes `FrameInput::barrier_cut` (`SourceCut`: positions + ended splits) at every `Barrier` and `End`, so an Ended ack holds the source's position too, `config.rs` `channel_config` (the channel budget from
  the run's confs, `krishiv.stream.*`), `tests.rs`.
- `coordinator/` (S2, S3-B): `adapt.rs` the adaptive epoch policy, pure (`EpochSizer`: doubles while the bottleneck's
  per-epoch work is over half the interval and a task is backpressured, halves back after 3 calm epochs under a tenth;
  integer shares so replays agree), `CheckpointTimer` (a checkpoint barrier once `krishiv.checkpointInterval` has
  passed, S0 §2.4 as amended), `epoch_ceiling` (`krishiv.stream.maxEpochInterval`, at most the checkpoint interval),
  `epoch_batched_adapts` (`krishiv.experimental.stream.adaptEpochs`); `attempts.rs` `Attempts` (R17, pure: attempts since the newest durable manifest, the first run counts, a newer manifest from the settled listing resets; `after_failure` -> `Retry::Again` within `maxEpochAttempts`, never for a deterministic failure or a `foreachBatch` call still running past its grace); `cadence.rs` `Cadence::from_conf` (S2 §4.3: the run's
  intervals and bounds from its fixed confs; epoch-batched uses its trigger and checkpoints every barrier),
  `BarrierKinds` (each barrier's kind), `CommitGroups` (`commitEveryCheckpoints` per lake commit); `cut.rs` (R2, R3, R8-R10, pure: `Assignment` gives a new split to the source task with the fewest, stable while it lives; `first_seen` / `read_starts`: a split's start resolved once into the record that first assigns it, then the previous end; `has_new_data`: a moved end, a new split or epoch 0; `NoDataRule`: per `NoDataEpoch`, off by conf, none after `Once` or before an epoch ran in this run; `barrier_positions`: continuous per-unit positions grouped per split); `epoch.rs` `EpochTracker`
  (R11, R15, pure: `Open → Injected → Aligned → Durable → Committed` in epoch order; `committed(c)` commits the whole group, every durable checkpoint epoch up to c; acks keyed (generation, epoch,
  task): another generation or an equal repeat dropped and counted, a different repeat `INTERNAL_ERROR` until the epoch
  is forgotten; `may_inject`: `maxInFlightCheckpoints` over checkpoint epochs not yet durable and `MAX_QUEUED_BARRIERS`
  over epochs not aligned; an `Ended` ack is the task's ack of its epoch, later epochs stop waiting for it, its txns go
  into the first checkpoint from that epoch on; `restart` keeps the durable epochs and the ends they hold); `io.rs` (§4.5: `CoordinatorIo` send / `next_event` / offsets / hook / writer, `CoordinatorEvent` Ack | Ended | Closed{task, generation} | TaskLost{worker_dead} | Cancel, `sleep` (the run's clock), `BatchSinkHook` call + cancel (R14), `CheckpointWriter` manifest bytes + sink commit; `splits` / `read_units` per source; `Offsets`); `run.rs` `EpochBatchedLoop` (§4.5, epoch-batched: `run_epoch` lists splits, resolves a new split's start once into the record (R2), cuts on new data or R8 (R9), creates the record, `StartEpoch` to every live source task (R3), waits for acks in one `select` over `next_event` and the write lane (R12), `foreachBatch` hook, `Aligned`, manifest `Durable`, sink commit per group; a create not ours or a lost task fails the lane, lets the write in flight finish, and every later call is refused; a group-closing epoch's sink commit is followed by its `commits/<c>` marker before `Committed`; a `Cancel` read while a write waits drops the queued writes, lets the one in flight finish and returns `Cancelled`, after which every call is refused; the `foreachBatch` call races `next_event`: a failure or `Cancel` read before it returns cancels its actions (`BatchSinkHook::cancel`), the call is still waited for and its outcome dropped, the failure returned (R14, S0 §2.7); that wait is bounded by twice `cancelGracePeriod`, after which the call is kept as the straggler, `retryable()` is false and `wait_straggler` waits for it; R16 (a): the generation's first manifest create waits for the previous generation's `Closed` (`LoopConfig::previous_tasks`, dead workers skipped) up to `closeTimeout`, "tried" set before the create; `wait_for_close` waits for this generation's own tasks after a failure; `close_outcome` for S7's `state_removed`; `run/tests.rs` over a fake io on a paused clock; R16 (b): after each durable manifest (and its group's commit) the manifests leaving `Retention` are deleted oldest first, stopping at a failed delete (tried again next time), then one `Release` naming the newest deleted goes to every live source task; continuous follows); `continuous.rs` `ContinuousLoop` (§4.5, continuous: `start` waits for the previous generation's `Closed`, creates e0's record with every split's start (R2) and returns e0's context and each task's open-ended units for the driver's launch; `run` is one `select` over events, the write lane, the epoch timer and the sinks' commit in flight; a due barrier waits at R11's bounds, then queues e+1's record and sends e's `BarrierRequest` only once that record landed (R10); at `Aligned` the cut file (`combine_positions` per split), then a checkpoint's manifest; groups commit beside the loop, so a slow commit never delays a barrier (T11); an ack's `new_splits` (this generation's) are resolved once into the next record opened (e+2 at the earliest, R2), given to the task with the fewest and sent as `units` on the request that opens that epoch; a `foreachBatch` hook is `INTERNAL_ERROR`; `continuous/tests.rs`); `loop_core.rs` `LoopCore` (the state and waits both loops share: the R12 `select`, event and write handling, R16 (a) close waits, R16 (b) deletes and releases, the R14 hook call); `retention.rs` `Retention` (R16 (b), pure: the newest `krishiv.stream.minEpochsToRetain` usable manifests (alias `spark.sql.streaming.minBatchesToRetain`, below 1 refused at start by `min_epochs_to_retain`) plus those pinned at start while the background `Full` check runs; an unreadable manifest takes no slot and is only deleted, once older than the oldest retained; `durable` / `unpin` return `Leaving { release, unreadable }`, `retry` puts a failed delete back); `store.rs` `CheckpointStore` (put-if-absent,
  read, list, delete (absent is no error)), `create` (R13: `Created | AlreadyExists | Unknown`; an "exists" read back with identical bytes is our
  own landed create), `MemoryCheckpointStore` with injected landed/lost/late puts.
  `watermark.rs` `WatermarkTracker` (R6, R7): epoch-batched Spark's rule (per id `max - delay` over acks with rows,
  only up, unseen = 0, global by `MultipleWatermarkPolicy`, record view = previous eviction / new global); continuous
  the min over tasks neither `Idle` nor ended, monotone; `restore` seeds only the global (record vs manifest max).
  `write.rs` `WriteLane` (R12): one checkpoint create in flight, queued in push order and per kind in epoch order;
  a failed create or `fail` drops the queue and refuses pushes while the write in flight finishes (`is_quiet`: the
  generation may change); `next` keeps its future in the lane, so it is cancel-safe in the loop's `select`.
- `checkpoint_file.rs`: the file form of every checkpoint file (header line: kind, format version, length, CRC32C); `hex` / `unhex` for opaque bytes in bodies.
- `record.rs` (+ `record/tests.rs`): the epoch record file `epochs/<e>.json` (`encode_record` / `decode_record`, S0 §2.1, R1, R2) and the continuous cut file `epochs/<e>.cut.json` (`EpochCut`, R10); `PINNED_SPARK_CONFS` / `pinned_conf` (Spark 4.2.0 `relevantSQLConfs`, the line's defaults, keys a line lacks left out); T18 against `tests/fixtures/spark-4.2.0/stream-offset-log.json` (generator `tests/scripts/gen_stream_offset_log.py`).
- `marker.rs` (+ `marker/tests.rs`): the commit marker `commits/<c>` (`encode_marker` / `decode_marker`, S0 §5.2, §5.3 step 4; the body names its group).
- `manifest.rs` (+ `manifest/tests.rs`): `Manifest` (S0 §5.2); its JSON form lives only in the private `wire` module.

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
