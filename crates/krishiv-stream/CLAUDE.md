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

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-stream/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

**Exports:** a module names what the crate root re-exports in its own `pub(crate) mod exports`; `lib.rs` only lists the
modules. Add an export in the module's file, never in `lib.rs`.

## Layout (0.4 S0 skeleton 2; interfaces are internal, ADR 0026)
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `ack.rs` what a task acks at a barrier
- `context.rs` `StreamTaskContext`, the per-task context
- `operator.rs` `StreamStateOp`, the stateful operator trait
- `join.rs` + `join/` the symmetric stream-stream join
- `columns.rs` the key columns and event times the stateful operators read from a batch
- `dedup.rs` + `dedup/` `StreamDedup`: `dropDuplicates` and `dropDuplicatesWithinWatermark`
- `limit.rs` + `limit/` `StreamLimit`: the first `n` rows over the query's life
- `topn.rs` + `topn/` `StreamTopN`: the rows of each partition ranked at most `n`
- `window.rs` + `window/` `StreamWindow`: the window functions of a stream
- `aggregate.rs` + `aggregate/` `StreamAggregate`: a plain `GROUP BY` in update or complete mode
- `session/` `SessionAggregate`: `GROUP BY` keys and a session window, in append or complete mode
- `distinct.rs` `StreamDistinct`: `SELECT DISTINCT` over a change stream
- `task/lookup_join.rs` + `task/lookup_cache.rs` the processing-time lookup join and its cache
- `source.rs` the source traits; `sources.rs` + `sources/` the built-in ones (rate, memory, socket, file and `cloudFiles`)
- `sources/time_string.rs` Spark's `timeStringAsMs` for source options
- `sink.rs` the sink traits; `sinks.rs` + `sinks/` the built-in ones (console, memory, foreach)
- `inbox.rs` + `inbox/` the durable buffer in the checkpoint for sources whose broker forgets a confirmed message
- `checkpoint_file.rs` the versioned, checksummed form of every checkpoint file
- `checkpoint_root.rs` create-if-absent over the checkpoint folder
- `checkpoint_log.rs` the typed layer over the root
- `metadata.rs` the query id file
- `log_entry.rs` the numbered log's entries (`log/<n>.json`); `log_view.rs` what a listing of the log says
- `checkpoint_level.rs` one number for the formats of all files of a checkpoint; raise it with any of them
- `source_log.rs` a file source's batches (`sources/<id>/<n>`)
- `generation.rs` generation, restore and end files; the downgrade check
- `source_ids.rs` the ids a plan's sources keep across starts
- `recovery.rs` the failed-start count; `recovery/start.rs` the start steps; `recovery/background.rs` the background `Full` check
- `recovery/token.rs` the writer token (ADR 0085); `recovery/operator.rs` the entries written without a run (fence, seal)
- `recovery/replay.rs` the epochs a start runs again; `recovery/source_check.rs` a source that holds other data
- `recovery/recorded.rs` the state store a checkpoint location already uses
- `recovery/state.rs` the state a start opens; `recovery/sinks.rs` the sink side of a start and of each commit;
  `recovery/slate.rs` (feature `slatedb`) the full check's files
- Features: `slatedb` adds the durable backend; `test-store` is for tests only and turns no backend on
- `plan_check.rs` operator matching between a checkpoint and a plan
- `closing.rs` closes the state of a run's operators, for the end record's `closed_at`
- `state_layout.rs` the slots of an operator's states in its one handle; `open_state`
- `manifest.rs` the checkpoint manifest
- `ttl.rs` state TTL: expiry stamps, index, filter and sweep; `ttl/check.rs` the confs and refusals at a start
- `record.rs` the epoch record and the continuous cut file
- `marker.rs` the commit marker
- `coordinator/data_time.rs` a stream's data time; `coordinator/facts.rs` what each epoch hands to `CoordinatorIo`
- `released.rs` the newest epoch the coordinator released
- `trigger.rs` Spark's triggers and the profile each one runs
- `lower.rs` a physical plan as a source and its operators; `local.rs` runs it in this process; `query.rs` one whole run,
  the session's only entry
- `definition.rs` the definition hashes of the lowered operators, which a checkpoint stores
- `stateful/` the operator of `transformWithState` and `applyInPandasWithState`
- `task/` the long-running task: `run.rs` the loop, `align.rs` barrier alignment, `barrier.rs` the operator chain,
  `source.rs` and `continuous_source.rs` the source inputs, `config.rs` the channel budget
- `coordinator/` the epoch coordinator: `run.rs` the epoch-batched loop, `continuous.rs` the continuous one,
  `loop_core.rs` what both share, `drive.rs` the triggers' driver, `adapt.rs` the epoch size, `source_commit.rs` what
  a source is told, `commit_retry.rs` repeats of a failed sink commit, `sweep.rs` the state sweeper,
  `state_size.rs` the size of the state and its warning,
  `log_position.rs` where the run's checkpoints stand in the log, `retention.rs` what a run keeps and its release limit
- `watermark.rs` Spark's `WatermarkTracker`
- `propagate.rs` each stateful operator's input watermark
- `output_mode.rs` Spark's streaming plan checks
- `late.rs` the late-row filter
- `key_load.rs` hot and wide keys per stateful operator and epoch
- `late_rows.rs` the late-row policy and counts; `late_rows/side.rs` the side table's writer and the sinks it needs
- `data_loss.rs` `failOnDataLoss` for every source, and the count of what was lost
- `bad_records.rs` the dead-letter table's writer (`onBadRecord=dead_letter`) and the sinks it needs
- `future_rows.rs` the guard against event times too far in the future; `tally.rs` the counts it shares with late rows
- `delivery.rs` the delivery mode
- `guarantee.rs` a query's effective guarantee and the refusal of a request it does not meet
- `join_bounds.rs` a stream-stream join's state bounds
- `join_key_first.rs` the state of a join side whose probes have no finite time range
- `columns.rs` what the stateful operators read from a batch: key columns and event times
- `dedup.rs` `StreamDedup` (`dropDuplicates`, `...WithinWatermark`); `dedup/arrival.rs` the file source's `dedupKeys`; `dedup/lower.rs`
- `limit.rs` `StreamLimit`, the first `n` rows of the query's life
- `topn.rs` + `topn/` `StreamTopN`, the top rows of each partition
- `window.rs` + `window/` `StreamWindow`, the window functions of a stream
- `sources/fingerprint.rs`, `sources/notifications.rs`, `sources/file/notified.rs`, `sources/arrival.rs` `cloudFiles` content fingerprints, file notifications and the arrival column
- `aggregate/incremental.rs` `StreamIncAggregate`: `GROUP BY` over a change stream with invertible aggregates
- `delta_join.rs` `StreamDeltaJoin`: the inner join of change streams on one key
- `match_join.rs` `StreamMatchJoin`: the outer, semi, anti and existence join of two change streams
- `recompute.rs` `StreamRecomputeGroups`: aggregates that cannot be inverted
- `delta_scan.rs` `StreamDeltaScan`: a table's changes between two versions
- `ivm.rs` `ivm_operator`: plan node to operator; `ivm_state.rs` the tables these operators share
- `refresh.rs` + `refresh/` a view's refresh as a query of one epoch: `refresh/lower.rs` cuts a change plan into fragments; `refresh/state.rs` what its operators' state means, and the ids a plan takes from a checkpoint; `refresh/start.rs` a plan lowered over a checkpoint's state, refused when any is missing; `refresh/run.rs` `run_refresh`, one refresh from recovery to its end record; `refresh/io.rs` its coordinator's side of the view's table commits

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
