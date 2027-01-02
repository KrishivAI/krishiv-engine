# krishiv-stream: full map

Read on demand; not loaded with [`CLAUDE.md`](CLAUDE.md), which has one line per entry. Find an entry by file name.

## Layout (0.4 S0 skeleton 2; interfaces are internal, ADR 0026)
- `ack.rs`: `BarrierAck`, `EventTimeStats` (S0 §2.2).
- `context.rs`: `StreamTaskContext` (identity, generation, the run's `WriterId` that staged names carry, fixed confs, key-group range, exec `TaskContext`).
- `operator.rs` (+ `operator/tests.rs`): `StreamStateOp`, `PrefetchStep` (a batch may be processed in budgeted slices),
  `EmitTrigger`, `EmitStep` (S0 §3.2).
- `join.rs` + `join/` (S13): `bounds.rs` (a side's state bound and probe range), `config.rs` (`stateBucketMs`),
  `layout.rs` (state keys, buckets, `join_meta`), `lower.rs` (`join_spec`: the plan node to a `SymmetricJoinSpec`), `overlay.rs` (writes held until the next checkpoint, read merged with
  the committed state),
  `symmetric.rs` (`SymmetricJoin`, the inner, outer or left semi join of two streams bounded on both ends: probe in budgeted slices, store,
  evict whole buckets at every barrier, commit at a checkpoint; a slice reads up to 16 ranges at once, each with an equal
  share of the budget left, then the rests of those that passed it one by one, and joins them in row order) with `symmetric/input.rs` (a side's key, event time and
  late rows; a window key is its start and end columns, and so must the exchange in front of it be keyed).
  `symmetric/outer.rs`: the matched markers' use at a barrier, which rows of a preserved side are returned with NULLs
  before they are evicted (in steps: the driver calls `emit` again after `Batch` and `Continue`).
  `symmetric/tests/goldens.rs` replays the runs of `tests/spark-golden/streaming/join/spark-4.2.0.json` batch by
  batch (rows, late, stored, removed); the key-first conditions are skipped by name until that layout exists.
  `symmetric/tests/outer.rs`: outer and semi joins over barriers, restores, more tasks and a full pool.
  `symmetric/tests/probes.rs`: the reads of a slice run together and give what reading in turn gives.
  `symmetric/tests/recovery.rs`: restores, more tasks over the same state, a hot key larger than memory, an hour of rows.
- `columns.rs`: what the stateful operators read from a batch: key columns (a window by its fields) and event times.
- `dedup.rs` (P4-T032): `StreamDedup`, `dropDuplicates` and `dropDuplicatesWithinWatermark` (`DedupKind`): the first row
  of a key passes, an entry leaves when its time (or expiry) is at or below the watermark, after the batch's rows; written at
  a checkpoint through the join's overlay. An empty key list is refused. `dedup/tests.rs`: against a reference model,
  restores, more tasks, fewer tasks refused, a full pool; `dedup/tests/goldens.rs` replays `tests/spark-golden/streaming/dedup/spark-4.2.0.json`.
  `dedup/lower.rs`: `dedup_spec`, the plan node to a `StreamDedupSpec`. `lower.rs` `dedup_stage` makes the stage
  and declares its states, the expiry index too (a restart restores declared states only);
  `Definition::dedup` its hashes: the keys are the lineage, the form and the event time the detail, the delay neither
  (a restart may change it).
- `aggregate.rs` (P4-T030, S12 part B): `StreamAggregate`, a plain `GROUP BY` in update mode (every group the epoch touched)
  or complete mode (the whole state every batch); a group's state is krishiv-exec's partial-aggregate row
  (`KeyedAggregate`), written at a checkpoint through the join's overlay. An aggregate without keys has its row on the
  task that owns the empty key's group, before any input too, and touches it in every epoch, one without rows too, as
  Spark does (golden `global_update`). `aggregate/tests.rs`: against a reference model, restores,
  more tasks, a full pool; `aggregate/tests/goldens.rs` replays the plain runs and the functions of
  `tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json`; the cases of other operators are skipped by name.
  With an event time among the keys (`StreamAggregateTime`: a timestamp, or a time window, whose time is its end) the
  watermark closes groups (0.4 S4): a row at or before the late watermark is dropped and reported, a group at or before
  the eviction watermark is removed. Append emits exactly the removed groups; update emits the touched ones and then
  removes; complete neither drops nor removes. Such state has its own name (`wagg<n>`, the time being
  grouping key `n`, with `e<m>` when a user's struct has its `end` at field `m` instead of 1; untimed `agg`) and the time in the key before the other keys, so eviction reads and deletes a key
  range; one row per window, no panes. A restart with another name is refused (`plan_check.rs`).
  The late rows of a batch are split off once, and only after the pool gave the memory of the copies (`late/memory.rs`);
  what they took beyond that is charged before the state is read, or they are dropped. `process` asks for the memory and
  takes no row until then.
  `aggregate/tests/windows.rs` replays the windowed cases with restarts and compares random runs with a model.
  `aggregate/lower.rs`: the plan node to a `StreamAggregateSpec`.
- `session/` (0.4 S4 part 2): `SessionAggregate`, a `GROUP BY` of keys and a session window, in append mode (the sessions
  that end at or below the eviction watermark, once) or complete mode (every session every batch). No plan node reaches it
  yet. Each row arrives with its own window `[t, t + gap)` in the session column; a NULL or empty window is dropped and not
  counted. A row is late by its **own** window, before the merge, also beside an open session, in both modes (Spark filters where
  it restores the sessions), but only in a query with a watermark (`watermark` in the spec: without one the view is 0 too,
  and would drop the sessions that end before 1970); append mode without one is refused; complete mode evicts nothing. Windows that overlap or touch merge, in the order of their starts, the stored one first at a tie.
  `layout.rs`: the stored form, version 1, which is fixed (the names end in the key format, `.k1`): `session` holds
  `[group][slot][key][start]` -> flag, schema id, format byte, end, partial row (the id right after the flag, where
  `StatePlace::start_value` puts it); `session_expiry_index` holds `[group][slot][end][key][start]` -> flag and the size class of the
  session's value (no schema id), so that a barrier reserves the memory of the closing sessions before it reads them; the entry is
  written again when the class changes. A session that grows deletes its old index entry, and its
  old session entry when the start moved, also when they are only in the overlay. Both states are in the operator's one handle: a barrier stages both and
  commits once, so a task acks one snapshot, and an idle epoch writes nothing and acks the last one again. The mode and the gap are not in the
  state, so both may change at a restart; what append mode emitted has left the state, so complete mode does not show it
  after such a change (`restart_session_append_to_complete` is Spark's run of it). A batch over the prefetch budget is taken in slices of whole keys (never a key's rows in two), and
  a prefetch holds only the stored sessions that a new window touches; the sessions one merge joins must fit in memory
  together. A barrier step that the pool refuses is tried with half the sessions, down to one.
  `merge.rs`: which stored sessions and new windows become one. `tests.rs`: against a reference model, restores, two
  tasks from one, a full pool, the stored bytes; `tests/goldens.rs` replays Spark 4.2.0's session runs of `tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json`.
- `task/lookup_join.rs` + `task/lookup_cache.rs` (0.4 S18 part B): the processing-time lookup join as a `FrameInput`
  adaptor (async calls, capacity backpressure, timeout and retries) and its per-task cache.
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
- `source.rs`: `StreamSource`, `SplitReader`, `ReadLimit`, `ReadUnit`, `SplitEvent` (S0 §6.1; `SplitEnd`: the unit and its split ended, S2 R3); a source whose offsets have an order overrides `reached`, and `cut_back` too when its log can be cut (its readers then count their `requests`);
  `identity`, `same_identity`, `high_water`, `is_behind`: what a restart compares (design 0.4-state-format-1 §5; default: nothing).
- `sink.rs`: `StreamSink`, `StreamSinkWriter`, `PreparedTxn`, `TxnPayload`, `StreamCommit`, `StreamCommitOutcome`,
  `Delivery` (S0 §6.2); `StreamSinkWriter::begin` tells a writer of a continuous run that its epoch started, before any row
  (default: nothing; `foreach` opens there); `StagedCleanup` (`recover` deletes staged files only of the `writers` that started in this
  root, below the floor) and `LeftStaged` (what it left); `enforces_writer_token` (default `false`).
- `checkpoint_file.rs` (+ `checkpoint_file/tests.rs`): the file form of every checkpoint file (header line: kind,
  format version, length, `writer`, CRC32C of the body and, last, of the header itself, so a damaged body still
  leaves a readable header); `WriterId` (design D6); a newer
  version is `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`, damage is `is_corrupt` (D5).
- `checkpoint_root.rs` (+ `checkpoint_root/tests.rs`): `CheckpointRoot`, create-if-absent with read-back (D6:
  identical bytes are its own create, other bytes `CONCURRENT_STREAM_LOG_UPDATE`), `create_if_free` (a taken name is `false`), list and delete,
  and `require_exclusive_create`, the check every start makes that the store refuses a second create;
  also the coordinator's `CheckpointStore` (D7).
- `checkpoint_log.rs` (+ `checkpoint_log/tests.rs`): `CheckpointLog`, the typed layer over the root (D7): log
  entries, hints (`log-hints/<n>`) and generation files created by one writer, listed and read back; `replay_files`
  (what a replay is planned from), `start_writers` (the writers of the `start` entries); the newest `.restore`; the D5 check
  against the store; `open_metadata` creates or reads `metadata` (missing beside epochs is refused).
- `metadata.rs` (+ `metadata/tests.rs`): the `metadata` file, the query's id and creation time; `new_query_id`.
- `log_entry.rs` (+ `log_entry/tests.rs`): `log/<n>.json`, the numbered log that replaced `manifests/<e>.json`:
  `EntryHeader` (token, generation, epoch and their maxima), `EntryBody` (`Start`, `Checkpoint`, `Fence`, `Sealed`).
  A slot is created once and never rewritten.
- `log_view.rs` (+ `log_view/tests.rs`): `LogView`, what a listing of the log says: head, next start, checkpoint
  candidates newest first, and when the hint is not enough (`needs_whole_log`).
- `source_log.rs` (+ `source_log/tests.rs`): `sources/<id>/<n>`, a file source's batches (`SourceLog`); dense, a taken
  number is adopted, `options_hash` covers the options that select files. The run driver will call `check_options`
  (and `append`: no product caller yet).
- `generation.rs` (+ `generation/tests.rs`): `generations/<g>`, `.restore`, `.end` (S0 §5.1) and the downgrade
  check of S0 §5.4 step 3 (`check_downgrade`, design D5). `.restore` holds the run's `sources` and `next_source_id`
  (D9), checked on decode; the newest `.restore` is never deleted.
- `source_ids.rs` (+ `source_ids/tests.rs`): D9, pure: `SourceEntry`, `PlanSources::{Named, Unnamed}`, `match_sources`
  (the plan's sources against the newest record's list, else the newest `.restore`'s; an id is never given twice).
- `recovery.rs` (+ `recovery/tests.rs`): the rules a start applies before it opens state (S0 §5.4, §5.5):
  `FailedStarts`, the failed-start count (r30) behind `krishiv.stream.recovery.maxFailedStarts`.
  `recovery/start.rs` (+ `recovery/start/tests.rs`): `start`, S0 §5.4 steps 1-3a (metadata check, every read-only check, then the `start` entry at
  head + 1 and a second listing, generation and its verify depth, commit-marker assert, D5 downgrade check, D3 limits, D1/D2 plan check, D9 source ids, fall-back, `.restore`);
  the plan and state checks come from the caller (`StartChecks`). A refused start writes its own `.end`.
  `Started::report` is the `StartReport` (which parts enforce the token, per sink).
  `recovery/token.rs` (+ `recovery/start/tests/{token,rollback}.rs`): the writer token (ADR 0085): `WriterClaim` (token, update,
  the checkpoint a named start restores), `check_head` (a lower token is `KRISHIV_STREAM_WRITER_FENCED`; of equal ones
  the later start wins; without tokens a loser stays `CONCURRENT_STREAM_LOG_UPDATE`), `check_request` (of equal ones
  that both have an `update_id`, only the same id starts, an in-run restart too: `TOKEN_IN_USE`; entries `operator.rs` `Accepted` does not take, such as a
  start in a slot retention had freed, are passed over; a fence's token goes to the start that names
  its checkpoint), `StartReport::is_enforced` (a query without sinks is not enforced), `StateFormatUpgrade`,
  `name_taken` (whether an in-run restart may pass a taken epoch-record, cut or source-log name: only while no entry
  stands above this run's newest).
  `recovery/operator.rs` (+ `recovery/start/tests/operator.rs`): entries written without a run: `fence`, `seal`,
  `fence_damaged` (over a newest entry that cannot be read) and `headers`, the platform's look at the log.
  `recovery/replay.rs` (+ `recovery/replay/tests.rs`): `plan_replay`, pure: the chain of epoch records above the
  restored checkpoint (by `prev_epoch`), the first new epoch, the confs and the watermark seed; two
  branches above an operator's fence are refused (`ReplayError::TwoBranches`), never guessed.
  `recovery/background.rs` (+ `recovery/background/tests.rs`): the background `Full` check of a `Structure` start
  under `previous` (`Started::background`, `BackgroundCheck`: the manifests held until it passes, `run` over
  `FullCheckFiles`, `VerifiedFiles` kept across in-run retries; a bad file ends as `state_read_error`, `pending`);
  `Started::end_verify` gives the end record's `verify`.
  `recovery/source_check.rs` (+ `recovery/source_check/tests.rs`): `SourceFacts`, a source with its identity and high
  water, read anew by the caller for every start (`StatePlan::sources`); before state is opened, a source that holds
  other data refuses the start (`KRISHIV_STREAM_SOURCE_CHANGED`), or with `may_lose()` gives the text of
  `StateStart::source_warning`, for the run driver to log.
  `recovery/state.rs` (+ `recovery/state/tests.rs`, `state/tests/restart.rs` the kill and damage matrix, feature
  `slatedb` and `test-store`): `QueryState` (the backend follows from the checkpoint location: SlateDB, or refused without the
  feature; memory only without a location, never a silent fallback; `CheckpointLocation::Anchored` writes below an open
  directory, for a caller that checked the path: a link put in it later is refused; the backend's root is empty, so
  the folder may have any name and may move), `StateClaim` (instances, write buffers and the
  engine's shared `StateCache` reserved before anything is opened, kept across in-run retries), `StateStart` (the caller's `StartChecks`; `check_fresh` is the check
  of a start that restores nothing; `definition_warning` the text a Spark-API restart warns with when an operator's
  definition changed, for the run driver to log) and `open` -> `OpenState` (one handle per operator and partition;
  `layouts` and `next_state_slot` are what this run's manifests store); the checkpoint's partition count wins on a
  restart. `StateStart::assign` -> `StateAssignment` (per operator its id, state slots, the states the checkpoint does not
  hold and the snapshots it restores; the claim) is for operators that open their own state; `give_back` returns the claim.
  `recovery/sinks.rs` (+ `recovery/sinks/tests.rs`): `SinkLedger`, the sink side of a start and of each commit: `open`
  is S0 §5.4 step 4 (commits the unmarked groups again with `recovered = true`, the restored manifest's open one too,
  and writes their markers; at-least-once sinks left out; a damaged marker counts as absent and is not rewritten), the
  first live `commit` runs `StreamSink::recover` (step 5: this generation's first manifest is durable by then) and keeps
  what the sinks left (`left_staged_warning`, for the run driver to log); a failed `commit` may be repeated with the same epoch;
  `manifest_offsets` is `Resume.manifests` (manifests that cannot be read are left out). `Resume.committed` is the
  restored epoch after `open`.
  `recovery/slate.rs` (feature `slatedb`): `FullCheckFiles` for `SlateDbBackend`.
- Features: `slatedb` adds the durable backend (off: a stateful query with a checkpoint location is refused);
  `test-store` is for tests only and turns no backend on.
- `plan_check.rs` (+ `plan_check/tests.rs`): D1/D2, `OperatorKind` (Spark's short names), `OperatorDescriptor`,
  `Matching::{Ordinal, Lineage}`, `match_operators` / `check_operators`, `StoredOperator` and
  `check_manifest_operators` (the manifest's operators in ordinal order); Spark 4.2.0 goldens
  `tests/fixtures/spark-4.2.0/stream-state-schema.json`. Two hashes of one version (`LINEAGE_VERSION`; the version
  before is compared through `OperatorDescriptor::previous`): `lineage` (kind, sources, upstream, keys) and `detail`
  (own functions, arguments, outputs). A pipeline (`Lineage`) pairs by pinned `name`, then by hashes, and refuses a
  changed `detail`; a Spark-API query (`Ordinal`) ignores names, and a changed hash warns (`definition_changes`) or
  refuses (`OnDefinitionChange`, `krishiv.stream.restore.onDefinitionChange`). An aggregate (`stateStoreSave`) none
  of whose stored states the plan reads is always refused, also with the schema check off: it would start empty.
  `check_plan_names`: 1 to 128
  characters, unique. States pair by name; a stored state the plan has only under another key format (`agg.k1`, now
  `agg.k1.c1`; `norm_key::state_base`) is `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`, also with the schema check off, never
  one state dropped and one added. `StoredOperator.places`: the slot and value schema of each state, by name.
- `state_layout.rs`: where an operator's states are in its one handle. `OperatorLayout::assign` keeps the slots the
  manifest has, gives a new name the next slot (`next_state_slot`; never used again, 65,536 in a query, then
  `KRISHIV_STATE_SLOTS_EXHAUSTED`) and lists the slots of names the plan dropped (`retired`: the backend deletes their
  rows in the first commit). `open_state` opens the handle, from the `RestoreFrom` of its spec (the checkpoint's epoch
  and snapshots; several after a rescale); every stateful operator uses it, commits it once at a checkpoint and returns
  that one snapshot. The names an operator gives its states come from its `state_name(s)` and, for a plan node, from the
  `*_state_name(s)` beside its `*_spec`. `StatePlace::start_value` / `read_value` write and check the first bytes of a
  value: no TTL, then the schema id.
- `manifest.rs` (+ `manifest/tests.rs`): `Manifest` (S0 §5.2) with `operators` / `next_operator_id` (D1, D2; schemas
  as Spark's `DataType.json` strings; `detail` required, `name` optional), `engine_version` and `plan_features` (E22: ADR 0040 ids; `start` refuses a
  manifest whose features this build lacks, `KRISHIV_STREAM_CHECKPOINT_PLAN_FEATURES`, never falling back); its JSON form
  lives only in the private `wire` module. An operator's `states` hold `slot`, `value_schemas` and the
  `value_schema_id` new values have; the decoder refuses as damage a missing slot, one used twice or not below
  `next_state_slot`, an unlisted schema id, two snapshots of an operator that share key groups, and a snapshot whose
  `epoch` is above the manifest's (one of an idle range is below it).
  `source_identities` and `high_water` are what each source held at the epoch's end offsets (no key when empty); the
  run driver fills them.
- `ttl.rs` (+ `ttl/tests.rs`): state TTL (S14): `StateTtl`, `TtlClock`, `TtlState` (expiry stamps, expiry index, read
  filter, sweep over a `StateHandle`); the manifest's operator entry holds the TTL, with the checkpoint-only plan
  feature `state-ttl` (`manifest::STATE_TTL_FEATURE`). `ttl/check.rs`: `TtlQuery` and `StateTtl::of_query`, the confs
  read at a query's start and the refusals there; `ttl/tests/model.rs`: the property test against a reference model.
- `sources.rs` + `sources/`: the built-in sources; `rate.rs` is `rate-micro-batch`, `rate_per_second.rs` is `rate` (offset: whole seconds and the creation time; `with_clock` for tests), `memory.rs` the in-process memory source (a unit without an end, for the continuous profile, reads on as batches are added), `socket.rs` is Spark's `socket` source (tests only), `file.rs` the file directory source (`FileSource` over a caller's `FileStore` and `FileDecoder`; `with_log` keeps its log durable and `open` reads it back at a start; without them it is in memory; an `AvailableNow` run cuts from the listing taken at its start and lists no more, so a file that vanishes fails its read), `source_log.rs` that log's entry format, `sources/<id>/<n>`, written before the cut returns and never rewritten, `cloud_files.rs` the options of the `cloudFiles` format (what is not supported is refused by name), `schema_evolution.rs` the `cloudFiles` evolution modes, `schemaHints` and the append-only merge of new columns, `schema_inference.rs` which files the first schema is inferred from, the all-strings default and the widest-type merge of Parquet, Avro and ORC file schemas, `schema_log.rs` the schema versions `_schemas/<k>` under `schemaLocation`, each owned by one query and source and stored before the query fails for a restart. `file/sink_log.rs` reads a directory through Spark's `_spark_metadata` sink log (not for `cloudFiles`), the `AvailableNow` listing included.
- `sources/clean_policy.rs`, `clean_log.rs`, `cleaner.rs`, `path_glob.rs`: `cloudFiles.cleanSource` and the loose path
  patterns: the options and the move target; commit times and progress beside the source log; the deletes and moves
  (best effort: a failed file is tried again at the next start). `FileSource` runs them from its `committed` hook.
- `inbox.rs` + `inbox/` (+ `*/tests.rs`; design 0.4-queues §3): the durable buffer in the checkpoint for sources whose
  broker forgets a confirmed message, `sources/<id>/inbox/<lane>/<seq>.seg`. No continuous query (`check_continuous`): a unit is a written segment. `segment.rs` the file format; `lane.rs`
  `LaneWriter` (one writer per lane; list after the PUT and before the confirmation fences an older generation, the
  highest segment is never deleted, `roll` and `delete_below` empty an idle lane); `receive.rs` `Receiver` (what a connector implements),
  `InboxLane::run` (collect, write, then confirm; stops at the first error, and so does the source), `InboxLimits`;
  `source.rs` `Inbox::open` -> `InboxSource` (a `StreamSource`: lane = split, offset = next `seq`, segment = read unit)
  and one `InboxLane` per receiver; `state.rs` what both share (backlog, committed offsets, failure); `testkit.rs` a
  fake broker, a faulty store and a clock that skips waits. `options.rs` `InboxLimits::from_options` (`inboxMax*`) and
  `refuse_start_options`; `StreamSource::refuses_bounded_triggers` is `true` here (no `AvailableNow` or `Once`). A missing or damaged segment is
  `KRISHIV_STREAM_INBOX_DATA_LOSS`, never a skip.
- `sinks.rs` + `sinks/`: `console.rs` (Spark's `show` text), `memory.rs` (named in-process tables, output modes, restart rule), `foreach.rs` (`foreach` row-scoped, `foreachBatch` batch-scoped; in the continuous profile `StreamSinkWriter::begin` makes `foreach` call the user per row as rows come, and a writer left open is closed with an error on drop; the console prints an epoch at its barrier and holds the text of its first `numRows` rows only, no batch).
  `mv.rs` (+ `mv/tests.rs`): `MvStreamSink`, a refresh's writes to a materialized view's table: rows are staged in the
  checkpoint root and committed as one overwrite or merge per commit group. `mv/staged.rs`: the staged files, their
  names and the transaction payload. `mv/consolidate.rs`: the net rows of a change before it is merged.
  `file/log.rs` (+ `file/log/tests.rs`): the format of `_spark_metadata` (file names, compaction interval, compaction,
  expiry, Krishiv's commit mark and `krishiv.json`), a port of Spark's rules without I/O; change it only with a golden.
  `file/commit.rs` (+ `file/commit/tests.rs`): `FileCommitter`, one group's commit over a caller's `FileLogStore`
  (create-if-absent of the next log file, commit mark, `onLostCommitMark`, cleanup); errors get their classes in the sink.
- `task/` (S3): `run.rs` `StreamTask` (the long-running loop: `FrameInput` -> `FrameStep` -> `FrameOutput`, the S2 §2
  seam: `FrameInput::next` yields `(input index, frame)` and `barrier_cut`; `FrameStep::accept` then `next_output`
  one output at a time, each sent before the next is asked for (one output in flight per task); after a sent `Barrier`
  or `End` the step's `take_ack` goes to the `AckSink` (`with_acks`) as `AckKind::Barrier` / `Ended`, and an ack with
  no sink is an `INTERNAL_ERROR`; it sends
  before it reads again, so backpressure reaches the sources through the awaits; every wait races the query's
  cancellation; `TaskMeter` times reads as idle, the step as busy and sends as backpressured on the executor's
  `Clock`, ST-8(a), with the barrier step's share, `align_ns` (each barrier's alignment from the first edge's barrier to the last; it overlaps the other times) and a held-bytes gauge; a pending send is raced only against
  cancellation, never dropped otherwise; `with_in_flight` charges the unsent output to a reservation; `for_operator` also counts the step's busy time, rows and batches as an operator's `OperatorMetrics` (`compute_time`), merged once into the query's metrics when `run` returns (`QueryContext::merge_operator_metrics`);
  `PassThrough` until S2's barrier step), `align.rs` `TaskAligner` (S2 R4: a task's edges, each a merged `FrameInput`, under one krishiv-exec `EpochAligner`; a blocked or ended edge is not polled, the others race with `select_all`, so an edge's `next` must be cancel-safe; a `Data` frame carries its edge index), `barrier.rs` `BarrierStep` (S2 §2: the `FrameStep` over a chain of `Stage`s, stream-safe exec operators and `StreamStateOp`s; one output per `next_output`, deepest pending stage first; `EpochStart` opens stateful state once and rebuilds stateless state from the per-epoch `EpochContexts` factory, emits `EpochStart` last stage first; `WatermarkFrom::Record` applies the record's watermark at the barrier, `InBand` each advancing watermark in whole milliseconds, starts at the manifest's (`with_watermark`) and gives its stages each `EpochStart` with the watermark it has reached, since the record is older; at a barrier finish/flush stateless, watermark/tick/barrier emits stateful, then the ack with state only at checkpoints; `End` mid-epoch checkpoints it with an Ended ack; `barrier_tests.rs`), `source.rs` `SourceInput` (a continuous source task's input: the `SplitReader`
  raced against a control input for barriers, `Idle` backs off on the clock, `position()` is the barrier's cut, `with_unit` makes it the unit's `barrier_cut`, `SplitEvent::SplitEnd` puts the split in the cut's `ended_splits`) and `EpochSourceInput` (S2 R3, epoch-batched: `SourceControl::StartEpoch` -> `EpochStart(e)`, each unit read to its end in order, then its own `Barrier(e)`; empty `units` still start and end the epoch; control read only between epochs; `Release` kept as `released_through`, a `BarrierRequest` refused) and `ContinuousControl` (R3 continuous: `SourceControl::BarrierRequest` -> `Barrier(e)` then `EpochStart(e+1)`, its `units` (R2 new splits) kept for `take_assigned`, `Release` kept, `StartEpoch` refused; a `Halt` (the source refused the run) is its own `ControlStep`, so `ContinuousSourceInput` sees it before it polls a reader again and reads nothing more; a `BarrierRequest` after it is an internal error; a `SourceInput`'s control input; `starting_at(first)` emits `EpochStart(first)` first and makes each request close the open epoch; `source_tests.rs` T5, T6), `continuous_source.rs` `ContinuousSourceInput` (R2 task side: a continuous task's readers over its start units and each unit a `BarrierRequest` assigns, opened after the `EpochStart` that follows; readers race each other from a rotating first one and the control input first; the opens race the readers and the control input, and a `Barrier` or `End` is held until every unit is open; an `Idle` reader waits its backoff alone, the wait kept with it; nothing read before the first `EpochStart`; every cut holds each open unit's position, a `SplitEnd` unit is in one cut with its split ended, then dropped; an `at_units_end` request (R10 replay) is held until every unit ended, and after its cut the ended units are dropped; the control input is read on while a frame is held, and what follows waits behind it in order; after a `Halt` a held barrier still waits for the opens, a held `at_units_end` one whose units did not end is an error, and with no barrier held the units left are not opened; `with_watermark` gives it an assigner, whose frame follows the frame that changed the value and precedes the barrier), `watermark_assigner.rs` `WatermarkAssigner` (F24, S5 R5: the continuous profile's watermark, kept per split; the task sends the lowest value of the splits that are neither idle nor ended, never a lower one than before; a split is idle only with `with_idle_after`, off by default; `with_seeds` starts each split at its value in the manifest, and `split_watermarks_of` collects those values from an epoch's acks and refuses a split in two acks; `local.rs` makes it for a continuous run and puts the values into the manifest; `watermark_assigner_tests.rs`); the loop takes `FrameInput::barrier_cut` (`SourceCut`: positions + ended splits + gaps + the assigner's watermark and split watermarks) at every `Barrier` and `End`, so an Ended ack holds the source's position too, `config.rs` `channel_config` (the channel budget from
  the run's confs, `krishiv.stream.*`), `tests.rs`.
- `trigger.rs` (+ `trigger/tests.rs`, S4 §1): `StreamTrigger` (Spark's trigger as given; `real_time` is
  `trigger(realTime=...)`'s check, `parse_interval_ms` an interval text in milliseconds, `check_at_start` `start()`'s `minBatchDuration` check), `RunTrigger` (Spark's trigger or `krishiv.mode=continuous`;
  `choose` reads the option and raises `KRISHIV_STREAM_MODE_CONFLICT`), `Profile`
  (`of_trigger`, `kind`), `TriggeredKind`, `ContinuousParity`, `spark_time` (Spark `timeConf` text;
  a negative value is `None` there, but `check_at_start` accepts one as Spark does).
- `lower.rs` (+ `lower/tests.rs`, DS-2b): `lower`, a physical plan of source, projections, filters, generators (`explode`, time windows; no Python UDTF) and at most one
  streaming aggregate (update and complete mode, and append with a watermark on a grouping key, else refused; its descriptor has no lineage or
  detail hash yet, so a restart does not notice changed aggregate functions of the same state types) to a source and
  stateless operators (any other node is `KRISHIV_UNSUPPORTED_FEATURE` naming it); `LoweredQuery::then` puts a
  `StatefulStage` on top (its `StageFactory` builds the operator from a `StageState`); a `StreamWatermark` node becomes an event-time guard on the stage below it, or on a pass-through stage when that stage has one or there is none (`guards`, `delays_ms`; it is not part of the definition hashes, so a changed delay starts from the old checkpoint); `source_watermark` is the one watermark the continuous profile's source tasks make themselves; `LoweredQuery::tasks` gives each guard and the source's watermark the run's `FutureRowsPolicy`
  (`check_at_start` refuses `side_output` with a limit, because no query writes the table yet, and for a continuous run a limit below its longest epoch) and refuses state
  in more than one task or partition. A deduplication without keys (`dropDuplicates([])`) is a stage that fails its first
  batch with `KRISHIV_STREAM_KEYS_EMPTY`, Spark's text.
- `definition.rs` (+ `definition/tests.rs`): `Definition`, what a stage's rows and columns are as hashes, followed from the source through
  filters, projections, generators and aggregates by `lower`; it gives an aggregate its `lineage` and `detail` (D1). Column order, names, pruned
  columns, attribute ids, nullability and session settings change neither. A Python function counts by its name and call, not its
  code. The size and start of a tumbling window are in the `detail` of the first operator that reads it (a key, a call, an
  event time or a filter below), not in the `lineage`: Spark restarts with another one, so it warns or is refused under `error`; a sliding window's sizes count in both. A stage added with `LoweredQuery::then` ends it. The values are stored: the pinned test fails when they change, and then
  `LINEAGE_VERSION` must rise.
- `local.rs` (+ `local/tests.rs`, DS-2b): `LocalQuery` runs a lowered query's tasks in this process, `LocalIo` is their
  `CoordinatorIo` and `CheckpointStore`, `LocalCancel` stops it. A continuous run starts in two steps: the
  loop plans the source's units, then `LocalIo::launch` starts the tasks with them; its manifest takes the epoch's ends from the loop. A task
  that panics while it is dropped keeps its first error and still sends `Closed`; a failed one sends `TaskLost` before it is
  dropped: the drop closes its exchanges, and a peer's "sender is gone" must not reach the coordinator first; `splits_lost` takes the accepted
  splits out of the offsets that each manifest copies. Its manifests name the plan's operators (an ack with other
  state is refused) and carry the source's `source_identities` and `high_water`, and the loop's `EpochFacts` (`epoch_facts`, told just before
  the manifest): the life-long late, future, bad and lost counts, which `query.rs` gives back to the loop at a start.
  `LocalTask::guards` are the event-time guards of the task's stages (from `LoweredQuery::tasks`); the manifest's
  `watermarks` are `EpochFacts::watermarks`. `LocalTask::watermark` is the one a continuous source task makes itself, seeded from
  `LocalStart::split_watermarks`; only a continuous run's acks may hold watermarks, and its manifests hold `split_watermarks`.
  A batch-scoped sink's epoch is committed before the manifest with the transactions of that epoch's acks
  (`BatchSinkHook::call`), so its ack may hold a staged one; another sink's is still refused.
- `query.rs` (+ `query/tests.rs`, `query/tests/stateful.rs`, DS-2b): `run_query`, one whole run: `metadata`, `start`, the open group committed
  again, the replay, new epochs, `.end`. Tells the loop which source each task reads (`LoopConfig::task_sources`), so
  `Assignment` (`coordinator/cut.rs`) gives a split only to a task of its source, and which tasks read edges (`aligned_tasks`), and which of the query's
  operators ask for an epoch without data (`with_no_data_epochs`, compared with the one global watermark). The session's only entry; reads the `recovery::SourceFacts` for the start's
  source check; `Stateless` is the `RunState` (`StartChecks` and the state assignment) of a
  query without state, `StateStart` that of one with state. The watermark starts at the later of the newest record's
  eviction value and the manifest's (`watermarks`), so the rows of the last epoch before a restart count; a continuous run keeps the same trackers, fed by its source tasks. Refuses `Trigger.Continuous` and fall-back.
- `query/continuous.rs` (+ `query/tests/continuous.rs`, S4 §4): a real-time trigger or `krishiv.mode=continuous` through `run_query`: the restored group is
  closed, the loop plans the units, the tasks start, and `ContinuousLoop` runs until the query is stopped or fails; every checkpoint epoch
  reports its progress (`EpochHooks`), with the epochs before it that had no checkpoint counted in (a real-time trigger has none); a `processAllAvailable` ends when what the sources held at the call is committed (`DriverEnv::wanted`, `processed`): an epoch without rows is no answer, since it may be a replayed one or come before a slow fetch. One watermark directly on a column of the source is made by the source tasks (`LoweredQuery::source_watermark`, `WatermarkAssigner`) and goes on from the manifest's split watermarks. `check_run` refuses any other watermark (also one above a projection or filter: F24 reads the source's own batches), batch-scoped sinks and `Trigger.Continuous` before anything is written.
- `query/switch.rs` (+ `query/tests/switch.rs`, S4 §5): a restart under another profile. A batched epoch has its ends in the record, a continuous one in a cut file; `switch` gives the stored epochs, in memory, the form the new run's loop reads, so a replayed epoch keeps its id, context and ends. Positions are cumulative, because `ContinuousLoop` drops a split that a cut leaves out. A continuous epoch replayed by another profile always gets a checkpoint: a bounded trigger may end after it. `split_watermarks`: a split without a value in the manifest starts at the query's watermark. `open_epoch_of_another_loop`: a query with a watermark and state is refused while an epoch of the other loop is open, because the two take other rows for late. A failure leaves one, and so does a stop under `krishiv.mode=continuous` after an epoch without a checkpoint (a stop makes no last checkpoint); after a stop of any other trigger nothing is open.
- `stateful/` (G19, T033): the operator of `transformWithState` and `applyInPandasWithState`; the user's code is behind
  `ProcessorCaller` (`mod.rs`). `operator.rs` buffers an epoch's rows and calls the code at the barrier (initial state,
  data by key, timers or timed-out groups, complete), `server.rs` answers the code's state requests (value, list, map),
  `timers.rs` timers and what is due, `group_state.rs` one state per group and its timeout, `overlay.rs` the writes since
  the last commit over the state handle, `layout.rs` the key and value bytes (the table is in its module doc).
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
  `commit_retry.rs` (`run/tests/commit_retry.rs`, `continuous/tests/commit_retry.rs`) `GroupCommit`: a group's sink commit,
  repeated with a doubling wait (100 ms to 10 s) until `krishiv.stream.sinkCommitRetryTimeout` has passed since the first
  failure; a lost query (`CONCURRENT_STREAM_LOG_UPDATE`, a fenced writer) is never repeated; a cancel ends the wait, a stop does not,
  `source_commit.rs` (+ `source_commit/tests.rs`) `SourceCommits`: which manifest's positions a source's `committed`
  gets after a commit marker (its own epoch's; one manifest behind for a destructive source under
  `destructive_hold_back`), and the one repeat after a restart (S0 §5.4 step 3a, §6.1).
  `continuous.rs` tells its caller of each epoch through `EpochHooks` (`continuous/tests/hooks.rs`) and closes a restored group first
  (`commit_restored`);
  a refusal by the source sends every task `Halt` at once, and only epochs whose barrier was sent are finished; `Resume.recorded` says that the query
  has a record, also one without starts, so a split found later starts at its earliest offset;
  a waiting `processAllAvailable` goal lists the sources, so it has the splits no record starts yet, each from where its first
  reader will start; a split that `StreamSource::cut_back` names (its position is past the newest offset: truncated, or a topic
  created again) is not reached, whatever `reached` says of the numbers, until the reader went back (a gap, a lower
  position) or, once the log has grown to the position again, its `SplitReader::requests` show an answer asked for after that;
  at a restart it tells the source of the splits that are gone (`StreamSource::splits_lost`, asked also about the starts taken over from skipped records: an error, or the run goes on without
  them), and a replayed epoch takes the positions and ended splits that no task reports from its cut (`continuous/tests/resume.rs`);
  `continuous.rs` holds a due barrier back while the checkpoints in flight are at their maximum and counts each held
  tick (`ContinuousLoop::held_ticks`; no product reader yet),
  After a fall-back the loops (`run.rs`, `continuous.rs`, `Resume`) replay the skipped epochs from their records as
  `BarrierKind::EpochOnly`, with no entry and no marker, and close one group at the first checkpoint past them.
- `record.rs` (+ `record/tests.rs`): the epoch record file `epochs/<e>.json` (`encode_record` / `decode_record`, S0 §2.1, R1, R2; `RecordHeader`: `start_slot`, `record_id`, `prev_epoch`) and the continuous cut file `epochs/<e>.cut.json` (`EpochCut`, R10: positions and the splits ended in the epoch); `PINNED_SPARK_CONFS` / `pinned_conf` (Spark 4.2.0 `relevantSQLConfs`, the line's defaults, keys a line lacks left out); T18 against `tests/fixtures/spark-4.2.0/stream-offset-log.json` (generator `tests/scripts/gen_stream_offset_log.py`).
- `coordinator/sweep.rs` (+ `sweep/tests.rs`; design D3): `Sweeper`, the pass over the state backend that removes instances
  of older generations no retained checkpoint entry names; the first pass waits for this generation's first checkpoint,
  then one every `SWEEP_PERIOD`. An unreadable entry stops the pass, a newer generation's entry ends the run. `RunSweep`
  is what `query.rs` makes of it for a query with durable state: `beside` sweeps in the coordinator's own task while the
  epochs run and is dropped with them (the next sweep finishes a cut one), and `last` makes one pass, at most
  `LAST_SWEEP_LIMIT`, after a run that finished its data before any sweep, so that repeated bounded runs do not pile up
  state; a stopped or failed run makes none. A failure is a warning in the query's log, never its end.
  krishiv-sim's kill test makes one pass per process.
- `released.rs` (+ `released/tests.rs`): `ReleasedThrough`, the newest epoch the coordinator released, shared with the
  tasks; `commit` commits an epoch of a state handle, then releases its departed snapshots.
- `marker.rs` (+ `marker/tests.rs`): the commit marker `commits/<c>` (`encode_marker` / `decode_marker`, S0 §5.2, §5.3 step 4; the body names its group).
- `watermark.rs` (+ `watermark/tests.rs`): `WatermarkTracker`, `WatermarkPolicy`, `floor_to_ms` (S5 step A; Spark's
  `WatermarkTracker`, tested against `tests/spark-golden/streaming/watermark/`).
- `output_mode.rs` (+ `output_mode/tests.rs`): `OutputMode`, `ShapeNode`, `JoinKind`, `check_streaming` (S5 step D;
  Spark's `UnsupportedOperationChecker.checkForStreaming` over a plan summary, tested against the goldens' `output_mode_matrix`).
- `late.rs` (+ `late/tests.rs`): `late_filter`, `late_split`, `late_split_within` (asks for memory before it copies; a batch whose rows are all late is not copied), `EventTimeColumn`, `LateFiltered`, `LateSplit` (S5 step B; the late-row filter every
  stateful operator applies, Spark's `applyRemovingRowsOlderThanWatermark`; drop counts tested against the goldens).
  `late/memory.rs` (+ `late/memory/tests.rs`): `split_bytes`, what to ask for before a split (the values a slice refers
  to, the room Arrow makes for one value a row at every level below a list, and a list of buffers a part for views below
  one), `check_measured`, which refuses list views, unions and run-end encoded columns (no type of the engine), and
  `new_bytes`, what the copies hold beyond what they share with the batch (it copies no list of data buffers; not called
  when every row is late). The
  `end` of a struct is found by its name: the analyzer takes any struct with a timestamp `end`, in any position.
- `delivery.rs` (+ `delivery/tests.rs`): `DeliveryMode`, `requested_delivery` (sink option `krishiv.delivery`, else
  `krishiv.stream.delivery`, else auto) and `effective_delivery` (checked against the sink's `Delivery`; S5 step E).
- `guarantee.rs`: a query's effective guarantee from `may_lose` per source and the sink's `Delivery` (the 2 x 3 table, no `Ord`), the refusal of a request it does not meet (`Unmet`, every limiting cause), and the restart check against the recorded facts (P4-T054, design r3).
- `sources/time_string.rs`: `time_string_ms`, Spark's `timeStringAsMs`; it accepts negative values, so a caller that needs a positive one checks.
- `coordinator/io.rs` `CoordinatorIo::read_epoch_units` plans all changed ranges of an epoch in one call, so a source can cut by the size of the epoch (Kafka's `minPartitions`).
- `ReadLimit::SourceDefault` (`source.rs`) lets the source apply its own limits; `ReadLimit::All` reads everything available whatever they are (Trigger.Once).
- `key_load.rs` (+ `key_load/tests.rs`): `KeyLoad`, the hot and wide keys of one stateful operator in one epoch (S8 D6):
  taken from `StreamStateOp::take_key_load` at the barrier, after the operator emitted, into `BarrierAck::key_load`;
  folded per operator into `EpochFacts::key_load`; never persisted.
- `late_rows.rs` (+ `late_rows/tests.rs`): `LateRowsPolicy` (`krishiv.stream.lateRows`), `QuerySurface`, `LateRowsTally`,
  `LateRowsAlert`, `side_output_rows`/`side_output_schema`/`side_output_table` (S5 step C: late rows are counted per
  operator from `BarrierAck::late_rows`, alerted per epoch, and optionally written to `<target>__late`).
- `late_rows/side.rs` (+ `late_rows/side/tests.rs`; STREAM-LATE): `LateRows`, what `StreamStateOp::take_late` gives after a
  `process` that took its input (input rows, before partial aggregation; not Spark's `numRowsDroppedByWatermark`);
  `LateRowsWriter`, which `BarrierStep::with_side_output` writes to and prepares at a `Checkpoint` barrier only, into the
  same ack as the main sink's transaction; `resolve_side_output`, which refuses an explicit `side_output` at start unless
  both sinks are `exactly_once`, and falls back to counting under `auto`.
- `data_loss.rs` (+ `data_loss/tests.rs`; STREAM-SAFE): what a source does when its input lost records before they were
  read (retention). `DataLossGuard` holds `failOnDataLoss` (default: stop with `KRISHIV_STREAM_SOURCE_DATA_LOSS`, or the
  source's own class through `lost_or`, as Kafka's `KAFKA_DATA_LOSS`); with `false` it warns once per gap and keeps the
  `SourceGap`. The source has one guard for its cuts, each reader another (`for_reader`): a reader's gap goes with its own
  epoch through `SourceCut::gaps` and the ack, a cut's through `StreamSource::take_gaps`, never one through the other.
  `LossTally` in the coordinator joins both, counts a gap of a split once by where it starts, and writes the totals to
  each manifest (`source_loss`), so a replay after a restart counts the same. A size the source cannot tell is an
  "unknown" gap, never 0 records.
- `future_rows.rs` (+ `future_rows/tests.rs`, `task/barrier_tests/future.rs`; STREAM-SAFE): `FutureRowsPolicy`
  (`krishiv.stream.futureRows.maxAhead`, off when unset, and `.action`), `EventTimeGuard::judge`, which
  `BarrierStep::with_event_time` applies before the first stateful stage. A future row is one whose event time is more than
  `maxAhead` ahead of the epoch record's timestamp, never of the wall clock, so a replay judges it the same. It is counted
  under every action: `ignore` keeps the row but leaves its time out of the watermark, `cap` lets it move the watermark to
  the limit at most, `side_output` takes it out of the stream and writes it to `<target>__future` (`FutureRowsWriter`).
  The continuous profile refuses a `maxAhead` below its longest epoch. Every record of a query with a watermark holds both
  confs of its run (`record_policy`; one without them, from an older build, ran without a limit), and a
  restart judges a replayed epoch by its record (`recorded_policy`, `LocalStart::replayed_policies`), the new ones by the
  session's confs.
- `bad_records.rs` (+ `task/barrier_tests/bad.rs`; STREAM-SAFE): `onBadRecord` in a stream. Decoders and operators put what
  they leave out into the task's `BadRecords` (krishiv-types), which `BarrierStep::with_bad_records` also holds: it counts
  them per epoch into `BarrierAck::bad_records` (one count per query, for `skip` and `dead_letter`) and gives the kept ones to
  `BadRecordsWriter`, the writer of `<target>__bad`, whose transaction goes into the checkpoint barrier's ack. The total
  lives in the manifest (`bad_records`, written when above 0). `check_bad_records` names the sinks a table needs. The
  collector and the file reader must share one `Arc<BadRecords>`: a collector the step does not hold is never counted.
- `tally.rs`: `RowTally`, the per-key counts late and future rows share: recorded from the acks, added to the totals once
  when the epoch ends, dropped when it is abandoned, and restored from the manifest.
- `coordinator/facts.rs`: `EpochFacts`, the late rows per operator, the data time and, for a continuous epoch, the
  end `positions` (its record has no end offsets) of one epoch, asked through
  `CoordinatorIo::epoch_facts`. The totals live in the manifest (optional fields), so a restart keeps them and a replayed
  epoch counts once. `watermarks` is the global watermark (µs) under the id of every watermark of the query, not each
  one's own value: a restart gives back the global value only, as Spark does (`tests/spark-golden/streaming/watermark/`,
  rule 12), and with the `min` policy the largest own value would be ahead of it.
- `coordinator/data_time.rs` (+ `data_time/tests.rs`; FEB-2): every source change visible at the data time is in the
  committed output. The clock is read before the source is asked for its head; the time moves when a commit reaches that
  head, never back. A source whose `head` is `None` leaves it empty.
- `propagate.rs` (+ `propagate/tests.rs`): `operator_views`, `PropNode`, `OutputWatermark`, `StatefulOpId` (S5 step B;
  each stateful operator's input watermark, Spark's `PropagateWatermarkSimulator`).
- `delta_join.rs` (0.4 M1): `StreamDeltaJoin`, the inner join of two or more change streams on one key: an epoch's changes
  are held (charged, not spilled) and joined at the barrier against the stored rows of the keys they touch, one state
  per input; writes wait in the join's overlay for a checkpoint. A barrier the pool refuses asks for memory and
  has changed nothing, so it runs again; the same holds for the three operators below. The residual sees net pairs only: a
  pair that no snapshot has never reaches it. `delta_join/lower.rs`: `delta_join_spec`, the
  plan node to a `StreamDeltaJoinSpec`. `delta_join/tests.rs`: against a full join, restores, a full pool.
- `match_join.rs` (0.4 M1): `StreamMatchJoin`, the outer, left semi, left anti and existence join of two change streams over
  the delta join's state: a preserved row is shown, padded or flagged by whether it has a match, read before the epoch's
  changes are stored. A residual adds one state per preserved side, the match counts; other join types
  are refused. `match_join/lower.rs`: `match_join_spec`, the plan node to a `StreamMatchJoinSpec`. `match_join/tests.rs`:
  against a full join for every type and condition, restores, a full pool.
- `recompute.rs` (0.4 M1): `StreamRecomputeGroups`, `GROUP BY` over a change stream with aggregates that cannot be inverted
  (`min`, `max`, a float `sum`): the groups an epoch touches are evaluated again from their stored rows at the barrier, a chunk
  of rows at a time, a row with a large weight by doubling; two states, the rows and the last output. `recompute/lower.rs`: `recompute_spec`,
  the plan node to a `StreamRecomputeSpec`. `recompute/tests.rs`: against a full `GROUP BY`, restores, a full pool.
- `aggregate/incremental.rs` (0.4 M1): `StreamIncAggregate`, `GROUP BY` over a change stream with aggregates that can take a
  row out (`count`, `sum`, `avg` and their `try_` forms, over exact types): a group's totals are changed at the barrier and
  its old and new rows sent when they differ; one state, and one more for the spellings of a collated key. A late
  retraction is an error under every policy. `aggregate/incremental/lower.rs`: `inc_aggregate_spec`, the plan node to a
  `StreamIncAggregateSpec`. `aggregate/incremental/tests.rs`: against a full `GROUP BY`, restores, a full pool.
- `distinct.rs` (0.4 M1): `StreamDistinct`, `SELECT DISTINCT` and `UNION` over a change stream: `+1` for a row's first copy,
  `-1` when its last one is retracted.
- `delta_scan.rs` (0.4 M1): `StreamDeltaScan`, the changes of a table between two versions as a `StreamSource`, over a
  caller's `krishiv_exec::change_source::ChangeSource` (its units and readers); `delta_scan` builds it from the plan node. `delta_scan/tests.rs`: a table in memory.
- `ivm.rs` (0.4 M1): `ivm_operator`, the plan node of an incremental operator to the operator a task runs (`IvmEnv`: what
  the operators of a task share); it does not cut a plan into fragments. `ivm/tests.rs`: scan, distinct and aggregate in one
  `BarrierStep` over two refreshes, and the nodes it refuses.
- `refresh.rs`: the refresh of a materialized view as a query of one epoch. `refresh/lower.rs`: `lower_refresh`, a change
  plan (`krishiv_exec::planner::plan_incremental`) to a `LoweredRefresh`: cut below every stateful operator, one edge per
  input, rows routed by the hash of the operator's keys, fragments numbered by position with the root last (`Sink`).
  `ChangeBinding` gives each scan its `ChangeSource` and `SourceRange` (`from: None` reads the whole table at `to`);
  `RefreshState` the backend, and the snapshots and state slots per operator; `LoweredRefresh::tasks` gives a stateful task its key-group
  range, so a later refresh may use another task count. `refresh/lower/tests.rs`: scans, joins, aggregates with and without
  keys over several refreshes and task counts, against the rows' summed weights.
  `refresh/state.rs`: the descriptor of each stateful operator (`LoweredRefresh::operators`, the one nearest the view
  first). Its hashes follow a column from its table's name, never from a source id or an attribute id, because the next
  plan may order a join's inputs in another way; the hashes are stored, so a change of what is hashed needs a new
  `LINEAGE_VERSION`. A pinned table or one with read options is refused: two scans of it would hash alike.
  `with_state_ids` gives a plan's operators the ids a checkpoint knows their state by. `refresh/state/tests.rs`: which
  changes change a hash, the named states against those written, and a refresh under an earlier plan's ids.
  `refresh/start.rs`: `source_names` (a scan's name in the checkpoint is its table's, `#2` for the second scan of one; a
  scan the lowering refuses, with read options or time travel, is refused here first, while the view can be recomputed),
  `state_plan` (what `StateStart` compares, by lineage) and `lower_assigned` (the plan over a `StateAssignment`). A stream
  starts an operator the checkpoint does not have with no state; a refresh that reads only changes must not, since the
  view would be wrong with no error, so `lower_assigned` refuses it, and an operator with a state the checkpoint does
  not hold (`new_states`). `state_does_not_fit` tells such refusals, which a
  full refresh solves, from other errors. `refresh/start/tests.rs`: two refreshes over one checkpoint, and the refusals.
  `refresh/lost.rs`: `has_checkpoint_of`: whether a root still has the checkpoint of an epoch; without it (gone, or an
  older copy put back) a saved state must not be run on.
  `refresh/run.rs`: `run_refresh` runs one refresh over a view's checkpoint, the only entry the session calls. What a
  crash left comes first and is then all it does (`RefreshEnd::finished_open`): a table commit whose marker is missing, or
  an epoch with a record and no checkpoint, at that record's versions; `RefreshRun::source_versions` names those. A scan
  goes on where the checkpoint is, whatever `range.from` says; `to` below that is an internal error. With no newer version
  no epoch runs, decided here from the versions: the coordinator's cut takes every split for a new one when the records it
  resumed from do not name the split's start. `hold` leaves the changes in the checkpoint; the next refresh without it
  commits them with its own, in one table commit. A failure to delete old staged files is a warning. It ends only after
  the state its tasks dropped is closed (`StateBackend::settled`): the caller may delete the view's folder right away.
  `refresh/lost.rs`: `lost_operators`, asked after a start that could not load its state: the operators of the newest
  manifest with files that are gone. Damaged files, alone or beside lost ones, give none: the caller recomputes a view for
  lost state only, and a recompute would hide the damage. `has_checkpoint_of`:
  whether a root still has the checkpoint of an epoch; without it (gone, or an older copy put back) a saved state must
  not be run on. `refresh/lost/tests.rs`: lost, damaged and unreadable files. A write of changes
  over a checkpoint with no manifest is refused (`start::lost_checkpoint`): only a full refresh starts one, and reading the
  tables from nothing would add all their rows to the view again. `RunSweep` removes the state of older generations
  beside the epoch, and once more after a refresh too short for that.
  `refresh/io.rs`: `RefreshIo` over `LocalIo` with its own `CheckpointWriter`: the manifest lists what no table commit
  holds yet, `open` while held and as a group once it is to be committed.
  `refresh/run/tests.rs`: refreshes one after the other and after a crash at each point, over tables, a checkpoint and a
  view table in memory.
- `ivm_state.rs`: what these share: `Table` (a state's place and its overlay, entries whose value is a weight), and the changes of
  an epoch as one set of columns (`concat`). The task owns the state handle and lends it to its tables: at a checkpoint
  every table stages its writes, then one commit takes them all. `held_batch_bytes` is what an operator charges for a
  batch it holds: the bytes of its rows, not of the buffers they are slices of, which every task of an exchange shares,
  and the array objects at every depth, which every slice has for itself.
- `join_bounds.rs` (+ `join_bounds/tests.rs`): `Conjunct`, `TimeTerm`, `JoinInputs`, `StateCleanup`, `state_value_watermark`,
  `state_cleanup`, `watermark_bound` (S13 part A; Spark's `StreamingJoinHelper` and `getStateWatermarkPredicates` over a
  summary of the analyzed join condition; tested against every join plan of `tests/spark-golden/streaming/join/`).
- `join_key_first.rs` (+ `join_key_first/tests.rs`): `KeyFirstSide`, `KeyFirstSnapshot` (design 0.4-S8, D7; a join side
  stored key first on `krishiv_state::wide`, read and evicted in chunks so a wide key does not grow the memory in use).
- `columns.rs`: what the stateful operators read from a batch: key columns (a window by its fields) and event times.
- `dedup.rs` (P4-T032): `StreamDedup`, `dropDuplicates` and `dropDuplicatesWithinWatermark` (`DedupKind`): the first row
  of a key passes, an entry leaves when its time (or expiry) is at or below the watermark, after the batch's rows; written at
  a checkpoint through the join's overlay. An empty key list is refused. `dedup/tests.rs`: against a reference model,
  restores, more tasks, fewer tasks refused, a full pool; `dedup/tests/goldens.rs` replays `tests/spark-golden/streaming/dedup/spark-4.2.0.json`.
  `dedup/lower.rs`: `dedup_spec`, the plan node to a `StreamDedupSpec`.
  `dedup/arrival.rs`: `ArrivalDedup`, the file source's `krishiv.fileSource.dedupKeys`: `StreamDedup` with the hidden
  arrival column as its event time. A key is new again `dedupWindow` after its first row (not extended by later rows); a
  row with a null key passes; the watermark is ignored. An idle source leaves the state in place until the next batch.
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
