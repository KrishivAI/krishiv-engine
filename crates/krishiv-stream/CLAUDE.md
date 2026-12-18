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
- `source.rs`: `StreamSource`, `SplitReader`, `ReadLimit`, `ReadUnit`, `SplitEvent` (S0 §6.1).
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

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
