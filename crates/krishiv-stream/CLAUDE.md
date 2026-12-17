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
- `checkpoint_file.rs`: the file form of every checkpoint file (header line: kind, format version, length, CRC32C).
- `watermark.rs` (+ `watermark/tests.rs`): `WatermarkTracker`, `WatermarkPolicy`, `floor_to_ms` (S5 step A; Spark's
  `WatermarkTracker`, tested against `tests/spark-golden/streaming/watermark/`).
- `output_mode.rs` (+ `output_mode/tests.rs`): `OutputMode`, `ShapeNode`, `JoinKind`, `check_streaming` (S5 step D;
  Spark's `UnsupportedOperationChecker.checkForStreaming` over a plan summary, tested against the goldens' `output_mode_matrix`).
- `late.rs` (+ `late/tests.rs`): `late_filter`, `EventTimeColumn`, `LateFiltered` (S5 step B; the late-row filter every
  stateful operator applies, Spark's `applyRemovingRowsOlderThanWatermark`; drop counts tested against the goldens).
- `propagate.rs` (+ `propagate/tests.rs`): `operator_views`, `PropNode`, `OutputWatermark`, `StatefulOpId` (S5 step B;
  each stateful operator's input watermark, Spark's `PropagateWatermarkSimulator`).
- `manifest.rs` (+ `manifest/tests.rs`): `Manifest` (S0 §5.2); its JSON form lives only in the private `wire` module.

## ADRs (in `../krishiv-internal/adr/`)
0015, 0016, 0017, 0018

## Test
`cargo nextest run -p krishiv-stream --no-tests=pass` · `cargo clippy -p krishiv-stream --all-targets -- -D warnings`
