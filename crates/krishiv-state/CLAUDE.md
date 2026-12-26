# krishiv-state

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).  
**Real code arrives:** P4 (P6 native default); Opus.

## Purpose
Streaming state store (SlateDB-backed first, then the native `krishiv-state` backend).

## Invariants
- State files carry a format version; N reads N−1 (upgrade tests).
- No RocksDB (ADR 0019); backend chosen by E05.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## Layout
- `snapshot.rs`: `KeyGroup`, `StateOperatorId`, `StateNamespace`, `StateSnapshot` (S0 §4, §5.2; plain data, no
  serde: the manifest's JSON form is krishiv-stream's).
- `backend.rs`: `StateBackend` (`open(ns, generation, groups, from)`, the only restore path; `sweep(generation, retained)` ->
  `SweepReport`) and `StateHandle` (sorted
  `multi_get` / `scan_range` of committed epochs, buffered `put`/`delete`/`delete_range`, `flush`, `commit_epoch` ->
  `StateSnapshot`, `release(through)`: drops its own snapshots of departed epochs, never fails) (S0 §4).
- `key.rs`: `KeyRef` and the key layout `(key_group u16 BE, key)`, window-first `(key_group, window_end_us, key)`;
  signed parts order-preserving (`ordered_i64`: BE, sign bit flipped). `MAX_KEY_BYTES` = 65,535 for the whole encoded
  key (SlateDB stores key lengths as u16 and panics at flush past it); a handle refuses a longer key with
  `KRISHIV_STATE_KEY_TOO_LARGE` (54000) before any backend sees it.
- `memory.rs`: `MemoryBackend` (S1 tests, krishiv-sim): versioned entries per epoch in process memory; handle bytes
  (format 1) = epoch + key-group range; restore drops the range's versions after the snapshot epoch, opening empty
  forgets the range; a refused write (outside the handle's range: internal error; over `MAX_KEY_BYTES`: `KRISHIV_STATE_KEY_TOO_LARGE`)
  is sticky: `put`/`delete` cannot fail (S0 §4), so it fails the next `flush` and every later `commit_epoch`. Tests `memory/tests.rs`.
- `instances.rs` (+ `instances/`): `InstanceBudget` / `InstanceReservation`, the process-wide limit on open instances
  (`krishiv.state.maxInstancesPerWorker`); a query reserves all it needs before it opens one, else
  `KRISHIV_STATE_INSTANCE_LIMIT` (54000).
- `verify.rs`: `VerifyDepth` and `VerifyError`, what `StateBackend::verify` checks before a restore and why it refuses.
- `StateHandle::close` waits until the handle's background work has stopped; a drop closes without waiting.
- `slate/` (feature `slatedb`, default on; dependents take it off until a binary needs durable state):
  `SlateDbBackend` over SlateDB 0.18.1, WAL off (ADR 0019 update 2026-12-10). One instance per open handle at a new
  path `state/<op>/<name>/<start>-<end>/g<generation>-<uuid>` under the backend root (a clone into an existing clone's path returns
  it as it is, so a fixed path would let a replacement task read a dead attempt's flushed writes). Writes buffer in
  the handle; `flush` writes them into the instance; reads use the SlateDB snapshot of the last commit (the newest
  `READ_EPOCHS` = 4 epochs stay readable). `commit_epoch` = write, memtable flush, checkpoint `e<epoch>` with
  `CheckpointScope::All`, no expiry. `delete_range` = scan + point deletes (no range tombstone in 0.18.1), one call
  per key group. Restore = clone of the snapshot's checkpoint into a new instance, projected to the handle's key
  groups. A failed flush/commit (fenced, store error) breaks the handle. `handle_bytes.rs`: snapshot handle format 1
  (epoch, groups, checkpoint id, ancestry depth for S7's restart limit, instance path relative to the root, so a
  copied root restores; `SlateDbBackend::ancestry_depth`). Errors:
  `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` (open, restore, read; `UNEXPECTED_VERSION` for a newer format),
  `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT` (flush, commit). `SlateDbBackend::local` fsyncs. `retention.rs`: the sweep
  removes instances of older generations no retained snapshot names, children first; one a clone still pins (an
  unnamed checkpoint without expiry) loses its named checkpoints and gets a collector pass with the backend's own
  options (never a lower minimum age); one whose parent lies outside this root (a copied root) is never deleted. Fencing and durability
  tests: `slate/tests.rs`.
  `slate/store.rs`: `StateStore`, the object store a backend may write to (a directory always gets fsync; any other
  store must come from the store registry for a remote scheme). `slate/verify.rs` (+ `slate/verify/`): the read-only
  snapshot check (`VerifyError::Store`: unreadable object, other backend or newer format; anything else is damage).
  `slate/simulation.rs` (feature `test-store`): `with_simulation`, the clock on tokio's time and the random seed that
  make a krishiv-sim run repeat.
- Feature `test-store` (tests, benches and krishiv-sim only): `StateStore::for_tests` over any store, and the above.
- `benches/state_idle.rs`: memory, tasks and CPU of 200, 600 and 1,024 idle instances (sizes
  `krishiv.state.maxInstancesPerWorker`).
- `tests/conformance.rs`: the suite every backend passes (Memory and SlateDb): committed-only reads, restore and
  narrower restore, relocation (SlateDb), eviction with pre-1970 windows, failed epoch, bad snapshots, and a
  proptest against a `BTreeMap` model.

- `benches/state_soak.rs` (P4-E05-01 step B; support in `benches/support/`, tested by `tests/soak_support.rs`): hours-long
  open-loop q5/q8 soak of a backend, run by hand (`-- --out DIR`; no `--out` prints the flags).

## ADRs (in `../krishiv-internal/adr/`)
0019, 0015, 0026

## Test
`cargo nextest run -p krishiv-state --no-tests=pass` · `cargo clippy -p krishiv-state --all-targets -- -D warnings`
