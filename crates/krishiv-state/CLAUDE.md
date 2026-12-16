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
- `backend.rs`: `StateBackend` (`open(ns, groups, from)`, the only restore path) and `StateHandle` (sorted
  `multi_get` / `scan_range` of committed epochs, buffered `put`/`delete`/`delete_range`, `flush`, `commit_epoch` ->
  `StateSnapshot`) (S0 §4).
- `key.rs`: `KeyRef` and the key layout `(key_group u16 BE, key)`, window-first `(key_group, window_end_us, key)`;
  signed parts order-preserving (`ordered_i64`: BE, sign bit flipped). `MAX_KEY_BYTES` = 65,535 for the whole encoded
  key (SlateDB stores key lengths as u16 and panics at flush past it); a handle refuses a longer key with
  `KRISHIV_STATE_KEY_TOO_LARGE` (54000) before any backend sees it.
- `memory.rs`: `MemoryBackend` (S1 tests, krishiv-sim): versioned entries per epoch in process memory; handle bytes
  (format 1) = epoch + key-group range; restore drops the range's versions after the snapshot epoch, opening empty
  forgets the range; a refused write (outside the handle's range: internal error; over `MAX_KEY_BYTES`: `KRISHIV_STATE_KEY_TOO_LARGE`)
  is sticky: `put`/`delete` cannot fail (S0 §4), so it fails the next `flush` and every later `commit_epoch`. Tests `memory/tests.rs`.

## ADRs (in `../krishiv-internal/adr/`)
0019, 0015, 0026

## Test
`cargo nextest run -p krishiv-state --no-tests=pass` · `cargo clippy -p krishiv-state --all-targets -- -D warnings`
