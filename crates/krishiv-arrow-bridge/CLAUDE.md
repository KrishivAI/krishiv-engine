# krishiv-arrow-bridge

**Layer:** L1 (may depend only on crates in L1 or lower; `cargo xtask layering`).
**Temporary FFI crate** (ADR 0029 updates 2026-11-13 and 2026-12-22; `design/P3-lakehouse.md` §5.2,
`design/lance.md` §2).

## Purpose
Moves Arrow values between the workspace's Arrow major (60) and the majors two libraries are built on, over the Arrow
C Data Interface, without copying buffers (one that is not aligned for its type is copied):
- **58 to 60, iceberg-rust.** Only values it returns as Arrow cross: its schema conversion (field metadata such as
  `PARQUET:field_id`, byte-identical) and the metadata tables (`inspect`). Its data batches never cross; Krishiv reads
  those files itself.
- **59 to 60 and 60 to 59, Lance.** Table data crosses, on reads and writes. Behind the feature `arrow-59` (off by
  default); only `krishiv-connectors-lance`, `krishiv-connectors-paimon` (also on Arrow 59) and
  `krishiv-format-vortex` (Vortex 0.93 is on Arrow 59; ADR 0088) may enable it and call these functions.

## Key files
- `src/lib.rs` the public surface (safe): `schema_58_to_60`, `record_batch_58_to_60`, `schema_59_to_60`,
  `record_batch_59_to_60`, `schema_60_to_59`, `record_batch_60_to_59`, the `arrow58` / `arrow59` re-exports. A batch
  crosses column by column, so each column frees its own buffers.
- `src/unsafe_move.rs` the crate's only `unsafe`, written once as a macro and expanded per pair (`from_58`, `from_59`,
  `to_59`): the C Data Interface move (`from_raw`) of schema and array, and the `from_ffi` import; compile-time
  size/alignment checks of both majors' FFI structs.
- `src/sorted.rs` (safe) puts back the map keys-sorted flag Arrow 58's and 59's exports drop (their field export
  replaces the flags the type export set): on the imported schema, and on the imported array data (relabelled,
  validated). Arrow 60's export keeps it, so 60 to 59 needs none.
- `tests/samples/mod.rs` the specification's structs and the round-trip cases as macros over an Arrow major;
  `tests/bridge.rs` the 58 pair, `tests/bridge_59.rs` the 59 pairs (layout, round trips, flags, no copy, and release
  after the last drop and after a refused batch).
- `benches/scan_batch_59.rs` what an 8192-row scan batch pays to cross, next to its validation alone.

## Invariants
- `unsafe` only in `src/unsafe_move.rs` (and two tests in `tests/bridge_59.rs`: one reads the exported structs, one builds an invalid array); each
  block has `// SAFETY:`; runs under Miri in CI (`ci.yml` miri job, all features). The `unsafe_sites` budget counts
  `src/`.
- Public functions are safe and return `KrishivError` (`INTERNAL_ERROR`) on a refused export or import; imported
  batches are fully validated (only a source array's last offset is trusted, to be readable, aligned, not negative and within the data: the import reads it first). Validating less needs measured numbers and an ADR update.
- Depends on `krishiv-common` and the Arrow majors only. The Arrow 58 and 59 crates are `deny.toml` `skip` entries
  scoped to their versions.
- The 58 functions are deleted once iceberg-rust is on the workspace's Arrow major (apache/iceberg-rust#3257), the 59
  ones once the pinned Lance release is; the crate goes with the last of them. An Arrow bump changes the crate names in
  `Cargo.toml` and the macros' arguments, not the cases.

## ADRs (in `../krishiv-internal/adr/`)
0029 (updates 2026-11-13 and 2026-12-22), 0014, 0028

## Test
`cargo nextest run -p krishiv-arrow-bridge --all-features` ·
`cargo +nightly-2026-08-12 miri test -p krishiv-arrow-bridge --all-features` ·
`cargo clippy -p krishiv-arrow-bridge --all-targets --all-features -- -D warnings`
