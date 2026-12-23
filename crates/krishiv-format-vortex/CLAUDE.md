# krishiv-format-vortex

**Layer:** L2 (beside `krishiv-io`; may depend only on crates in L2 or lower; `cargo xtask layering`).
**Real code since:** bundle V1 (0.4), the footer; V2.0, the reader (`VortexFormat`); V5, the writer.

## Purpose
The Vortex file format. `read_metadata` reads a file's footer through `krishiv_io::IoContext`; `VortexFormat` implements
`FileFormat` over it: schema, planning by natural split, and a sans-IO decoder with projection, row selections and the
row index; and a sans-IO encoder. Not there yet: filter pushdown, pruning, statistics, dictionary export
and the registration as `format("vortex")`. The scan's predicate and limit are applied by the engine above. Decisions: the V1 design note
`design/0.4-vortex-V1.md` and the ADR draft `adr/drafts/0000-vortex-format-dependency.md` in krishiv-internal.

## Layout
`lib.rs` module doc, re-exports · `session.rs` the shared footer session, and `scan_session` (a new session per decoder:
clones of a `VortexSession` share one registry, so a runtime handle set on a clone reaches every user of it) ·
`metadata.rs` `read_metadata`, `VortexMetadata` (footer, natural splits, encoded bytes per split, and two schemas:
`exported`, what Vortex exports, a decimal of precision 18 or less as `Decimal64`; and the engine's, where unsigned
integers widen and second and millisecond timestamps are microseconds, cast by the decoder, overflow an error) ·
`error.rs` `vortex_error`: an encoding the registry does not know is `KRISHIV_UNSUPPORTED_FEATURE` naming it, any other
Vortex error is corruption · `format.rs` `VortexFormat` (one unit per natural split, since
Vortex decodes the whole chunk a split overlaps; a file split owns the units whose midpoint it holds) · `reader.rs`
`VortexDecoder` (one scan per unit, a batch per step) · `read_at.rs` Vortex's read trait over `krishiv_io`'s
`PushReadAt` · `runtime.rs` the executor Vortex spawns on: tasks run only inside a decoder step or an encoder call (`Runner`) ·
`writer.rs` `VortexEncoder`: one chunk per `write`, run until nothing is left to run, no thread; `check_types` refuses a
column whose type would not come back from the file (VARIANT, intervals) · `contain.rs` a Vortex
panic on corrupt bytes becomes a typed error · `tests.rs`, `writer_tests.rs`, `reader_tests.rs`, `scan_tests.rs` (gate, held
bytes, damaged data) files written by Vortex at the pin.

## Rules
- **Everything is behind the crate's `vortex` feature, off by default** (owner 2026-12-17, option B): on Linux,
  `vortex-io` builds `custom-labels` (C++17 compiler + libclang), so default workspace builds, hooks and default CI jobs
  leave Vortex out. New modules carry `#[cfg(feature = "vortex")]`; a new Vortex dependency is optional and listed in
  the feature. CI's `vortex` job (ci.yml) builds, tests and documents the crate with it; nightly `--all-features` too.
- Vortex crates at one exact pin (`=0.97.0`), all the same version, `default-features = false`, from
  `[workspace.dependencies]`. Never the `vortex` facade or `vortex-datafusion`. A pin move is its own PR (note §2).
- No `vortex_*` type in a public signature (D13): Vortex breaks its API at nearly every release. Checked: `public-api.txt` is the snapshot, and the nightly `public-api` job fails on a diff or on any `vortex_` item in it; update the snapshot with `cargo +nightly-2026-08-12 public-api -ss -p krishiv-format-vortex --features vortex`.
- Every call into Vortex over a file's bytes runs inside `contain`, and the interrupted state is dropped (note §7).
- Vortex never gets a runtime of its own: never `with_tokio()`, and `vortex-io`'s `tokio` feature stays off (D5).
- Every byte goes through `IoContext` (D6); no `object_store` feature of any Vortex crate. `cargo xtask source-guard`
  refuses `with_tokio`, `vortex_io::object_store`, `disable_editions` and `allow_unknown` in files that name Vortex.
- Files are written at one frozen edition (`session.rs` `WRITTEN_EDITION`, D4). Changing it changes the on-disk format: an ADR update.
- `#![forbid(unsafe_code)]`.

## Testing
`cargo nextest run -p krishiv-format-vortex --features vortex` (needs g++ and libclang, `cargo xtask doctor`). Tests write their files with Vortex itself at the pinned edition
(`core2026.08.3`) on Vortex's `CurrentThreadRuntime`.
Files Spark wrote: `tests/fixtures/vortex-spark-0.97.0/spark-{4.2.0,4.3.0}/` (one file per type and `spark.json`, from
`tests/scripts/gen_vortex_spark.py`), checked by `src/golden_tests.rs`. vortex-spark refuses intervals, TIME, VOID
and VARIANT.
`tests/conformance.rs` runs the testkit's `FileFormat` suite over `VortexFormat`; files that need blocks of a set
number of rows come from a writer of the tests. The suite asks for pruned units once `capabilities` declares `statistics`.
