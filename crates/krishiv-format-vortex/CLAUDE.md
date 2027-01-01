# krishiv-format-vortex

**Layer:** L2 (beside `krishiv-io`; may depend only on crates in L2 or lower; `cargo xtask layering`).
**Real code since:** bundle V1 (0.4), the footer; V2.0, the reader (`VortexFormat`); V5, the writer.

## Purpose
The Vortex file format. `read_metadata` reads a file's footer through `krishiv_io::IoContext`; `VortexFormat` implements
`FileFormat` over it: schema, planning by natural split, and a sans-IO decoder with projection, row selections and the
row index; and a sans-IO encoder. `krishiv-session` registers it as `format("vortex")` with its own `vortex` feature
(`src/vortex.rs` there). Not there yet: filter pushdown, pruning, statistics and dictionary export. The scan's predicate and limit are applied by the engine above. Decisions: the V1 design note
`design/0.4-vortex-V1.md` and ADR 0088 in krishiv-internal.

## Layout
`lib.rs` module doc, re-exports · `session.rs` the shared footer session, and `scan_session` (a new session per decoder:
clones of a `VortexSession` share one registry, so a runtime handle set on a clone reaches every user of it) ·
`uuid.rs` the `vortex.uuid` type, registered so that a file with a UUID column opens and its other columns read ·
`metadata.rs` `read_metadata`, `VortexMetadata` (footer, natural splits, encoded bytes per split, and two schemas:
`exported`, what Vortex exports, a decimal of precision 18 or less as `Decimal64`; and the engine's, where every
timestamp is in microseconds, nanoseconds rounded down, cast by the decoder, overflow an error; `check_readable` refuses
the types vortex-spark cannot read, at inference and when a scan asks for the column) ·
`declared.rs` `check_declared`: which declared types a stored type reads as (vortex-spark's rule, before the shared mapper's) ·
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
- Vortex crates at one exact pin (`=0.93.0`), all the same version, `default-features = false`, from
  `[workspace.dependencies]`. The pin is 0.93 because later releases need a `pco` that Lance 15 refuses (owner
  2026-12-31; ADR 0088). 0.93 is on Arrow 59: every Arrow value to or from Vortex crosses `krishiv-arrow-bridge`
  (feature `arrow-59`), and no Arrow 59 type appears in a public signature.
  Never the `vortex` facade or `vortex-datafusion`. A pin move is its own PR (note §2).
- No `vortex_*` type in a public signature (D13): Vortex breaks its API at nearly every release. Checked: `public-api.txt` is the snapshot, and the nightly `public-api` job fails on a diff or on any `vortex_` item in it; update the snapshot with `cargo +nightly-2026-08-12 public-api -ss -p krishiv-format-vortex --features vortex`.
- Every call into Vortex over a file's bytes runs inside `contain`, and the interrupted state is dropped (note §7).
- Vortex never gets a runtime of its own: never `with_tokio()`, and `vortex-io`'s `tokio` feature stays off (D5).
- Every byte goes through `IoContext` (D6); no `object_store` feature of any Vortex crate. `cargo xtask source-guard`
  refuses `with_tokio`, `vortex_io::object_store`, `disable_editions` and `allow_unknown` in files that name Vortex.
- Files are written at one frozen edition (`session.rs` `WRITTEN_EDITION`, D4). Changing it changes the on-disk format: an ADR update.
- `#![forbid(unsafe_code)]`.

## Testing
`cargo nextest run -p krishiv-format-vortex --features vortex` (needs g++ and libclang, `cargo xtask doctor`). Tests write their files with Vortex itself at the pinned edition
(`core2026.08.2`) on Vortex's `CurrentThreadRuntime`.
One read fixture per edition we ever wrote: `tests/fixtures/vortex-krishiv/` (`core2026.08.3` written by the 0.97
build, `core2026.08.2`), checked by `src/edition_tests.rs`. Never regenerate an old edition's files.
Files Spark wrote: `tests/fixtures/vortex-spark-0.97.0/spark-{4.2.0,4.3.0}/` (one file per type and `spark.json`, from
`tests/scripts/gen_vortex_spark.py`), checked by `src/golden_tests.rs`. vortex-spark refuses intervals, TIME, VOID
and VARIANT.
Files DuckDB wrote: `tests/fixtures/vortex-duckdb-2.0.1/` with Spark's answers beside them (`spark-*.json`), from
`tests/scripts/gen_vortex_duckdb.py`; checked by `src/golden_tests.rs` and the session test.
What a session does with `vortex` (save modes, partitions, tables, schema merging, errors) is `session.json` beside
them, from `tests/scripts/gen_vortex_spark_session.py`, checked by `krishiv-session/tests/vortex_goldens.rs`. vortex-spark
merges the files' schemas unless `vortex.mergeSchema` is false, by exact name and only for equal types
(`krishiv-exec/src/files/inference.rs`).
`vortex.write.compact` (Zstd and Pco: `vortex-file`'s `zstd` feature) has its own `compact.json` and a file Spark wrote,
from `gen_vortex_spark_compact.py`, checked by the same session test. What each stored type reads as when another is declared:
`declared.json`, from `gen_vortex_spark_declared.py`, same session test.
`tests/conformance.rs` runs the testkit's `FileFormat` suite over `VortexFormat`; files that need blocks of a set
number of rows come from a writer of the tests. The suite asks for pruned units once `capabilities` declares `statistics`.
