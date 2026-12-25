# krishiv-connectors-hudi

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code since:** P4 (design `krishiv-internal/design/0.4-hudi-paimon.md`; ADR 0079).

## Purpose
Apache Hudi tables on our fork of `hudi-core` 0.7.0 (`KrishivAI/hudi-rs`, branch `krishiv/0.7.0`): the library reads the timeline,
the file groups and the log blocks; the engine reads the base files and merges the versions of a row.

Everything is behind the crate's feature `library`. crates.io has upstream's `hudi-core` and not our fork's API, so the crate is
empty there; `krishiv-session/hudi` turns the feature on for builds in this repository.

## Layout
- `src/options.rs` `HudiReadOptions`, `HudiQuery`: Hudi's option names. An unknown `hoodie.` option is refused.
- `src/store.rs` `IoStore`: the library's object store over `IoContext`, read only, confined to the table's folder.
- `src/table.rs` `HudiTable`: a table at one instant, its file slices, and the choice per table: `settled_scan` (base files only, the
  engine's `FileScan`), `merge_on_read` (two scans under `KeyedMerge`), or whole slices read by the library.
- `src/scan.rs` `SliceScan`: a slice's log records, oldest first, then its base rows, with the `Hidden` columns `KeyedMerge` needs.
- `src/partitions.rs` `told`: the partition columns whose values the partition path gives.
- `src/error.rs`: the library's errors as ours.
- Tests: `crates/krishiv-session/tests/hudi_tables.rs` over `tests/fixtures/hudi-1.2.1/`.

## Rules
- A slice merges by record position or by record key, never both: one log block without usable positions means by key.
- The library is always told `hoodie.merge.use.record.positions=true`, Spark's default and not the library's.
- What there is no merge rule for (`LogRows::refusal`, a custom merger) goes through the library and passes `KeyedMerge` as rows with
  keys of their own. Never guess a rule.
- The library's merge cannot spill: its on-disk map is RocksDB, which ADR 0019 bans.
- A filter pushed below the merge reads told partition columns only. Any other could drop the newest version and bring an old one back.
- A NULL ordering value is 0 for `INT` alone (Spark fails for the other types, and so does `KeyedMerge`).
- No type of the library in the API other crates use.
- Changing the fork: commit on its branch, push, move `rev` in the root `Cargo.toml`.

## Refused by name
Table version 5 and older, metadata-only bootstrap, schema-on-read renames, base files that are not Parquet, dropped partition columns.
