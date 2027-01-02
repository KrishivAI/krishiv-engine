# krishiv-connectors-paimon

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Design:** `krishiv-internal/design/0.4-hudi-paimon.md` part P, option C (owner decision 23, 2026-12-25).

## Purpose
Apache Paimon tables: the `paimon` library (pinned KrishivAI fork) for catalogs, metadata, planning and commits; our own
readers, merge and writers for the rows. Our Parquet scan reads the splits that need no
merge; the library still reads and merges the others and writes the data files.

## Layout
- `src/reads.rs` `PaimonFormat`: the `TableFormat` a session registers for reads and writes by path (ADR 0087)
- `src/factory.rs` `PaimonFactory`: a declared `paimon` catalog over a warehouse folder; `tests/paimon_session.rs` runs both in a session
- `src/provider.rs` `PaimonFiles` (one per query): the library's `FileIOProvider`; splits paths as text, keeps one
  operator per store; `into_krishiv` turns a library error into ours
- `src/store.rs` `PaimonStore`: an OpenDAL service over the query's `IoContext`
- `src/places.rs` `Places`: asked before every request, as in `krishiv-connectors-lance`
- `src/table.rs` `PaimonTable`: a table by path at one pinned snapshot, its options (`scan.*` selectors, `branch`)
- `src/incremental.rs` `Between`: `incremental-between*`, the changes between two snapshots or tags; `diff` is ours
- `src/raw.rs` `RawScan`: the engine's own Parquet scan, by field id, for splits that need no merge
- `src/deletes.rs` `Deletes`: Paimon's deletion vectors (both versions)
- `src/target.rs` `WritablePaimonTable`, `src/sink.rs` `PaimonWrite`: append, overwrite of the table or of the
  partitions written; `src/stored.rs`: the query's rows in the table's types
- `src/scan.rs` the scan source: splits planned again with the pushed filters, drivers take them in turn
- `src/stream.rs` `PaimonStreamSource`: the streaming source; an offset is a snapshot and a count of its units, and an
  expired one is an error. Not in the session yet
- `src/zoned.rs`: refuses reads and compactions that would convert a column in the library's time zone, and writes
  while that zone is not the host's
- `src/predicate.rs`: pushed filters as the library's. May keep more rows, never fewer
- `src/catalog.rs` `PaimonWarehouse`: databases and tables of a warehouse folder, in the layout of Paimon's
  filesystem catalog; an empty folder counts as nothing, so our databases hold a marker file
- `src/types.rs`: Paimon's types as Spark's, batches in that schema. `src/error.rs`: the library's errors as ours
- `tests/fixtures/spark-4.1.db`: tables that paimon-spark 2.1.1 wrote on Spark 4.1.0; `src/tests/scans.rs` reads them
- `src/tests.rs` the library's file access over a store in memory and a local folder

## Rules
- No type of Paimon, OpenDAL or Arrow 59 in the API other crates use. Batches cross only through `krishiv-arrow-bridge`.
- Only this crate may use `opendal-core` and `anyhow` (the latter through it). None of OpenDAL's own services.
- The library's paths are plain text, never URL-encoded: `50%25` is a file name. Never pass one through `Url`.
- A folder made with `mkdirs` is remembered for the query only: an empty one is not on the store.
- Rename and copy are unsupported; the library renames only to fast-forward a branch.
