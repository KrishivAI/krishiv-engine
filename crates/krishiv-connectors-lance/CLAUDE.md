# krishiv-connectors-lance

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code arrives:** P4 (design `krishiv-internal/design/lance.md`; ADR 0028 and 0029 updates of 2026-12-22).

## Purpose
Lance tables on Lance's storage crates (`lance-table-runtime` and below), without `lance`, `lance-index` or DataFusion.

## Layout
- `src/store.rs` `IoStore`: Lance's `object_store::ObjectStore` over the query's `IoContext` (pacing, retries, block
  cache, counters). Real file sizes only: one HEAD per file, then remembered.
- `src/places.rs` `Places`: asked before every request. A path is served when it is in the table's folder or the
  session's `ElsewhereCheck` allows it: a manifest can name any folder, and the local store limits only listings.
- `src/upload.rs` `OrderedUpload`: Lance's multipart upload over `krishiv_io::Upload`; parts are written in order.
- `src/provider.rs` `LanceSession` (one per query) over `StoreProvider`: every scheme Lance may open maps to our stores.
  `LanceCaches` is shared by queries of all principals: the cache prefix names the principal.
- `src/table.rs` `LanceTable`: a table at one pinned version, its options (`version`, `tag`, `branch`) and scan units.
- `src/scan.rs` `LanceScan`, `LanceSource`: the pushed columns and the drivers' reads.
- `src/matching.rs` `FilterFirst`: reads a filter's columns first, then only the rows that may match, when that reads
  less (estimated from column widths and the share of rows kept so far). A superset: the `Filter` above stays.
- `src/blobs.rs` `rows_within`: cuts a batch of blob descriptions so that at most 64 MiB of blobs load at once.
- `src/types.rs`: Lance's Arrow types as the engine's; `src/extension.rs`: JSON and WKB columns, both ways; `src/jsonb.rs`: the JSONB bytes.
- `src/index.rs`: `SHOW INDEXES`, `DROP INDEX` and `OPTIMIZE INDEX` from the manifest's index entries; `src/index/spec.rs`
  `IndexSpec`: the checks of `CREATE INDEX` (method, column, options). No index files are built: Lance's builder
  (`lance-index`) needs DataFusion, so `CREATE INDEX`, and `OPTIMIZE INDEX` with fragments to add, are refused.
- `src/index/choose.rs` `choose`: which index answers a search on a column, and which fragments it leaves uncovered.
  Nothing calls it yet.
- `src/error.rs`: Lance's errors as ours.
- `src/tests/scans.rs`: the engine reads what Lance wrote.
- `src/tests/scans/writes/row_level/object_stores.rs` (feature `cloud`): the same on S3, GCS and Azure; the round trips
  need an emulator (`tests/scripts/object_store_emulators.sh`), the refusals do not.
- `src/tests.rs` (in the crate, because it needs the Lance session inside `LanceSession`) Lance writes and reads a table through the provider; schemes and folders we refuse stay refused.

## Rules
- No Lance or Arrow 59 type in the API other crates use. Batches cross only through `krishiv-arrow-bridge`.
- Never Lance's own providers: its local one reads files past the I/O scheduler and the allowed folders.
- Every write sets `WriteParams::session`. `InsertBuilder::with_default_session` is not enough: for a table given by URL
  Lance then writes the files with its own stores and only commits through ours.
- Memory: a driver holds one `krishiv_io::ScanShare`: the unit's read-ahead (its bytes, at most 64 MiB) plus the last
  Arrow 59 batch's `get_array_memory_size`, both until the unit ends. Blobs of file format 2.2 are
  charged before they load, from their descriptions. Never measure after the crossing: an imported
  slice hides the page it keeps alive.
- A unit is read whole by one driver, in order, and its batches carry its index (`Batch::with_split`): `TABLESAMPLE`
  needs both.
- Lance retries each read three times on top of our retries (fixed in its code); we set its outer retries to 0.
