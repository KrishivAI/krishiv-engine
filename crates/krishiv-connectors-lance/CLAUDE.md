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
- `src/tests.rs` (in the crate, because it needs the Lance session inside `LanceSession`) Lance writes and reads a table through the provider; schemes and folders we refuse stay refused.

## Rules
- No Lance or Arrow 59 type in the API other crates use. Batches cross only through `krishiv-arrow-bridge`.
- Never Lance's own providers: its local one reads files past the I/O scheduler and the allowed folders.
- Every write sets `WriteParams::session`. `InsertBuilder::with_default_session` is not enough: for a table given by URL
  Lance then writes the files with its own stores and only commits through ours.
- Memory (settled for the read PR): a stream reserves its decoded batch through the query's `ScanGate`, as
  `krishiv_io::ScanStream` does: an estimate before the read, then the Arrow 59 batch's `get_array_memory_size`, held
  until the next batch is asked for. Never measure after the crossing: an imported slice hides the page it keeps alive.
- Lance retries each read three times on top of our retries (fixed in its code); we set its outer retries to 0.
