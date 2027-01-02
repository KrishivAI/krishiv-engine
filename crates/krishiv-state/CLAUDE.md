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
- `backend.rs`: `StateBackend` (`open(ns, generation, groups, slots: &StateSlots, from: Option<Restore>)`, the only
  restore path (`Restore` = the checkpoint's epoch and the snapshots it names; `None` for a new query);
  one handle holds every state of an operator over its key groups, told apart by their slots; `slots`
  names the live ones and the retired ones, whose rows the first commit after the open deletes (a range per key group
  and slot, made as it is deleted, never buffered);
  several snapshots = a rescale: disjoint, together covering `groups`, each at or below the checkpoint's epoch (one of an
  idle range is older), checked by `snapshot::check_sources`;
  `verify_all(snapshots, depth)`: `verify` for a whole checkpoint, files shared by its snapshots read once;
  `seal(epoch, snapshots)`: the one durable step of a checkpoint for all handles, the default returns its input;
  `sweep(generation, retained)` -> `SweepReport`) and `StateHandle` (sorted
  `multi_get` / `scan_range` of committed epochs, buffered `put`/`delete`/`delete_range`, `flush`, `commit_epoch` ->
  `StateSnapshot`, `release(through)`: drops its own snapshots of departed epochs, in the background for
  SlateDB, never fails) (S0 §4).
  Idle epochs: a `commit_epoch` with no write since the last one stores nothing and returns the last snapshot this handle
  stored, under that snapshot's own epoch; the first commit after an open always stores one. A put or delete is a write, a
  `delete_range` that found no key is not. So `release(through)` keeps the newest snapshot at or below `through + 1`: a
  later checkpoint may still name it. The readable epochs are the last four committed, idle or not.
- `key.rs`: `KeyRef`, `StateSlot` and the key layout `(key_group u16 BE, slot u16 BE, key)`, window-first
  `(key_group, slot, window_end_us, key)`; the operator writes the slot when it encodes a key;
  signed parts order-preserving (`ordered_i64`: BE, sign bit flipped). `MAX_KEY_BYTES` = 65,535 for the whole encoded
  key (SlateDB stores key lengths as u16 and panics at flush past it); a handle refuses a longer key with
  `KRISHIV_STATE_KEY_TOO_LARGE` (54000) before any backend sees it.
- `schema_id.rs`: the u16 id of the value schema, directly before the schema-bound bytes of a value; an id the
  manifest does not list is damage.
- `memory.rs`: `MemoryBackend` (S1 tests, krishiv-sim): versioned entries per epoch in process memory; handle bytes
  (format 1) = epoch + key-group range; restore drops the range's versions after the snapshot epoch, opening empty
  forgets the range; a refused write (outside the handle's range or its live slots: internal error; over `MAX_KEY_BYTES`: `KRISHIV_STATE_KEY_TOO_LARGE`; a range's bounds are not stored and may be longer)
  is sticky: `put`/`delete` cannot fail (S0 §4), so it fails the next `flush` and every later `commit_epoch`. Tests `memory/tests.rs`.
- `instances.rs` (+ `instances/`): `InstanceBudget` / `InstanceReservation`, the process-wide limit on open instances
  (`krishiv.state.maxInstancesPerWorker`); a query reserves all it needs before it opens one, else
  `KRISHIV_STATE_INSTANCE_LIMIT` (54000).
- `native/` (feature `native`, under construction, design `docs/own-store.md`): our own store, shared by all handles of a
  query. `types.rs`: what the commit side and the file side pass each other (`Stamp`, `Cut`, `Fragment`, `FileEntry`,
  `Version`, `MergeJob`, the trait `DataFiles`); `files.rs`: `StateFiles`, every call on the checkpoint's storage, and
  `StoreError`; `plain.rs`: `PlainFiles`, those calls over a `StateStore`;
  `retry.rs`: repeats failed reads everywhere, and creates only on an object service.
  The file side: `data.rs` `Data`, the `DataFiles` over real files; `file.rs` (+ `file/`): one data file, its writer,
  reader, blocks, filter and index; `output.rs`: rows to files of a limited size, those of a commit or spill in even
  pieces, two at once per store, whose blocks go into the cache as far as the pool and a quarter of the cache per file
  allow (of the files of merges only the index and the filters); `read.rs` `Reader`: point reads and the
  requests, joined and at most 16 at once (`read/flight.rs`: the requests that are out, which all readers of the same
  part share; `read/counts.rs`: with `test-store`, what the reads came to, `NativeBackend::read_counts`); `rows.rs` `SortedRows`: the newest rows of many files in key order, for scans
  and merges; `narrow.rs`: the same file by file and batch by batch, once the pool refuses memory; `budget.rs` `Budget`: the
  two reserves a store holds (16 MiB for one narrow batch, 32 MiB for one merge) and what reads ask for beyond them;
  `merge.rs`: whether a merge may go in, and the merge, which without memory moves its inputs a level up unread or, if they
  must be rewritten, goes on in `merge/spans.rs`, span by span of the keys within the store's own reserve
  (`Seen`: which stretches of the cut files a span can skip, and where it may end);
  `merge/pick.rs`: which runs to merge (a run = the files of one stamp whose valid parts meet; a job takes whole runs) and
  whether a seal must wait (`behind`); `merge/join.rs`: files with only cuts, in jobs of their own; `merge/windowed.rs`: the
  slots with windows, learnt from their cuts, whose rows get files of their own that wait 64 epochs for a merge. A row over
  1 MiB is copied in pieces, and a file too large for the reserve is uploaded in parts of 8 MiB. `merge/tests/limits.rs`: the
  limits of the design (`KRISHIV_STATE_FULL=1` for the full sizes); `cuts.rs`: which
  rows the range deletes hide; `cache.rs`: parsed blocks, given back when the pool asks. A file never knows its epoch, so
  the cuts of a file are cached without it. Its footer holds its own name and a sum of the checksums of all its parts: a file in the
  place of another is damage. `verify.rs`: the check of all files before a start, and `Pins`, the files in
  use, which nobody may delete. `model.rs`: all of it against a `BTreeMap`, with late merges and rescales.
  The commit side: `open.rs` `NativeBackend`; `shared.rs` `Shared`, the one store of a query and process: its handles, their
  waiting epochs, the version of the last seal, and when a new store must take its place; `buffer.rs`: the rows of open and
  waiting epochs; `spill.rs`: the largest buffer to files once the budget is half used, the range deletes of spills only once they fill it; `handle.rs`: snapshot handle bytes, provisional
  or sealed; `seal.rs`: one epoch of all handles to data files and one manifest (a failed or cancelled seal breaks the
  store); `manifest.rs`: its format; `version.rs`: which cuts and files a version still needs; `compact.rs`: when merges
  run, and how the next seal takes their result; `restore.rs`: exact restart, rescale, also in the process that still has
  the store open; `release.rs`: deletes manifests and files that no retained epoch needs; `sweep.rs`: what dead stores left.
  Only a seal changes the version, and only a merge drops a file that holds cuts.
- `store.rs`: `StateStore`, the object store a durable backend may write to (a directory always gets fsync; any other
  store must come from the store registry for a remote scheme).
- `cache.rs`: `StateCache`, the block cache one engine runtime makes and every query's backend shares
  (`SlateDbBackend::with_cache`); `claim()` per query: the first reserves the whole size from the runtime's pool (at most
  a quarter of its limit), the last gives it back and empties the cache, which
  with a pool then keeps nothing until the next claim (databases may still be closing). `stats()` counts hits and misses.
- `verify.rs`: `VerifyDepth` and `VerifyError`, what `StateBackend::verify` checks before a restore and why it refuses.
- `StateHandle::close` waits until the handle's background work has stopped; a drop closes without waiting.
- `slate/` (feature `slatedb`, default on; dependents take it off until a binary needs durable state):
  `SlateDbBackend` over SlateDB 0.18.1, WAL off (ADR 0019 update 2026-12-10). One instance per open handle at a new
  path `state/<op>/<start>-<end>/g<generation>-<uuid>` under the backend root (a clone into an existing clone's path returns
  it as it is, so a fixed path would let a replacement task read a dead attempt's flushed writes). Writes buffer in
  the handle; `flush` writes them into the instance; reads use the SlateDB snapshot of the last commit (the newest
  `READ_EPOCHS` = 4 epochs stay readable). An instance holds at most
  `SlateDbOptions::max_unflushed_bytes` of unflushed (encoded) writes (default and minimum 8 MiB, two L0 files) and one
  row per 256 bytes of it (32 Ki rows by default; a tombstone takes far more in the memtable than its encoded bytes),
  L0 files 4 MiB; its compactions write files of 8 MiB (one `put` each; an open one
  holds its key hashes and index in memory), read ahead at most 32 MiB and, through
  `compaction_store.rs` (the compactor's own store), read no further while more than 16 MiB of output is being uploaded. `commit_epoch` = write, then one
  checkpoint `e<epoch>` with `CheckpointScope::All`, no expiry. `delete_range` = scan + point deletes (no range tombstone in 0.18.1), one call
  per key group; `pending.rs` holds the ranges whose rows are not all deleted: a commit deletes about
  `range_deletes_per_commit` rows (4,096; doubled while some are left), 16 ranges at a time, reads and restores hide the
  rest, a put into a pending range finishes it first, and an epoch with some left is not idle. Scans fill the block
  cache. `multi_get` takes its keys in any order: it reads each different key once, in key order, 64 at a time
  (`GET_CONCURRENCY`, reasoned and not measured). Up to 64 L0 files (`L0_MAX_SSTS`) before a commit waits for the compactor, which polls every 500 ms. Restore = one clone over the checkpoints of every snapshot that owns some of the handle's key
  groups into a new instance, each projected to its part (the ancestry depth is the deepest source's plus one). A failed flush/commit (fenced, store error) breaks the handle. `handle_bytes.rs`: the format versions this build
  reads (`reads_format`, the one check of open, verify and sweep; one outside the range is the version error, never damage) and snapshot handle format 1
  (epoch, groups, checkpoint id, pending ranges (at most 16 KiB), ancestry depth for S7's restart limit, instance path relative to the root, so a
  copied root restores; `SlateDbBackend::ancestry_depth`). `with_instance_ids` replaces the random uuid
  (deterministic simulation); an id must never repeat under one root. Errors:
  `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` (open, restore, read; `UNEXPECTED_VERSION` for a newer format),
  `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT` (flush, commit). `SlateDbBackend::local` fsyncs. `retention.rs`: the sweep
  removes instances of older generations no retained snapshot names, children first; one a clone still pins (an
  unnamed checkpoint without expiry) loses its named checkpoints and gets a collector pass with the backend's own
  options (never a lower minimum age); one whose parent lies outside this root (a copied root) is never deleted. Fencing and durability
  tests: `slate/tests.rs`.
  `confined.rs`: the adapter around every store of the SlateDB backend. It refuses each name outside `<root>/state` before
  the store sees it (a clone's manifest and a snapshot name files), can put an anchored store's directory in front of
  every name (`StateStore::anchored`), and logs "no storage space left ..." at most once a minute while writes fail on a
  full disk, because SlateDB repeats them without an error.
  `slate/local_store.rs`: in a directory opened by name a
  refused access fails at once (`confined.rs` does it for an anchored store); SlateDB repeats every other failed
  operation without end. `slate/verify.rs` (+ `slate/verify/`): the read-only
  snapshot check (`VerifyError::Store`: unreadable object, other backend or newer format; anything else is damage).
  `slate/versions.rs`: the version fields of SlateDB's own files, asked before a file it refuses is called damaged;
  the lists are kept by hand, a test compares them with what SlateDB writes. `slate/clone_check.rs`: a new clone must
  name exactly the files, order, ranges and pins that its sources give it. `slate/needed.rs`: which files of which
  instances the retained snapshots need, for the sweep.
  `slate/simulation.rs` (feature `test-slatedb`): `with_simulation`, the clock on tokio's time and the random seed that
  make a krishiv-sim run repeat.
- Test features (tests, benches and krishiv-sim only), one per backend: `test-store` is `StateStore::for_tests` over any
  store and turns no backend on; `test-slatedb` adds the above. The conformance and wide-key suites run `Memory` alone
  without `slatedb` (`--no-default-features`).
  The power-loss tests (`tests/restarts.rs`, Linux) need `--features test-slatedb`; a run together with krishiv-sim, as
  in CI, turns it on.
- `benches/state_idle.rs`: memory, tasks and CPU of 200, 600 and 1,024 idle instances (sizes
  `krishiv.state.maxInstancesPerWorker`).
- `benches/state_join.rs`: a join's three states in one instance next to one instance each: `multi_get` and commit
  latency, objects and bytes written.
- `wide/` (0.4 S8, design `design/0.4-S8-wide-hot-keys.md` in krishiv-internal): state for wide keys that never
  holds one key's rows in memory. `encode.rs` key layout: header `(kg)(slot)(key escaped)0x00`, row
  `(kg)(slot)(key)0x01(sort cut at 256)(seq u64 BE)`, matched marker = row key + `0x01`. `header.rs` header format v1
  (rows, bytes, `next_seq` from 1, earliest expiry, inline rows or not; `UNEXPECTED_VERSION` for a newer one) and the
  row value. `overlay.rs` reads that see the epoch's own writes (an `EpochOnly` barrier commits nothing); it holds
  them until `committed()`, which the owner of the handle calls once the handle's commit is done, and a scan jumps over the ranges the epoch deleted. With an `OverlaySpill`, `spill()` moves
  them to a sorted run on local disk (`runs.rs`: 64 KiB frames in krishiv-memory spill files, one frame per run in
  memory, merged from 16 runs on; a range delete hides rows of older runs through `ranges.rs`), reads merge memory,
  runs and committed rows, and `committed()` deletes the runs. No wide state owns a handle: each call takes it. A failed spill keeps the writes in memory. The caller
  supplies the blocking-work runner and the reservations. `state.rs` `WideKeyState`:
  `append`, `upsert`, `get`, `delete`, `set_matched`, chunked `rows` by byte budget and cursor, `evict_below` (counts the range in chunks, then one `delete_range`;
  the header's expiry becomes that of the first remaining row that has one, so expiries, where present, must not
  decrease with `sort`),
  `clear`, `barrier` (rows move inline under
  `back_inline_bytes`, out at `inline_bytes` inside the epoch; an empty key's header is deleted; wide- and hot-key
  report). `evict_below` and `barrier` do every read before their first change, so a failed read changes nothing;
  `memory_bytes` counts the epoch's writes and the loaded headers with their inline rows. `expiry.rs` `ExpiryIndex` (idle keys, per-entry TTL; `take_expired` removes what it returns, one range
  delete per key group). `topk.rs` SpaceSaving, k = 32. Tests
  `tests/wide.rs` (model proptest over both backends, hysteresis, the v1 fixture `tests/fixtures/wide-header-v1.hex`
  with `KRISHIV_BLESS=1` to rewrite it, pinned key bytes, bounded memory) and `tests/wide/spill.rs`
  (one epoch over its budget, merges of many runs, failed spills; `KRISHIV_WIDE_KEY_MB=2048` for the full size).
- `tests/read_order.rs`: a `multi_get` finds every row in any order of its keys, over every backend.
- `tests/slots.rs`: equal keys in two slots stay apart in reads, scans and range deletes, over both backends.
- `tests/conformance.rs`: the suite every backend passes (Memory and SlateDb): committed-only reads, restore and
  narrower restore, rescale (up, down, repeated, from an older epoch, empty; misfit snapshots refused), relocation (SlateDb), eviction with pre-1970 windows, failed epoch, bad snapshots, and a
  proptest against a `BTreeMap` model.

- `benches/state_soak.rs` (P4-E05-01 step B; support in `benches/support/`, tested by `tests/soak_support.rs`):
  hours-long open-loop q5/q8 soak of a backend, run by hand (`-- --out DIR`; no `--out` prints the flags). The clock
  starts when every instance is open; `epochs.csv` has the phase times of each epoch's slowest instance.
- `benches/state_recovery.rs`: kills and reopens a backend at a large state (`-- --out DIR --gb GB --backend slatedb|native`),
  times process start to the first commit and compares every row; `--read-secs` also times `multi_get` at a fixed rate. Backend only, so a lower bound of a query's recovery.

## ADRs (in `../krishiv-internal/adr/`)
0019, 0015, 0026

## Test
`cargo nextest run -p krishiv-state --no-tests=pass` · `cargo clippy -p krishiv-state --all-targets -- -D warnings`
