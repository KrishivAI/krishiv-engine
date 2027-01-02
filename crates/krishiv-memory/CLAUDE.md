# krishiv-memory

**Layer:** L1 (may depend only on crates in L1 or lower; `cargo xtask layering`).  
**Real code arrives:** P1 (E-experiments) then P2; hard subsystem: Opus.

## Purpose
Memory management: pools, reservations, the memory arbitrator and spill accounting, and spill files (`src/spillfile/`: Arrow IPC + LZ4/ZSTD on local disk with a byte cap, ADR 0007).

## Key files
Paths are relative to this crate.
- `src/lib.rs` public surface: pools, reservations, release hook
- `src/release.rs` the release hook and its epochs: pressure epochs (a limited pool refused a grant; drivers release at batch boundaries) and idle epochs (`note_idle`, started by the executor's idle round; `release_if_idle_here` at a worker's park, `release_if_due_here` for either after a blocking closure; design `0.4-memory-query-end-release`)
- `src/pool.rs` memory pools (`MemoryPool::snapshot()`: the pools down to the live consumers as plain `PoolEntry` rows, for `system.memory`); `src/reservation.rs` reservation handles; `src/consumer.rs` memory consumers
- `src/resident.rs` resident-set guard: with a probe installed, cuts what the process holds above the reservations plus an allowance from the root's limit for ordinary grants; spill I/O, `Reservation::unguarded` growth and exhausted arbitration rounds are exempt. A sync `try_grow` whose refusal fails the query must use `.unguarded()`
- `src/cohort.rs` cohorts: members of one query sizing unspillable memory they free on their own (a nested loop's chunks, sorts' merge budgets, grace joins' partition loads and tables, the Delta writer's batch writes and ended-driver flushes in `delta-write`) together; a member waits while another is active instead of failing (`MemoryPool::cohort`, `Seat`, `SeatState`); a seat taken with `ConsumerHandle::join_cohort` is seen by arbitration: while it holds, another driver's round of the same query waits for that consumer (as for a spill write) before it fails or aborts, unless the member's driver waits in a round itself or either side has no driver
- `src/arbitrate.rs` memory arbitrator (a breaker's finalize in progress, `ConsumerHandle::finishing` (the hash join build making its tables), counts as about to become spillable: another driver's round that cannot spill enough waits for it, then asks for spills again, before it fails or aborts; it asks again after every such wait (a writer may have filled the room it freed with new rows; a victim that never began its spill is left out unless it has begun since, or the round waited for it or its driver) and when a consumer not asked yet offers memory; a round keeps no consumer, node or plan across a wait, since a dropped pool of an aborted query gives its grants back; `abortReleaseTimeout` starts again once, at the first abort of another query; a round reads its consumers and plans under `Shared::no_transfer`, which `MemoryPool::transfer` holds too, so bytes that move between two consumers are never seen at neither; it visits each consumer once and reads what it is marked as doing in one load (`consumer.rs` `Mark`: writing, holding, finishing, waiting, all counts in one word), so one that goes from a finalize to a spill write is never missed; abort victim: lowest `MemoryPool::child_with_priority` priority first, default 50, then the query furthest above its share; idle finished outputs, `Spillable::idle`, rank first in a round, and `MemoryPool::spill_idle` asks the requester's query's idle outputs before `SpillOwner::reserve` self-spills: study 30 M2); `src/limit.rs` memory-limit detection (cgroup and meminfo fixtures)
- `src/spill.rs` spill scopes and spill accounting
- `src/spillfile/format.rs` on-disk spill format; `src/spillfile/writer.rs` and `reader.rs` frame I/O (`SpillReader` in order, `SpillFrames` one frame by its offset)
- `src/spillfile/dir.rs` spill directory, advisory lock and crash reclaim; the byte cap, and `SpillScope::charge` / `DiskCharge` / `DiskUse` for files that count against it but are not spill files (shuffle, Python workers)
- `src/loom_model.rs` loom models; `src/sync.rs` loom/std primitive switch

## Extension points
- New memory consumer: take a `Reservation` from the pool and grow it with `try_grow`; do not allocate unaccounted.
- A caller with a cheaper fallback than the arbitrator's abort (the sort's intermediate merge: a smaller fan-in) grows with `Reservation::grow_without_abort` (ADR 0007 update, `reserve_without_abort`): it waits and arbitrates like `grow`, but a refusal comes back as `MemoryError::Exhausted` instead of aborting a query.
- On-disk spill format change: bump its version in `src/spillfile/format.rs` and keep reading the previous version (ADR 0029: version N reads N-1). Today only version 1 exists, so the reader accepts exactly it.

## Invariants
- Every operator allocation is accounted through reservations; pools are empty at query end (tested).
- Arbitration and OOM paths return typed errors or trigger spill; never panic.
- Concurrency primitives tested with loom (`src/loom_model.rs`; `src/sync.rs` swaps in loom's types).
- Arbitration is cooperative: never call into, lock or mutate another task's operator state; no sync lock across an await.
- `unsafe` allowed; every block has a `// SAFETY:` comment; runs under Miri in CI and nightly ASan/TSan (ADR 0029).
- Spill files (`spillfile`): a finished `.spill` is complete (temp file + rename; not durable by design (the drop-behind's writeback wait is for memory): scratch data, deleted at the
  next start after a crash); every frame is checksummed, so damage is `SpillError::Corrupt`, never wrong data; all names are
  generated, never user-supplied; files go on drop, a query's directory on drop or `SpillScope::cancel`; crashed sessions are
  reclaimed via a held advisory lock (not a pid); write/read scratch is accounted in the caller's `Reservation`, except the codec state and metadata builder a compressed write borrows (`spillfile/dir.rs` `ManagerInner::contexts`: one per write running plus an idle set of at most 16 MiB over all managers of the process, outside the pools; charging it failed spills at tight limits); a frame's memory (view copy and encoding scratch, measured before the copy is made by `compact::compacted_shape`, never by a bound) is one grant, made under the manager's frames lock with the write counted active in the same step (`ManagerInner::frame_grant`), so a writer holds all it needs or nothing and a refused writer always sees the holder; a write on a spill-scratch reservation refused it waits while another frame write of its manager holds memory and asks again at each frame end, for at most `krishiv.memory.spillWaitTimeout` (counted per manager, not per pool, so other queries' frames keep the count up); a frame write never waits while holding and a drop guard ends it, so the wait always ends and refused writers never wake each other (#1373); writers drop their written pages from the page cache as they go
  (`krishiv.spill.dropBehindBytes`, `spillfile/cache.rs` via `rustix` and one `libc::sync_file_range` block; advisory, failures are logged; a finished file's data writeback is waited for before its pages are dropped: `sync_file_range` (no journal commit) on ext4 and xfs, `fdatasync` on every other file system, since `sync_file_range` writes nothing on overlayfs, the shipped image's default spill place), so dirty spill pages never pile up in a cgroup.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0007, 0006, 0029

## Tests
`cargo nextest run -p krishiv-memory --no-tests=pass` · `cargo clippy -p krishiv-memory --all-targets -- -D warnings` ·
loom models: `RUSTFLAGS="--cfg loom" cargo test -p krishiv-memory --lib --release loom_model::` (use a separate target dir)
