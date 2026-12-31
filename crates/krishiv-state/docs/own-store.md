# A shared state store for krishiv-state (design)

Status: design, no code yet. It proposes a second durable `StateBackend` beside SlateDB, called `native` below, so
that both can be measured on the same work. Both are built behind a setting and pass the same tests. The better one becomes
the default. The other stays for one release as a fallback for new queries and is then removed (section 10). Sizes are
in lane-days: one person or agent, tests and review included.

## 1. Summary

**The problem.** Today every stateful operator and key-group range has its own SlateDB instance. A query with 200
partitions has 200 to 800 of them. Each writes its own data file and its own manifest at every checkpoint, each
rewrites its manifest again to release an old checkpoint, and a closed window is read and then deleted row by row.
With 600 instances and a commit every second, commit and release grow until the query falls behind.

**The proposal.** All state handles of one query in one process write through one store object.

- One checkpoint writes a few shared data files and **one** manifest, whatever the number of handles.
- A handle's `commit_epoch` hands over its writes and does not wait for the other handles. A new call,
  `StateBackend::seal`, makes the epoch durable for all of them, just before the query's checkpoint is written.
- A closed window is one small record, a *cut*. No row is read, and a file with only closed windows is dropped whole.
- A release is a change in memory plus deletes in the background. It writes nothing and is outside the epoch.
- A restart reads one manifest, not one per handle.

**Why sharing must come first.** Every handle that writes its own objects makes the epoch wait for the slowest of
600 requests. A small calculation with the soak tool's delays (write p50 30 ms, p99 120 ms, log-normal, requests of all
handles in parallel, no CPU or disk time):

| One commit writes | p50 | p99 |
|---|---|---|
| 600 × (file, then manifest) | 255 ms | 456 ms |
| 600 × (file, then manifest twice), as today | 314 ms | 503 ms |
| 1 file, then 1 manifest | 66 ms | 181 ms |
| 4 files in parallel, then 1 manifest | 90 ms | 221 ms |

This is a lower bound for each layout, not a measurement of either store.

## 2. What stays as it is

- **Key and value layout.** Keys are `(key group u16, slot u16, user key)`, and in windowed states the user key starts
  with the ordered window end. Values are opaque bytes with their schema id inside. The store relies on the key-group and
  slot prefix and on byte order, and on nothing else.
- **Snapshots.** A `StateSnapshot` already names its backend, a format version, opaque handle bytes and a checksum. The
  store fits into it without a new field.
- **Rules of the crate:** no `unsafe`, no panics, format versions where N reads N−1 (ADR 0026), and no new dependency
  (`object_store`, `prost`, `lz4_flex`, `xxhash-rust` are in the workspace).

### Changes to the trait

| Change | Why | Cost |
|---|---|---|
| New `StateBackend::seal(epoch, Vec<StateSnapshot>) -> Vec<StateSnapshot>`, default: returns its input | The one durable step for all handles. SlateDB and memory keep the default | Coordinator: one awaited call between "all tasks acked" and "write the checkpoint". Conformance, crash test and soak: one line in each commit helper |
| `commit_epoch`: "resolves only when everything is durable" becomes "durable after `seal`" | See 3.1 | Text; SlateDB's behaviour is unchanged |
| Idle rule: "stores nothing and returns the last snapshot" may also be met by `seal` returning a newer snapshot with the same rows | One manifest covers all handles | Text |
| The highest readable format version is per backend, not one number | Two stores have two version counters | Small change in the start check |
| `SweepReport` counts files, not only instances | The unit here is a file | Two fields |

`release`, `sweep`, `verify`, `open` and all of `StateHandle` keep their signatures.

## 3. Sharing files and the manifest (question 1)

### 3.1 Why `commit_epoch` must not wait

A task forwards a barrier only after its stateful operator has committed. In a join followed by an aggregate, the
aggregate gets the barrier after the join's commit returned. If the join's commit waited until every handle of the query
had committed, neither could go on. So the shared wait cannot be inside `commit_epoch`. The alternative, one manifest per
operator with a wait among its partitions, avoids the deadlock but pays the store's delay once per operator in a chain. It
stays as the fallback if `seal` is rejected.

### 3.2 The steps of a checkpoint

1. During epoch *n* each handle buffers its own `put`, `delete` and `delete_range`. Nobody else sees them.
2. At the barrier, `commit_epoch(n)` turns the buffer into an immutable, sorted **fragment** marked `(handle, epoch n)`,
   gives it to the store, and returns a **provisional** snapshot. From now on this handle reads its own rows at *n* from
   the fragment. The next writes go into a new buffer and belong to *n+1*.
3. The store starts to write files as soon as it has 16 MiB of fragments of epoch *n*. A file holds fragments of one
   epoch only.
4. When all tasks have acked, the coordinator calls `seal(n, snapshots)`. The store writes what is left, waits for the
   files, and creates the manifest of epoch *n* once. It returns the snapshots, now naming that manifest.
5. The coordinator writes the query's checkpoint with those snapshots. Only this makes the epoch count.

`open` and `verify` refuse a provisional snapshot, so a caller that forgets `seal` fails at the first test.
`seal` fails if a snapshot in its list was not handed in, or if a handle handed in epoch *n* and is not in the list.
Seals run in order. At most two epochs wait; then `commit_epoch` waits for the older one.

### 3.3 Each task keeps its own epoch

ADR 0019 (update 2026-12-22) allows shared instances only if they keep the epoch rule. This is how:

| Rule | Here |
|---|---|
| One writer per process | The store object, one per query and generation |
| Writes of *n+1* stay out of epoch *n* | They are in another fragment, and a file or manifest never mixes epochs |
| Epoch *n* is created once and all tasks get it | `seal`; every returned snapshot names the same manifest |
| A failure breaks all | A failed upload or seal marks the store as broken. Every later call of every handle returns that error, and the query restarts from its last checkpoint |
| A bound on what waits for a slow sibling | One budget per query (3.4) |
| Tests | Two handles where one is an epoch ahead and has spilled, then a kill; rows compared with the memory backend, and a crash sweep with several handles |

An operator that forgets its staged writes after `commit_epoch` is still right: if the seal fails, the whole query
goes back to the last checkpoint.

### 3.4 Memory of waiting writes

One budget per query, `krishiv.state.native.writeBufferBytes`, default 256 MiB, reserved from the engine's pool when the
query starts. (SlateDB reserves 8 MiB for each instance: 4.7 GiB for 600.) When it is half full, the store writes the
largest open buffers out as *spill files* of their epoch. A later `seal` of that epoch takes them into the manifest. Until
then no manifest names them, so a crash leaves only garbage. When the budget is full, `flush` waits for uploads.

### 3.5 Idle epochs

If no handle wrote, `seal` writes nothing and returns the snapshots of the last manifest. If one handle wrote, the new
manifest covers all handles, so an idle one also moves on to it and never keeps an old manifest alive. The first seal
after an open always writes a manifest in the directory of the new generation.

## 4. Range deletes and closed windows (question 2)

A normal range tombstone does not fit our keys. The key group comes first, so closing one window touches one separate
range in each of 4,096 key groups and each slot. A **cut** describes all of them:

```text
cut { slot, groups [a, b), user key [from, to), epoch, part }
```

It deletes every row of the slot, in any of these key groups, whose user key lies in the range and which was written
before `(epoch, part)`. `part` counts spills inside an epoch; what `commit_epoch` hands over always has the last part.

- **Writing.** `delete_range` keeps its signature (one slot, one key group). It drops matching rows from the handle's own
  buffer and records a cut. The store joins cuts of neighbouring key groups if bounds, epoch and part are
  equal (with different parts, a joined cut could delete a row that another handle wrote after its own cut). All partitions close the
  same window at the same watermark, so thousands of calls become one record in the normal case and one per partition
  in the worst. A cut that starts at the start of the slot replaces the older cuts that it covers.
- **Reading.** Rows of older files are checked against the cuts of their slot, a comparison in memory, before any filter
  or block is read. Rows written after the cut are not affected, so a late row for a closed range stays right.
- **Dropping files.** Every file entry has, per slot, the smallest and largest first 8 bytes of the user key. If all slots of
  a file are cut completely, the next manifest leaves the file out. Nothing is read or rewritten. At one commit a second
  and 10-second windows, most files of a windowed state should end this way.
- **Forgetting cuts.** A cut leaves the manifest when no older file overlaps it.
- **Limit.** At most 4,096 cuts in a manifest. Above that, compaction first takes the files that keep cuts alive.
- **Idle rule.** A `delete_range` that overlaps no file and no fragment is not a write. The check uses the file entries only,
  so it may count a delete that hits no row. That costs one manifest and is never wrong.

Retired slots are cuts over all of their keys, written by the first seal.

## 5. Release, clean-up and fencing (question 3)

### 5.1 Names

```text
state/shared/g<generation>-<uuid>/f/<number>      data files
state/shared/g<generation>-<uuid>/m/<epoch>       manifests
```

Operator directories have numeric names, so `shared` cannot collide. The uuid is new for each open store. Numbers are
never used again. Every object is written with create-only semantics and never changed. All names inside a manifest or a
snapshot are relative to the checkpoint root, so a copied root restores from its new place.

### 5.2 Two writers

An old process may be paused and wake up after a new one has started. No clock and no lease is needed:

1. **It cannot damage files.** It writes only into its own directory.
2. **It cannot commit.** A state manifest counts only when the query's checkpoint names it. That checkpoint is created
   exclusively, as today, and the start check that the store really has exclusive create stays in place.
3. **It cannot delete what the new one needs.** A writer deletes only files that it wrote itself, and only if no manifest
   that a checkpoint after the released epoch *r* may name still lists them. The checkpoints up to *r* are already gone. The
   new process restored a checkpoint *c* that exists, so *c > r*, and the old writer keeps every file of *c*.
4. **A sweep cannot delete what a live writer needs.** It touches only older generations and runs only after the new
   generation has its first checkpoint; after that the old one can no longer commit. Files taken over from an older
   generation only ever leave the live set, so the checkpoints on file always name all that are still in use.

### 5.3 Late and unclear answers

| Case | Handling |
|---|---|
| A write times out and is tried again | Same name, same bytes. "Already exists" is followed by a read of length and checksum; equal means success, different is a hard error |
| A write lands after we gave up | It is in our directory and no manifest names it. The sweep of a later generation removes it |
| A manifest create has no clear answer | The same read-back. If it stays unclear, the seal fails and the query restarts from the last checkpoint |
| A delete lands late | Names are never used again, so it cannot hit a new file |
| A delete fails | It stays in a list in memory and is tried again; after a crash the sweep finds it |

### 5.4 Release and sweep

`release(through)` stores a number and returns. After the next seal, a background task drops the manifests that only
released checkpoints name (the newest at or before `through + 1` stays, as the trait asks), waits for readers that still
hold them in this process, and deletes its own files that no kept manifest names, up to 1,000 in one request where the object
store supports it. There are no clones, so no chain of parents and no limit on restart depth.

`sweep` runs as today: after the first checkpoint of a generation and every 10 minutes. It reads the manifests that the
retained checkpoints name (they are immutable, so each is read once), lists the older generations' directories and
deletes what is not named. If one retained checkpoint or manifest cannot be read, it deletes nothing.

Files taken over from an older generation are removed only by the sweep, never by a release. This keeps the rule simple
and also holds with several workers, where each has its own directory and manifest and two may share an old file after a
rescale.

### 5.5 A crash at every step

| Crash after | On file | The restart finds | Garbage, removed by the sweep |
|---|---|---|---|
| a spill or data file | files no manifest names | checkpoint *n−1* | those files |
| the manifest of *n* | manifest no checkpoint names | checkpoint *n−1* | manifest and its new files |
| the checkpoint of *n* | everything | checkpoint *n* | none |
| the old checkpoint's removal | its manifest and files | newest checkpoint | both |
| the manifest's delete | its files | newest checkpoint | files that only it named |
| some of the file deletes | the rest | newest checkpoint | the rest |
| a compaction output | file no manifest names | newest checkpoint | that file |

## 6. Formats (question 4)

**Data file**, version 1. Rows are sorted by key, and each key is in a file once.

```text
header   magic "KSF1", version u16, required features u32
blocks   about 16 KiB each: keys with shared prefixes removed, values, delete marks; LZ4 or plain; crc32c each
filter   Bloom filter parts, 10 bits a key, one part for about 64 KiB of rows; crc32c each
index    per block: first key, offset, length; per filter part: offset; crc32c
footer   fixed size: offsets, row counts, block kind, hash id, version, crc32c, magic
```

`block kind` leaves room for the columnar Arrow blocks of ADR 0019. Version 1 uses rows, because the trait passes opaque
bytes and columns would gain nothing there.

**Manifest**, version 1. A protobuf message inside an envelope (magic, version, required features, length, crc32c). It has
query, generation, uuid, epoch, next file number, the list of files and the cuts. A file entry has path, size, footer
checksum, `(epoch, part)`, level, first and last key, rows, the per-slot bounds, and the key groups it is valid for. Two
optional features have their fields from the start, so that they need no new version: a *base* manifest plus changes, for
large states, and very small epochs stored inside the manifest.

**Snapshot handle**: a version byte, the relative manifest path, its length and its crc32c. The key groups are in the
snapshot itself.

**Rules.**

- A reader accepts versions `MIN..=CURRENT`, and `MIN` is at most the previous release's version. A writer writes only
  `CURRENT`. An unknown version or required feature is a version error, never reported as damage.
- Version 1 is frozen before the first release candidate. A fixture written by that build is committed and read by every
  later build. Until then the version is 0, which no release reads.
- Old files are not rewritten at an upgrade. Compaction does it over time. Before `MIN` rises, `verify` can say whether a
  root still has older files.
- A wrong checksum is a hard error with the object's name. The start then uses the existing fall-back to an older checkpoint.

**Size.** An entry is about 250 bytes. 10 GB in 64 MiB files is about 160 entries plus the recent small files: under
100 KB a commit. A full manifest is fine to about 4,000 files (250 GB in a process). Beyond that the base-plus-changes
form is needed; until it exists, the store refuses to grow past the limit with a clear error.

## 7. Reads (question 5)

A handle is a view: its key groups, its fragments, and the current **version** (the file list of the newest sealed
manifest). Versions are immutable and shared. The last four stay in memory, which gives reads at an older epoch without
storing an epoch in each row.

- **Batched lookups.** Keys come sorted. Order: own fragments, cuts, file bounds, filter, index, block. Missing blocks of
  all keys are collected first; neighbours less than 128 KiB apart become one request; at most 16 requests run at once in
  the process. Newest file first, and a key stops at its first hit.
- **Scans.** A merge over the files that overlap the range, with read-ahead of two blocks a file. A file that is cut
  completely in the range is not opened.
- **Filters.** Bloom filters for lookups; key bounds and per-slot bounds for both. Values are opaque, so there is no filter
  on them.
- **Cache.** One per process, `krishiv.state.blockCacheBytes`, shared with SlateDB's setting. It is reserved from
  krishiv-memory and shrinks when the pool asks. Blocks, index parts and filter parts all count in it. New files put their
  blocks in on write, so fresh state is not read back.

**An honest limit.** 100 million rows of 100 bytes need about 125 MB of filters and 26 MB of index. They compete with
data for a 256 MiB cache, so lookups in 10 GB of cold state cost more than one request until filter parts are cached. An
earlier prototype of our own had slower scans over many small runs than SlateDB. Both are reasons to measure reads and not to
assume them.

## 8. Compaction (question 6)

- **Where.** In the process that owns the store, on background tasks, at most two at a time for all queries. A job is a
  function: input files and cuts in, output files out. Only the writer adds the result, **in the next seal**, so
  compaction writes no manifest. Moving jobs to other workers later changes only who runs the function.
- **What.** Files of single epochs are level 0. Eight of them make a run at level 1, eight runs one at level 2, and so on.
  A job takes only files that are neighbours in `(epoch, part)` order; otherwise an old row could end up above a newer one.
- **Windowed files (step B).** A slot counts as windowed once a cut from its start was seen. The writer puts windowed slots into
  their own files, so that a long-lived state does not keep them alive. Such a file waits up to 64 epochs before it is
  merged, because it will probably be dropped whole. The two kinds share no slot, so each has its own order of neighbours.
- **Correctness.** A merge applies the cuts that are newer than a row and at most as new as its newest input. Its output has the
  `(epoch, part)` of the newest input, so a cut that arrives during the merge still applies to it. Delete marks go when no
  older file overlaps.
- **Cost.** Each byte that lives long enough is written about once per level: 3 to 4 times at 10 GB. At 3.5 MB/s of new
  rows that is at most about 14 MB/s. Closed windows are mostly not rewritten.
- **Limits.** More than 32 level-0 files: compaction gets both slots and a metric shows it. More than 64, not counting files
  that wait to be dropped: `seal` waits. Buffers are reserved, 32 MiB a job. Output files are 64 MiB.
- **Failure.** A failed job is tried again with new file names. It never fails the query by itself; the limit above does.

## 9. Recovery and rescaling (question 7)

**Restart.** Read the checkpoint, read the manifests it names (one per worker of the old run, so one in a single process),
build the version, and give each handle its view. Nothing is copied or written before the first seal, and opening 600
handles costs no request per handle. Index and filter parts load on first use, so the first epoch pays for them. That is why
recovery is measured to the first committed epoch and not to "open".

**Rescale.** Files are not split by key group. A new handle takes the parts of all snapshots that cover its groups; the file
list is the union, with each entry limited to the key groups its snapshot owned. Within one process a new partition count is
only new views. Between workers, two may read the same old file, and each rewrites its own part at its next compaction.
Snapshots of different epochs are allowed, because their key groups do not overlap.

**Damage** in a shared file hits many partitions at once. A query already falls back as a whole, so the result is the same.

## 10. Both stores, and moving between them (question 8)

### 10.1 One choice per query

- `krishiv.state.store` = `slatedb` or `native`, read when the query first starts.
- The checkpoint records the store: every snapshot has its backend name. All must be equal; a mix is an error.
- A restart takes the store from the checkpoint. If the setting is not given, a new default in a later release therefore
  changes nothing for a running query. If it is given and differs, the start is refused before anything is opened or
  written: `KRISHIV_STATE_STORE_MISMATCH`, with both names, the checkpoint and the two ways out (remove the setting, or
  start again with a new checkpoint location). A build without the store refuses too, as it does today.
- Before the first checkpoint there is no state, so the setting still decides.
- The choice is made in one place (`QueryState::choose`), and operators do not know which store they use.

### 10.2 What moves over

Files do not: neither store reads the other's. Opening a SlateDB checkpoint with `native`, or the reverse, is the refusal
above. Nothing is converted silently.

**Converting a stopped query** is feasible but not part of this work. Both stores hold the same keys and values, so a tool
needs only the trait: open the last checkpoint with the old store, scan each operator and key-group range, `put` into the new
store, `seal`, and write a checkpoint with the same source positions, sink marks and epoch into a **new root**. The old root
stays untouched as the way back. The tool must take over the query's id and next generation, and compare row counts and a
checksum over all rows at the end. Cost: 3 lane-days, half of it tests. Its run time is one full scan and one full write.

### 10.3 Life of the store that is not chosen

"Release 1" is the first release with both stores, "release 2" the next minor release.

| | New query, no setting | New query, setting names the other store | Restart of a query on the other store |
|---|---|---|---|
| Release 1 | default store | works, with a warning that release 2 removes it | works, same warning |
| Release 2 | default store | refused: `KRISHIV_STATE_STORE_REMOVED` | refused with the same error before anything is written |

The error names the store, the checkpoint, and the ways on: finish the query on release 1, or start it again with a new
checkpoint location and read the sources again.

**This is an exception to ADR 0026.** Release N must read what N−1 wrote, and release 2 will not read the removed store.
The exception has to be recorded in an ADR and in the notes of release 1, so that nobody chooses the fallback without knowing. If
queries on the fallback must survive the upgrade, the converter is needed, and it has to ship in release 1, because release 2
can no longer read the old files.

**Built so that it can be removed.** These rules hold from the first line of code:

- Everything of one store is in its own directory (`src/slate/`, `src/native/`) behind its own build feature. They share only
  the trait, the key helpers and the cache setting.
- Outside the crate, one place names the stores: `QueryState::choose`. No operator, no coordinator code and no shared
  test asks which store it runs on. A test builds and runs the crate with each feature alone.
- Tests take the store as a parameter. Tests of one store only are in its directory.
- Settings of one store carry its name (`krishiv.state.native.*`).

**Removing it** then means: delete the directory, its tests, benches and fixtures, the build feature and (for SlateDB) two
dependencies; reduce `choose` to one case; keep the old name in a list of removed stores for the error, for ever, so that it is
never used again; keep `krishiv.state.store` as a known setting for one more release; update the documentation. A last test opens a
release 1 checkpoint of the removed store and expects the error. Size: 1½ lane-days for either store. If SlateDB goes, one
more half day moves its three settings to the names that remain. If `native` goes, `seal` can stay or go; it does nothing for SlateDB.

### 10.4 What it costs to support both

| Item | Once | While both exist, each release |
|---|---|---|
| Setting, refusal, warning, docs | 1 day | – |
| Test runs: section 13 for both | 1 day | about 1 lane-day plus twice the machine time for soaks and recovery |
| Upgrade fixtures | ½ day | one per store. A change of the key or value layout is made once in the operators but tested on both |
| Format changes | – | two version counters. SlateDB's format changes when its version does, and we do not control that |
| Bugs, tuning, metrics, support | – | two sets of settings and failure patterns; about 1 to 2 lane-days |
| Removal | 1½ to 2 days | – |

So about 4½ days once and 2 to 3 for the one release. Fixes for the fallback in that release are limited to wrong
results, lost state and crashes.

## 11. How others do it

No code was or will be copied. Ideas come from public documents.

| System | Sharing (1) | Range delete (2) | Release and clean-up (3) | Licence |
|---|---|---|---|---|
| RisingWave Hummock [[1]][h1] [[2]][h2] [[3]][h3] | One buffer per worker node, "so as to reduce SST number". A file can hold several tables. An epoch commits after all nodes have uploaded | *Table watermarks*, "a lighter weight range delete": keys below are invisible and removed by compaction | A central manager pins versions, a vacuum task deletes, and a full scan with a retention time finds orphans | Apache-2.0 |
| Flink ForSt [[4]][f1] [[5]][f2] | No: one RocksDB-based store per operator subtask. A checkpoint reuses the files in place | Expired entries are dropped during compaction; range deletes cut key groups at a rescale | File ownership moves to the job manager once a checkpoint uses the file | Apache-2.0 |
| Feldera [[6]][d1] [[7]][d2] | No: each large batch is its own file, per worker thread | A merge can drop rows that no longer influence results | Keeps the newest checkpoint and deletes the older one with the files only it uses | MIT, except the enterprise parts |

What we take: the node-wide buffer and the watermark idea from Hummock, and files reused in place by checkpoints from
ForSt. What we do differently: no central metadata service. The query's own checkpoint is the commit, and clean-up follows
from what it names, without a retention time. We found no public text on how Feldera's clean-up handles two writers.

## 12. Work split

### 12.1 Step A: the small version, two lanes

New directory `src/native/`. The border is fixed by one shared pull request on day 1: `types.rs` (file entry, cut, version,
fragment), the signatures below, and a simple in-memory version of each, so that both lanes can test alone.

| Lane F: files | Lane C: commits |
|---|---|
| `file/{block,filter,index,writer,reader}.rs`, `read.rs`, `cache.rs`, `merge.rs` | `handle.rs`, `buffer.rs`, `seal.rs`, `manifest.rs`, `version.rs`, `release.rs`, `sweep.rs`, `open.rs`, `verify.rs`; `seal` in the trait, `krishiv-stream` hook, `krishiv-sim` and soak changes |
| `write(sorted fragments) -> file entries` | takes the entries into the manifest |
| `get(version, keys)`, `scan(version, range)` | owns the version and the fragments, and overlays them |
| `pick(version) -> job`, `merge(job) -> file entries` | starts jobs and adds results at the next seal |

`types.rs` changes only with both lanes' agreement. Nobody else edits `backend.rs`.

| Part of A | Lane | Size |
|---|---|---|
| Border, trait change | both | 1 + 1 |
| Files, filter, index, damage tests | F | 1½ |
| Lookups, scans, simple cache | F | 1½ |
| Merge and simple compaction (needed: without it a soak reads ever more files) | F | 1½ |
| Buffers, fragments, seal, manifest | C | 1½ |
| Open, exact restart, in-process rescale, release, sweep | C | 1½ |
| Conformance, crash sweep, two writers, soak adapter | C, F helps | 1½ |
| Fixes, first 10-minute run | both | ½ + ½ |
| **Total** | | **12, 6 for each lane** |

A leaves out: manifest changes, small epochs inside the manifest, waiting for windowed files, pool pressure, several
workers, and the upgrade fixture. Where A meets such a case it refuses with an error.

### 12.2 Step B: up to a release

`native` ships in release 1 as the default or as the fallback. So its format must be final and its tests complete in both
cases, and most of step B does not depend on the comparison. Only B2 to B4 can be cut to their limits and refusals if it is the
fallback; that saves about 4 days.

| # | Part | Size | Depends on |
|---|---|---|---|
| B1 | Final format review and freeze, version 1 fixture, version tests, format page | 2 | A |
| B2 | Compaction policy: windowed files, limits, back-pressure, metrics | 3 | A |
| B3 | Reads: cached filter and index parts, read-ahead, request limits | 2 | A |
| B4 | Manifests with base and changes; small epochs inside; many files | 2 | B1's field list |
| B5 | Memory: reservations, shrinking, spill under pressure | 2 | A |
| B6 | Rescale and restart through real queries, several manifests, several epochs | 2 | A |
| B7 | Faults: disk full, slow and failing store, real S3-compatible store | 2 | A |
| B8 | Setting, refusal, removal warning, metrics, `verify` depths, documentation, build features | 1 | – |
| B9 | The full test scope of section 13 for **both** stores, and fixes | 5 | all |
| **Total** | | **21** | |

**In parallel:** three groups touch different files: B2 + B3 (`merge`, `read`, `cache`), B1 + B4 + B6 (`manifest`, `version`,
`open`), and B5 + B7 + B8 (`buffer`, tests, `krishiv-stream`). Three lanes finish B1 to B8 in about 6 days. A fourth lane
could take B7 alone, which saves perhaps one day. More lanes would meet in the same files. B9 needs a quiet machine and
does not get shorter with more lanes. Not in this list: compaction on other workers, the converter (3 days), and the removal
(1½ to 2 days, in release 2).

## 13. Tests that both stores must pass

The same list for the default and for the fallback, on the build that is to be released. "Rows equal" means equal to the memory backend.

| # | Test | Pass |
|---|---|---|
| T1 | Conformance suite and the random-operations model | all cases, no exclusions |
| T2 | Crash at every await and every object-store request, before and after it, in a commit, seal, release, compaction, restore and sweep; several handles; first start and restart | rows equal, no named file missing, garbage gone after the next sweep |
| T3 | Two writers: the old one wakes at every step and writes, commits, releases and sweeps | the new one's rows equal and no file of it deleted; the old one fails |
| T4 | 6 hours, 600 instances, q5 and q8, a commit every second | event latency p99 under 1 s, no stall over 10 s, stored bytes at hour 6 at most 1.25 × hour 2, memory at most 1.10 × |
| T5 | 10 GB recovery through a real query, killed at six points (random, before the first state write, after the checkpoint, before the sink commit, during compaction, during a recovery) | output rows exact, ready within 30 s, also after nine restarts in a row |
| T6 | Rescale up and down (200 → 64 → 333), from an older checkpoint, and with snapshots of several epochs | rows equal |
| T7 | Upgrade: a fixture of the previous format (from the second release on), of the release candidate, and an unknown newer version | read; read; named version error, nothing written |
| T8 | Disk full, during each kind of write | clear error, last checkpoint usable, query goes on after space is freed |
| T9 | Slow store: ten times the delay for 5 minutes, and single requests of 60 s | no wrong rows, bounded memory, catches up after it |
| T10 | Failing store: 1 % and 20 % errors, a 5-minute outage, writes that succeed but answer with an error | rows equal or a clean restart, never a lost epoch |
| T11 | A real S3-compatible store: T1, a short T4 and T5 | as above; exclusive create checked |
| T12 | Memory: the smallest supported pool, 600 instances, cache and buffers full | stays in the pool, no out-of-memory kill, refused at start if it cannot fit |
| T13 | Damage: one changed byte in each kind of object, a missing object | named error, fall-back to the older checkpoint |
| T14 | The other store's checkpoint; a mix of both; a store the build does not have | refusal of 10.1, nothing written |

T4 is the only item where the fallback may miss the limits: it then ships with its measured limit in the documentation. A store
that fails T1 to T3, T5's rows or T13 does not ship, not even as a fallback.

## 14. The comparison, fixed before anything is measured

It gives the numbers and a recommendation; the choice of the default is made from them.

**Builds.** SlateDB with its three fixes (one manifest write a commit, release outside the epoch, cheaper window deletes) and
`native` step A, both on the same main commit, each frozen by its commit id. T1 and T2 must be green on both. If a fix is not
ready, SlateDB is measured without it, and the report says so.

**Setup.** One machine with nothing else running. The soak tool with q5 and q8, 600 instances, 10,000 events/s a query, a commit
every second, 100 retained checkpoints, its delay model on, the same seed, cache and total memory. The commit time includes
`seal`, and release must use the product's path in both. Filters and index count inside the cache.

**Order.** Three pairs of 10-minute runs, in the order SN NS SN, then one 6-hour run of each, then three recoveries of
each, alternating. Only epochs after 150 count, because release starts at 101. A run is repeated only for a cause outside
the store, and that is reported.

| Measure | Definition |
|---|---|
| Commit time | From the first `commit_epoch` call of an epoch to the end of its `seal`, p50 and p99, for q5 and for q8 |
| Recovery time | 10 GB of live rows, block cache empty: from process start to the first new epoch committed |
| Slowest reads | p99 of one `multi_get`, sent at a fixed rate (half of what the slower store can do), waiting time included, with the cache a quarter of the state |
| Request cost | All requests of the run, with compaction and release: a write or list counts 12.5, a read 1, a delete 0. Per million events |

p99.9, CPU, memory, bytes read and written, and files per lookup are reported but do not decide.

**`native` wins** if all of these hold:

1. It keeps up in the 6-hour run: T4's limits, for q5 and q8.
2. It is at least 2 times better on two of the four measures. For commit time and request cost both queries must reach 2,
   and for commit time both p50 and p99. The median of the pairs counts, and all three pairs must agree on which is faster.
3. It is not more than 1.5 times worse on any of the four.
4. No wrong or missing row in any run.

| Result | Recommendation |
|---|---|
| `native` wins | Recommend `native` as the default, SlateDB as the fallback |
| SlateDB keeps up and `native` does not win | Recommend SlateDB as the default, `native` as the fallback |
| SlateDB does not keep up, `native` keeps up but misses rule 2 or 3 | ADR 0019's rule says no. Reported as an open decision, because then no store meets both |
| Neither keeps up | Neither is ready at a commit every second. Both are run once at the default interval of 10 s, and the decision is reported as open |

**What we expect**, written down so that it can be wrong: request cost far better, over 20 times, because about 2 to 6 writes
an epoch replace at least one file and one manifest per instance; commit time 2 to 5 times better; recovery better
for the store alone but under 2 times through a query; reads equal, or up to 1.5 times worse. So rule 2 is likely to follow
from the sharing itself. The real risks are correctness, the time to prove it, and reads.

**What would make us stop `native`** and ship SlateDB alone:

- Day 4 of step A: 600 handles, commit plus seal without compaction. If p50 is over 300 ms with the delay model, the idea has
  failed.
- The crash sweep or the two-writer test shows lost or wrong rows, and the cause is in the design (sections 3 to 5), not
  in the code.
- Step A does not pass T1 and T2 within 8 days of its start. A store that is late here is late everywhere.
- The trait change is rejected and the per-operator fallback of 3.1 misses the day-4 limit.

## 15. Decisions to record

The choice of the default, the one-release fallback and the exception to ADR 0026 (10.3) need an ADR. ADR 0019 needs an update
as soon as `native` ships in any role, because this design departs from its text in four places: files may hold
several key groups and operators; several tasks share one writer and one manifest; blocks hold rows and not Arrow columns in
version 1; and durability moves from `commit_epoch` to `seal`. ADR 0026's table gets the two new formats.

**Open for the review:** (a) is `seal` acceptable, or must `commit_epoch` stay durable by itself; (b) are the sweep's rules in
5.2 enough with several workers, or is a waiting time needed too; (c) is 256 MiB for each query right when many small
queries run in one process, or should small ones start lower and grow.

[h1]: https://risingwavelabs.github.io/risingwave/design/shared-buffer.html
[h2]: https://risingwavelabs.github.io/risingwave/design/state-store-overview.html
[h3]: https://github.com/risingwavelabs/risingwave/blob/main/proto/hummock.proto
[f1]: https://github.com/apache/flink/blob/67f699dd3aec9c8e936a9b8f5a95f6d5eef625f8/docs/content/docs/ops/state/disaggregated_state.md
[f2]: https://github.com/ververica/ForSt
[d1]: https://www.feldera.com/blog/feldera-storage
[d2]: https://docs.feldera.com/pipelines/fault-tolerance/
