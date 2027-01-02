# A shared state store for krishiv-state (design)

Status: design, no code yet. It proposes a second durable `StateBackend` beside SlateDB, called `native` below, so that
both can be measured on the same work. Both are built behind a setting and pass the same tests. The better one becomes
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
- A restart reads one manifest and checks each file once, not once per handle.

**Why sharing must come first.** Every handle that writes its own objects makes the epoch wait for the slowest of
hundreds of requests. A calculation with the soak tool's delays (write p50 30 ms, p99 120 ms, log-normal, independent,
all handles in parallel, no CPU or disk time). The soak runs two queries with separate checkpoints: q5 with 200 handles
and q8 with 400.

| One commit writes | 200 handles, p50 / p99 | 400 handles | 600 handles |
|---|---|---|---|
| each handle: file, then manifest | 216 / 382 ms | 240 / 415 ms | 254 / 435 ms |
| each handle: file, then manifest twice, as today | 274 / 447 ms | 299 / 480 ms | 314 / 501 ms |
| 1 file, then 1 manifest | 65 / 182 ms | same | same |
| 4 files in parallel, then 1 manifest | 90 / 217 ms | same | same |

This is a lower bound for each layout, not a measurement of either store.

## 2. What stays as it is

- **Key and value layout.** This design **requires the slot layout of branch `p4/state-layout-a1`**, which is not on
  main yet: main's keys have no slot, and there sharing files would mix states. With it, keys are `(key group u16,
  slot u16, user key)`. A slot numbers one named state of the *query*, so two operators never share one. The mapping
  is kept in the checkpoint manifest, a number is never used again, and `open` gets the live and retired slots. In
  windowed states the user key starts with the ordered window end. The store relies on the prefix and on byte order,
  and on nothing else.
- **Snapshots.** A `StateSnapshot` names its backend, a format version, opaque handle bytes and a checksum. This
  design also **requires branch `p4/state-idle-epochs-a2`**, which builds on the slot layout: there a snapshot carries
  the epoch that wrote it, which may be older than the checkpoint's but never newer, and `open` gets the checkpoint's
  epoch and enters the state at it. The store needs no further field.
- **Rules of the crate:** no `unsafe`, no panics, versioned formats (ADR 0026), no new dependency.

### Changes to the trait

| Change | Why | Cost |
|---|---|---|
| New `seal(&self, epoch, Vec<StateSnapshot>) -> BoxFuture<Result<Vec<StateSnapshot>>>`; default: returns its input | The one durable step for all handles. SlateDB and memory keep the default: their snapshots are durable already, and one of an ended task may stay at its older epoch (see above) | See 3.2: the checkpoint is built later than today. The helpers of conformance, crash test and soak seal once an epoch: those that commit several handles one after another (`seeded`, `rescale`) first collect all provisional snapshots |
| `commit_epoch`: "resolves only when everything is durable" becomes "durable after `seal`" | See 3.1 | Text; SlateDB is unchanged |
| The highest readable format version is per backend, not one number | Two stores have two counters | Start check, see 10.1 |
| A lookup of a key outside the slots given to `open`, live or retired, is refused; a scan returns only rows of these slots. Writes stay limited to live slots, as today | See 7 | A check in the shared helpers, for all stores |
| `SweepReport` counts files, not only instances | The unit here is a file | Two fields |

All other calls keep their signatures. Outside the trait, the checkpoint gets one new field (5.2), and operators that
write much at once must call `flush` (3.4).

## 3. Sharing files and the manifest (question 1)

### 3.1 Why `commit_epoch` must not wait

A task forwards a barrier only after its stateful operator has committed. In a join followed by an aggregate, the
aggregate gets the barrier after the join's commit returned. If the join's commit waited until every handle of the
query had committed, neither could go on. So the shared wait cannot be inside `commit_epoch`. The alternative, one
manifest per operator with a wait among its partitions, avoids the deadlock but pays the store's delay once per
operator in a chain. It stays as the fallback if `seal` is rejected.

### 3.2 The steps of a checkpoint

1. Each handle buffers its own `put`, `delete` and `delete_range`. Nobody else sees them. A buffer is marked "after
   commit *e*", the handle's last committed epoch. It does not carry the number of the next one: at barriers
   without a checkpoint (`EpochOnly`) only a task that ends commits, so the next commit can be *e+1* or *e+5*.
2. At a checkpoint barrier, `commit_epoch(n)` turns the buffer into an immutable, sorted **fragment**, gives it to the
   store, and returns a **provisional** snapshot. From now on this handle reads its own rows at *n* from the fragment.
   The next writes go into a new buffer, "after commit *n*".
3. The store writes files as soon as it has 16 MiB of fragments. A file holds rows and cuts with one mark only, and
   **no epoch of its own**, neither in its bytes nor in its name: it may be uploaded before anyone knows the number.
   `seal(n)` gives it its epoch, in the manifest's file entry.
4. When all tasks have acked, the event loop builds the checkpoint of *n* at once, as today, and hands it to the
   coordinator's write lane as a value of its own. **Only the state snapshots are still open in it.** The lane then
   does three steps in epoch order: `seal(n, snapshots)`, put the sealed snapshots in, encode and create. The event
   loop does not wait, so the continuous loop keeps other epochs in flight.
5. In `seal`, the store writes what is left, waits for the files, and creates the manifest of *n* once. Only the query's
   checkpoint makes the epoch count.

A failed seal ends the run like a failed checkpoint write. If the run is cancelled during a seal, the files and the
manifest are garbage, and the store object is not used again.

**What is fixed when *n* aligns.** Everything but the snapshots: acks, positions, also those carried for ended tasks,
ended splits, the epoch's facts (late rows, losses and so on), the release limit (5.2), the place in the log and the
entry's header. The lane reads nothing from the event loop's live state. Otherwise *n+1* could align while *n* waits
in `seal`, and a split that ended in *n+1* would stand as ended in checkpoint *n*. A restart from *n* would then skip
the rest of that split's input.

**Ended tasks.** A checkpoint repeats the last snapshots of tasks that have ended, and these hand in nothing more. So
`seal(n)` also accepts:

- a snapshot that it sealed earlier; and
- a provisional snapshot of an earlier epoch that was never sealed. This happens when a task ends during an
  `EpochOnly` epoch: it commits, but no checkpoint is written for that epoch. The store keeps the fragment (it may be
  spilled), and its rows get epoch *n*.

It returns a snapshot in both cases, with epoch *n* and the manifest of *n* (or, if nothing at all was written, as in
3.5). Which tasks and epochs the list names is fixed when *n* aligns. The write lane only replaces an ended task's
provisional snapshot by the sealed one, if an earlier seal in the lane has already taken it. The rows of an ended
handle stay as long as the list names it.

**Ended tasks after a restart in the same process.** Today a restart builds a new `EpochTracker`, and every task runs
again from the checkpoint, so all handles are opened. But the tracker also has a `restart` that keeps the acks of ended
tasks, and `carried_acks` goes on repeating them; so far only tests call it. With it, the store object would be a new
one that knows none of the old provisional snapshots. So whoever first uses it must do this before the first new epoch:
replace the snapshots in every kept ack by those that the durable checkpoint names for the same operator and key
groups. The checkpoint always has them, because only tasks that ended at or before it are kept; if one is missing, the
restart fails. No handle is opened for such a task, so its rows are not in the new store's version. `seal` therefore
accepts a third kind from the start:

- a sealed snapshot of an earlier generation whose key groups no handle of this store covers for that operator. It
  returns it **unchanged**, with its older epoch and manifest. The checkpoint then names that manifest, so the sweep
  keeps it and its files. This store cannot rewrite them. So a build that retires a format version may keep the acks
  of ended tasks only if the checkpoint names nothing of that version (section 6).

This is in the shared code. For SlateDB the replacement changes nothing, since its snapshots are durable from the start.

`open` and `verify` refuse a provisional snapshot, so a caller that forgets `seal` fails at the first test. `seal(n)`
fails if it does not know a snapshot, or if a handle has handed in something for *n* or earlier that is neither sealed
nor in the list. What was handed in for a later epoch is not an error. **The limit of two waiting epochs is per
handle**: a handle's `commit_epoch` waits only while two earlier commits **of the same handle** are not sealed yet. A
handle that goes on commits only at checkpoint barriers, and each of those is sealed or ends the run, so its wait
ends. Commits that no seal follows come only from tasks that end, one for each, and an ended handle never commits
again. So tasks that end in several `EpochOnly` epochs one after the other block nobody, and the store need not be
told that these epochs get no checkpoint. Their rows count in the budget (3.4) and are spilled like all others.

**Several workers.** Each worker has its own store object and manifest. The coordinator then sends a seal request to
every worker and waits for all answers. A worker gets only its own snapshots, and the request names generation and
epoch, so an answer to an older request is ignored. A worker keeps its store object as long as the list names a
snapshot of it, also when all its tasks have ended. If a worker is lost before all have answered, the checkpoint is
not written and the query restarts from the last one; the manifests already written for it are garbage. Step A works
in one process only.

### 3.3 Each task keeps its own epoch

ADR 0019 (update 2026-12-22) allows shared instances only if they keep the epoch rule. The store object is the one
writer of the process. Later writes stay out of epoch *n* because they are in another buffer, and a file never mixes
marks. `seal` creates *n* once, and every returned snapshot names the same manifest. A failed upload or seal marks the
store as broken: every later call of every handle returns that error, and the query restarts. One budget (3.4) bounds
what waits for a slow sibling.

### 3.4 Memory of waiting writes

One budget per query, `krishiv.state.native.writeBufferBytes`, default 256 MiB, reserved from the engine's pool when
the query starts. (SlateDB reserves 8 MiB for each instance: 4.7 GiB for 600.) When it is half full, the store writes
the largest open buffers out as *spill files*. A later `seal` takes them into the manifest. Until then a crash leaves
only garbage. When the budget is full, `flush` waits for uploads. A file is built whole in memory before its one
create request (section 8), so 48 MiB of the budget are kept for that: two files at a time, each with 16 MiB of rows
and up to 8 MiB of index, filter and cut parts, or the manifest, which is at most 16 MiB (section 6). The file entries
in memory, which the versions share, count in the budget too. Its minimum is 128 MiB, so that both always fit. A single
row that does not fit there asks the pool for its size, and a refusal is an error as below.

**Range deletes of spilled writes stay in memory**, so that reads need not fetch them. They still count in the budget.
Once it is full and they take half of it, they go into spill files without rows, under a later part than the writes
they came with; merges can join such files without memory. Below the limit a spill waits until at least an eighth of
the budget can move, so that a flush does not make a tiny file each time.

**A large row is not copied for its file.** Every value over 1 MiB stays where the buffer has it, and the file's bytes
are a list of pieces that refers to it. Such a value is counted once, when it is put, and the 48 MiB are only for what
is built new: small rows, index, filter and cut parts. So a file with a row of 50 MiB is one create request like any
other, and after an unclear answer the same request is sent again under the same name (5.3). Spills and seals never
upload in parts; only a merge does, because it has no buffer that holds the row (section 8). All spills and the seal
of a store share the two places.

`put` and `delete` cannot wait and cannot fail, and some operators (the aggregate) move all their changes into the
handle without calling `flush`. So the budget alone is not a bound. Operators must call `flush` while they drain, each
time `buffered_bytes` passes 1 MiB; that bounds the excess to 1 MiB plus one row for each handle that drains at that
moment. This excess is asked from the pool too. If the pool refuses, the handle keeps the error and the next `flush` or
`commit_epoch` returns it.

### 3.5 Idle epochs

Whether epoch *n* is idle follows from the **fragments that this checkpoint takes**: those of the snapshots in its
list, and all others handed in for *n* or earlier that no seal has taken yet. If none of them holds a row or a cut
that counts as a write (section 4), `seal(n)` writes nothing and returns the last sealed snapshots again, with their
older epoch. The time of a write says nothing: a handle may commit *n+1* while `seal(n)` still runs. Its fragment then
is older than the end of that seal, and `seal(n+1)` must still write it. A fragment stays open until a seal has taken
it into a manifest, and each handle's open buffer never counts. If one of these fragments holds something, the new
manifest covers all, and all snapshots of this store's handles are returned with epoch *n*, so an idle handle never
keeps an old manifest alive. The store remembers for each manifest the last checkpoint epoch that names it, and
`release` keeps it until that epoch is released. The first seal after an open always writes a manifest in the new
generation's directory. One more thing counts as a write, only in a release that retires a format version (section 6):
a finished rewrite of older files that waits to be put into a manifest.

One conformance case of the idle-epochs branch expects idle handles to keep their exact old epoch beside handles that
wrote. The trait asks only that no snapshot is newer than the checkpoint, so that case has to check this instead.

## 4. Range deletes and closed windows (question 2)

A normal range tombstone does not fit our keys. The key group comes first, so closing one window touches one separate
range in each of 4,096 key groups and each slot. A **cut** describes all of them:

```text
cut { slot, groups [a, b), user key [from, to) or [from, end of slot), (epoch, part) }
```

It deletes every row of the slot, in any of these key groups, whose user key lies in the range and which was written
before `(epoch, part)`. `part` counts spills inside an epoch; what `commit_epoch` hands over always has the last part.

**An empty or reversed range deletes nothing.** `check_range` accepts every range with `from >= to` without looking at
its slots, and both existing stores ignore it. So `delete_range` compares the two full keys first and returns, before
it converts a bound. Otherwise a delete from slot 2 to slot 1 would become one from slot 2 to its end.

**"End of slot" is a value of its own,** in memory, in the manifest and in a cut block, and no user key stands for it:
a user key may consist of `0xFF` bytes of any length. `delete_range` gets full keys, and for a whole slot its upper
end is the start of the next slot, or for slot 65,535 the two bytes of the next key group. Neither has a user key of
this slot. For every other range `check_range` has made sure that it stays in one slot, so an upper end that is not a
key of that slot becomes "end of slot". The cuts of retired slots have it too.

**No stored bound is longer than a key.** A caller may give bounds of any length: `check_range` looks only at the place
of a range, in all three stores. No key has more than 65,535 bytes, so `delete_range` replaces a longer bound, `from` or
`to`, by a short one that deletes the same rows: take its first 65,535 bytes, drop all `0xFF` at the end, and add one to
the last byte that is left. Between the two lie only keys that would be too long. If nothing of the user key is left,
the bound is "end of slot"; as a `from` it deletes nothing. This happens before the bounds are stored, so one cut always
fits into the outputs of section 8, and a stored bound that is longer is damage.

- **Writing.** One `delete_range` stays in one slot of one key group. The slot layout enforces this (`check_range`); on
  main a range may still span groups. The call drops matching rows from the handle's own buffer and records a cut. The
  store joins cuts of neighbouring key groups only if bounds, epoch and part are equal. All partitions close the same
  window at the same watermark, so thousands of calls become one record in the normal case and one per partition in the
  worst. A newer cut replaces the older cuts that it covers whole, wherever it starts: eviction starts at the lowest
  window end, not at the start of the slot, and it starts there each time.
- **Reading.** Rows of older files are checked against the cuts of their slot, a comparison in memory, before any filter
  or block is read. Rows written after the cut are not affected, so a late row for a closed range stays right.
- **Dropping files.** Every file entry has, per slot, the smallest and largest first 8 bytes of the user key. If all
  slots in a file's valid part (section 6) are cut completely, or the valid part is empty, the next manifest leaves
  the file out. Nothing is read or rewritten. At one commit a second and 10-second windows, most files of a windowed
  state should end this way.
- **Forgetting cuts.** A cut leaves the manifest when no older file overlaps it. A file whose rows were already
  checked against the cut does not count: every output of a job records in its entry the epoch **up to which all cuts
  were applied** to it, which is the last sealed epoch of the version that the job started from. A file that no job
  wrote has none, which is not the same as epoch 0 (section 6). Without that record a cut in
  the middle of a file's keys would stay for ever, because the file's bounds still overlap it. After a rescale a cut
  of another process can be older than that epoch, but it is limited to that process's valid part, where this output
  has no row. Inputs of a running compaction count as older files here, even if they have already left the manifest
  (section 8).
- **Limit.** A manifest holds at most 4,096 cuts. Many small ranges, such as one per key of a wide state, can pass
  that in one epoch. The rest then goes into a sorted, checksummed **cut block** in that epoch's data files, and so
  does every cut with a bound over 64 bytes, however few there are. Lookups and scans read it through the cache like
  an index, and normal compaction merges it with its file. A cut in a block has its `part` and either a fixed epoch or
  the mark "this file's epoch". Cuts of an epoch that is not sealed yet, and so all cuts in spill files, have the
  mark; its value is the epoch in the file's manifest entry. A merge reads only sealed files, so it knows all epochs
  and writes fixed ones. So a commit never waits for the number of cuts to fall.
- **Too many inherited cuts.** After a rescale the manifests of several processes come together, each with up to 4,096
  cuts that may not join. The first seal must keep them all, also if nothing new was written. It moves the oldest ones
  into **cut files**: data files without rows, whose cuts keep their **original `(epoch, part)`** as fixed values and
  are limited to the valid part that was taken over. With the new epoch instead, they would delete rows that were
  written after the window was closed.
- **A cut counts by its own `(epoch, part)`,** wherever it is stored, never by the place of its file. So reads and
  merges look at the cuts of the whole version, not only at those in the files they read rows from; they find the
  matching ones through the index of each cut block. A file with cuts, with or without rows, stays while a file older
  than one of its cuts overlaps that cut. Since a cut file has no rows, the order rule (section 8) does not apply to
  it, and it does not count as level 0. It has jobs of its own, so that it does not wait for new rows (section 8).
- **Idle rule.** A `delete_range` that overlaps no file and no fragment is not a write. The check uses the file entries
  only, so it may count a delete that hits no row. That costs one manifest and is never wrong.

Retired slots are cuts over all of their keys, written by the first seal.

## 5. Release, clean-up and fencing (question 3)

### 5.1 Names

```text
state/shared/g<generation>-<uuid>/f/<number>      data files
state/shared/g<generation>-<uuid>/m/<epoch>       manifests
```

Operator directories have numeric names, so `shared` cannot collide. The uuid is new for each open store. Numbers are
never used again. Every object is written create-only and never changed; only a data file with very large rows is
uploaded in parts, which cannot be create-only (8). All names inside a manifest or a
snapshot are relative to the checkpoint root, so a copied root restores from its new place.

**Local files go through the session's anchored store.** The query's own checkpoint files are written through
`BeneathStore`, which holds the authorized checkpoint root open as a directory and follows no link below it. The state
store gets only a path today, and `StateStore::local` opens files by name. A link put in the place of `state/shared`
after the check would then lead writes, and the sweep's deletes, out of the root. So `native` gets no path. It gets
the handle that the session has already anchored, and every create, read, listing, delete and directory sync goes
through it. `BeneathStore` cannot do all of this yet and needs four additions in `krishiv-io`:

- **durable writes, of every kind that the store offers**: an exclusive create, a put that overwrites, and a finished
  multipart upload. Each syncs the file, gives it its name (a link for the first, a rename for the other two), then
  syncs its directory and every directory above it, **up to and including the anchor**, and only then answers. The
  exclusive create alone would do for `native`, but SlateDB writes its SST files through `BufWriter`, which uses the
  other two, and a checkpoint must not name an SST that a power loss can take back. The anchor is the directory that
  `BeneathStore` holds open: the deepest one that existed above the checkpoint root, never the root itself. The name
  of a new root stands there, so a sync that ends at the root could lose the whole checkpoint location. A directory
  may be left out only if this process has synced it since the name below it was made; that another create made the
  name is not enough;
- a sync of a directory that already exists, for `open` and for the start (5.3);
- a read of a range. Today it reads the whole file and cuts the range out of it;
- **an overwrite that succeeds only if the file is still the one that was read** (`PutMode::Update`). `native` never
  overwrites, but SlateDB's collector does: before it deletes manifests or compaction records it raises the number in a
  small *boundary* file, so that a writer that slept for hours cannot commit under a deleted number: SlateDB creates
  the object first and then compares its number with the boundary, so the object may appear, but the write fails. The
  first raise is a create, every later one a conditional overwrite. Neither `BeneathStore` nor the plain local store
  offers it, so on local disk the collector's later passes fail and these files pile up, by reading also on main today.
  SlateDB can switch the boundary off, but then the sleeping writer is not stopped, so it stays on. The overwrite takes
  an exclusive `flock` on the parent directory's handle, compares the e-tag, then writes, syncs and renames a staging
  file and syncs the directory. A difference is the `Precondition` error. The lock ends with the process that holds it.
  **Every write that can replace the file takes the same lock.** The new file's time of change is at least a
  microsecond later than the old one's, so an e-tag never comes back;
- **a read that is durable before it answers.** A new name is visible from the rename on, before its directory is
  synced. If that sync fails, the raise of the boundary fails, but the next pass of the collector reads the raised
  number, finds it high enough, writes nothing and deletes. A power loss could then take the boundary back and keep the
  deletes, and the sleeping writer could commit under a deleted number. So on local disk every read of a SlateDB file
  that is not an SST (boundary, manifest, compaction record), also one answered with "not modified", first syncs that
  file's bytes and its directories up to the anchor, and fails if that fails. The file is opened once: the bytes that
  were synced are the ones returned. One sync for each e-tag is enough, and none is needed for a file that this process
  itself has written with success. So no delete rests on something that a power loss can take back. `native` has no
  such file: before it relies on an entry or manifest that it did not write, it syncs it (5.3).

One rule changes as well: **a staging file gets a random 64-bit number in its name,** `.<name>#<number>`, and not the
first free one. The last step of a write names its staging file again, for the link or rename. With small numbers, a
sweep could remove the file of a slow write, another write could take the same name, and the slow one would then
publish the other's unfinished bytes. With random numbers a removed name does not come back, so the slow write fails.

Its listings hide the staging files of unfinished creates. A process that is killed leaves such files, so the state
store also gets the existing `StagingSweep` call, which finds and deletes them (5.4).

`krishiv-state` defines a small trait for these calls and does not depend on `krishiv-io`; the session hands in the
implementation. **SlateDB gets the same handle, in the same release.** Its local store opens files by path too, and
its listings follow links, so the same swap would lead its writes and the sweep's deletes out of the root. T13 asks
this of both stores, and without it neither ships with a local root.

**The state store cannot leave `state/` of its checkpoint root.** The anchor alone does not ensure that: it is often a
directory far above the root, and `BeneathStore` allows every path below it. SlateDB takes the paths of parent
databases from its stored manifests, reads there, and writes checkpoints into them. A made-up manifest could so lead
it to another query's root. So neither store gets the anchored store itself, but a small adapter around it:

- on local disk it takes names relative to the checkpoint root, as SlateDB's manifests hold them today, and puts the
  root in front itself. So a copied root still works;
- on a remote store SlateDB's names begin with the root's key, and the adapter compares that part, segment by segment;
- every call goes through the check: read, range read, put, each kind of upload, copy, both paths of a rename, delete
  and listing. A path that is not below `state/` (for `native`: `state/shared/`), or that has an empty, `.` or `..`
  segment, is refused before the inner store is asked. The error names the path; it is not a store failure that is
  tried again, and `verify` reports it as damage of the manifest that holds the path.

**Where there is no anchored store** (today every system that is not Unix), a query with state and a local checkpoint
root is refused with a clear error before anything is written, **whichever store is set or would be the default**. The
plain local store would allow the swap above, so choosing SlateDB there is no way out. Remote roots work, and so do
queries without state. Local state on such a system needs an anchored store for it first (section 15, open).

**What the store must do.** Remote stores are limited to the writable schemes of the registry. `native` needs three
things, and without them it is not safe: exclusive create; a read that sees every finished write; and **a listing that
shows every create and delete that ended before the listing began**. The query's own start needs the third, whichever
store holds the state: it lists epoch records, cuts, commit markers, generations and the source logs, and a missing
source entry makes it refuse a good checkpoint. S3, GCS and Azure promise all three; for another S3-compatible store
T11 checks them. What changes *while* a listing runs may be missing from it, on local disk as well. No delete may
depend on such a listing (5.2, rule 4). In the state store itself a listing only finds garbage, so there an entry that
it misses costs space and nothing else.

### 5.2 Two writers

An old process may be paused and wake up after a new one has started. No clock and no lease is needed:

1. **It cannot damage files.** It writes only into its own directory.
2. **It cannot commit.** A state manifest counts only when the query's checkpoint names it. That checkpoint is created
   exclusively, as today, and the start check that the store really has exclusive create stays in place.
3. **It cannot delete what the new one needs.** "The new one restored a newer checkpoint" is not enough: the old
   process may be paused in the middle of a release, while the new one falls back to exactly the checkpoint that is
   being removed. So every checkpoint records its **release limit** *r*. A process removes checkpoints, manifests and
   files only up to an *r* that stands in a durable checkpoint which is itself followed by another durable one. A new
   process first writes its exclusive start entry; after that the old one can add no checkpoint, so its *r* is fixed.
   Then the new one reads *r* from the newest readable checkpoint and **refuses to fall back to a checkpoint at or
   below it**. If more than the newest checkpoint is unreadable, *r* is not known, and it refuses too. The price is a
   release that comes one checkpoint later.

   **The limit stays below every protected checkpoint.** *r* is one number, but retention can have holes: while the
   background `Full` check of a start runs (section 9), the checkpoints of that start are pinned, and today newer ones
   may leave before them. An *r* that passed those would forbid the fall-back to the pinned ones, exactly when the
   check finds damage. So a checkpoint carries as *r* at most the epoch before the oldest one that is retained or
   pinned, and nothing above *r* is removed. During the check newer checkpoints therefore wait as well. When it has
   passed, the pins go, the next checkpoint carries a higher *r*, and the waiting ones are released together. The
   price is space: a check of 100 seconds at one commit a second keeps 100 more checkpoints, their manifests and the
   files that compaction has replaced. A metric shows how long the limit has stood still.

   **The limit never falls,** also not across restarts. Otherwise a larger `minEpochsToRetain` would let a later
   process count checkpoints again that an earlier one may still remove. So a new process takes over the *r* it read,
   and every checkpoint it writes carries at least that. Checkpoints at or below *r* that are still there are not
   counted for retention; they only wait for removal. The checkpoint it restored from, and newer ones it passed over,
   stay until the new process has two durable checkpoints of its own, because until then the inherited *r* is read
   from there.

   **Checkpoints without a limit.** SlateDB checkpoints of earlier builds have no *r*, and their writer may still have
   a delete on its way for any checkpoint but its newest one. No *r* therefore means: everything before this
   checkpoint may be going. The start restores the newest checkpoint of such a log or refuses with an error that says
   why; it neither falls back nor accepts an older one by name. Its own checkpoints then carry as *r* the epoch before
   the restored one. The older ones are not counted for retention and are removed under the normal rule. From the
   second durable checkpoint of the new process on, falling back works as described above. One thing cannot be repaired
   from here: the old build's own sweep still trusts its listing (rule 4). So the upgrade notes ask to stop the old
   process first.
4. **A sweep cannot delete what a live process needs.** It touches only older generations, and only after its own
   generation has a checkpoint. It must know every checkpoint that can still be restored, and **it does not take that
   from a listing**: a local listing is not one moment's, so it can miss both a new checkpoint and the older one whose
   files that one took over, if the older one is removed meanwhile. Instead it reads the log **by name**. Entries have
   consecutive numbers, a start or fence is never removed, and epochs rise with the numbers. The steps:

   1. Begin at the newest durable checkpoint of this process, whose number it knows, and read downwards, one number
      after the other, down to and including **the oldest checkpoint that a start may still fall back to**, and no
      further. This process knows its number: it is the oldest checkpoint it found at its start or wrote itself whose
      epoch is **above** the limit it took over and above the *r* it removes by now. (In a log without a limit it is at
      first the restored checkpoint.) What lies at or below *r* is not read, because an earlier process may
      have removed it, and this one would have no note of that. This process may go on removing checkpoints meanwhile,
      but it notes each one before it deletes it. So a number in this span that is absent and not noted, or an entry
      there that cannot be read, stops the sweep without a delete.
   2. Then make sure that this process had not been replaced when step 1 ended. One of two things shows it:
      - a create of a log entry that this process **began after step 1** succeeds. A busy query has one within a
        moment;
      - or this process has no create under way, reads the number right after **the newest entry that it has written
        by now**, finds it absent, and has begun no create meanwhile.

      While a create that is older than that is under way, the sweep waits for its answer and looks again. If an entry
      of anybody else is there, the sweep ends and deletes nothing.
   3. Now list the older generations' directories and delete what no checkpoint read in step 1 names.

   Why this is enough: entries follow each other without a gap, and a create is exclusive. So the first entry of a
   process that replaces this one stands right after this one's newest. It is a start or a fence, and those are never
   removed, also when the new process has long removed the checkpoints on both sides of it. There a create of this
   process fails, and a read finds it. Reading upwards from the first number of step 1 would not be enough: this
   process may have added a checkpoint meanwhile, the new one may have removed that, and the sweep would take the gap
   for the end of the log. The same can happen to an entry whose create has not been answered yet; so the sweep waits.

   So during step 1 only this process could remove anything, and it removes only what lies below a limit that no start
   falls back past. A process that starts later can restore only what was read here, or a newer checkpoint of this
   process. Both take their old files from the newest checkpoint of step 1 or from others read there.

   If a start falls back, it looks for the older checkpoint in the same way, by number.

Rule 3 changes the shared retention code, and the sweep's reading of the log is shared too, so SlateDB gets both.

### 5.3 Late and unclear answers

- **Remote store: a write or manifest create times out or has no clear answer.** It is tried again with the same name
  and bytes. "Already exists" is followed by a read of length and checksum: equal means success, different is a hard
  error. If it stays unclear, the seal fails and the query restarts from the last checkpoint.
- **Local files: any failed create is final.** The file is linked first and its directory synced after that. If the
  sync fails, a second try finds the file with equal bytes, but its name may still be lost in a power failure. So
  equal bytes prove nothing here: the seal fails, the store is broken, and the restart uses a new directory. For the
  same reason `open` syncs every directory from the anchor down to its own, whether it made or found it.
- **The query's own files need the same rule, whichever store is used.** On local disk `BeneathStore` syncs neither
  their bytes nor their directory today, so they need the durable create of 5.1 first. Their shared create function
  also accepts equal bytes, and a restart uses files that it finds without writing them again. For example, a record
  in `epochs/` whose directory sync failed is replayed as it is. A new checkpoint could then be durable while the
  record it needs is lost in a power failure, and the next start would refuse. So:
  - in a running generation, a failed create of any of these files is final;
  - a start first reads what is there, then syncs **every directory of the checkpoint root in which it found a file**,
    up to and including the anchor: the log, epoch records and cuts, generations, commit markers, the query's
    metadata, and the logs of sources and file sinks, also where a sink keeps its log outside the root. Only after
    that does it write its start entry. If a sync fails, the start fails;
  - an earlier start may have made directories above today's anchor and crashed before it synced them. So the start also
    syncs the directories from the file system's root down to the anchor. It skips one that this user can neither read
    nor write, because no start of this user can have made a name in it. One that it may write but not read fails the
    start;
  - what a run finds later and did not write itself is synced in the same way before it is used;
  - **an operator's fence or seal is an action without a start, so it syncs for itself.** If its create fails at the
    directory sync, the action fails, but the entry may be visible. A second call finds it and today answers with
    success and `written: false` (`operator_entry`, `fence_damaged`). A power failure could then take back a fence that
    was already confirmed, and the writer that it shut out could go on. So before either of them answers with an entry
    that it found, or writes a new one on top of it, it syncs that entry's bytes and every directory from the log up
    to the file system's root, by the rules above. **On an empty log it does the same for the entry that it has just
    written, before it answers**: the durable create syncs only up to today's anchor, and an earlier process may have
    made that directory and crashed before it synced the one above. If a sync fails, so does the action, and it can be
    called again;
  - **files of an earlier build need more, because that build never synced their bytes.** A directory sync makes only
    the name durable, so after a power failure the file could be there and be empty. As long as the checkpoint level
    found at the root (10.1) is lower than that of the first build with the durable create, the start syncs **every file
    that it goes on using** and only then the directories: log entries, epoch records and cuts, generations, commit
    markers, metadata, source and sink logs. It reads them and checks their checksums after the sync. Then it writes its
    start entry, and later starts sync only the directories. An old process may add a file after that, so a run also
    syncs the bytes of each file it finds later whose writer is not a start of the new level. SlateDB's own files are
    not concerned: it has synced them all along.
- **A write lands after we gave up.** It is in our directory and no manifest names it. A later sweep removes it.
- **A delete lands late.** Names are never used again, so it cannot hit a new file.
- **A delete fails.** It is tried again from a list in memory; after a crash the sweep finds the file.

### 5.4 Release and sweep

`release(through)` stores a number and returns. A background task then drops the manifests that only released epochs
name (the newest at or before `through + 1` stays, as the trait asks) and waits for readers in this process. **It
deletes only files that a dropped manifest names**, and only if no kept manifest, no version in memory, no seal in
progress and no running compaction uses them. Files that have never been in a manifest (spills, uploads for the next
epoch, finished compaction outputs) are therefore never candidates of a release. **The store deletes such a file
itself when it gives it up**, or it would stay until the next generation sweeps:

- a spill file whose rows were all cut away before a seal took it (for example, a handle spills a window and then
  closes it in the same epoch): `seal` leaves it out of the manifest and puts it on the list of files to delete;
- the output of a job that failed or that is thrown away.

The store knows each file that it created and that no manifest has named yet, so it needs no listing. The same uses
protect these files as above, and also a fragment that is still to be sealed: a file is given up only when no
fragment, open or waiting, holds a valid part of it. This is final, since nothing can name the file later. After a
crash the sweep finds the rest. There are no clones, so no chain of parents and no limit on restart depth.

`sweep` runs as today: after the first checkpoint of a generation and every 10 minutes. It follows the steps of 5.2 and
reads the manifests that the checkpoints found there name (they are immutable, so each is read once). If one of them
cannot be read, it deletes nothing.

**Unfinished local creates.** A process killed during a create leaves a staging file, `.<name>#<number>`, that no
listing shows. So the sweep also calls `StagingSweep` for the directories of older generations, after the same steps 1
and 2. It deletes the staging files there that are **more than an hour old**. The directory's generation does not say
who writes in it: a clone of SlateDB puts its pin into the directory of its older parent, so a file there can belong
to this process or to a newer one that is just starting. The hour only avoids disturbing them. Safety does not depend
on it, nor on the clock: no reader uses a staging file, and a write that loses its file fails cleanly, because its
name does not come back (5.1). In its own directory a store removes the staging file of a create that failed.

A checkpoint is not the only user of an old file: with a retention of one, a compaction can replace an inherited file
while an older version in memory still reads it. So just before each delete the sweep applies the same test as
`release`: no version in memory, reader, seal in progress or running compaction of this process uses the file. A file
that no checkpoint and none of these uses cannot come back. With several workers, the coordinator first asks each
worker which older files it still uses; without all answers it deletes nothing.

Files taken over from an older generation are removed only by the sweep. This also holds with several workers, where two
may share an old file after a rescale.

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
header   magic "KSF1", version, required features; crc32c (a copy of the footer's values)
blocks   about 16 KiB each, at most 32 KiB decoded: keys with shared prefixes removed, values, delete marks;
         a row over 16 KiB alone in its block; LZ4 or plain; crc32c each
filter   Bloom filter parts, 10 bits a key, one part for about 64 KiB of rows; crc32c each
cuts     optional: sorted cuts in pieces of about 16 KiB, each cut with its part and a fixed epoch
         or "this file's epoch"; crc32c each
index    per block: first key, length, mark "one row only"; per filter part: first block, length;
         per piece of cuts: length, first and last slot, first and last key group; crc32c
footer   the file's own name (generation, uuid, number), crc32c of all bytes before the footer, offsets, row counts,
         largest block, block kind, hash id; then, at a fixed place from the end in every version:
         footer length, version u16, required features u32, crc32c, magic
```

The parts follow each other without a gap, so the lengths in the index give every offset. **A piece of cuts has no key
bounds in the index.** Its slots and key groups decide whether a reader or a merge opens it. That is enough for right
results, and for cheap ones where each range lies in one key group, as with the rows of one wide key. Where many
separate ranges of one slot each go over all key groups, a lookup in that slot reads all their pieces, from the cache
after the first time, until a merge has applied them. Bounds would cost up to 130 bytes a piece, and every limit of
section 8 would have to count them. They can come later as a new version.

`block kind` leaves room for the columnar Arrow blocks of ADR 0019. Version 1 uses rows, because the trait passes opaque
bytes and columns would gain nothing there. The **footer** decides on version and required features, because every
reader starts there, also `Structure` (section 9). Its checksum covers both and is checked before they are used; so a
flipped bit is reported as damage and not as an unknown version. `Full` also checks that the header says the same.

**A file proves that it is the one that was meant.** Checksums of blocks do not show that a whole file was put in the
place of another: two files with the same keys and other values of the same length would differ in no footer field. So
the footer holds the file's own name, which is unique, and a checksum over all bytes before it. The footer's checksum
covers both, and the manifest has the footer's checksum. `Structure` and every open compare the name with the path
that was opened, and the footer with the manifest; `Full` also computes the checksum over the bytes. A manifest names
its generation, uuid and epoch in the same way, and they are compared with its path. This finds files that were mixed
up or restored wrongly. It is no protection against someone who writes such files on purpose.

**Manifest**, version 1. A protobuf message inside an envelope (magic, version, required features, length, crc32c over
all of it). It has query, generation, uuid, epoch, next file number, the list of files and the cuts. A file entry has
path, size, footer checksum, `(epoch, part)`, level, key bounds, rows, the per-slot bounds, the version and required
features of the data file, its largest block, the **charged size** of its cuts (section 8), the epoch **up to which all
cuts were applied** to its rows (section 4), and its **valid part**. The applied epoch is an optional field: a file
written from fragments does not have it, and then every newer cut counts. Zero cannot stand for that, because the first
epoch is 0: a spill of that epoch may have rows that a later spill of it cuts, and a merge of that epoch has to record
that it applied them.

**Bounds are short.** A user key may have 65,535 bytes, so with exact first and last keys 300 files could already need
37 MiB. An entry therefore keeps at most the first 64 bytes of each. A shortened last key has a mark that means "and
every key that starts like this". The key group and slot stand in the first bytes and are always exact. Above 64
slots, neighbouring slots share one per-slot bound. So bounds may be too wide but never too narrow: a lookup may open
a file for nothing, and a cut or delete mark may stay longer, but no row is missed. The exact keys are in the file's
index.

The valid part says which rows of the file count: a list of slots, each with its key groups. Rows outside it do not
exist for any reader. For a file written from fragments it is "all", or the slots of its kind once windowed slots
have files of their own (8); for a cut file that this process wrote it is "all". For a file taken over at a restore it
is what section 9 computes. For the output of a merge or a split it is what section 8 says. Few different lists occur,
so the manifest keeps them in one table and an entry holds a number. Everything that asks whether two files, or a file
and a cut, overlap uses the valid parts: reads, the order rule, dropping files, forgetting cuts and delete marks.

Every manifest is complete: none depends on another, so release and sweep need no rule for parents. A later form with
a base and changes would be a new required feature and would have to bring such rules.

**Snapshot handle**: a version byte (of the handle; the snapshot's own format version is the level of 10.1), query,
operator, key groups, the snapshot's epoch, the relative manifest path, its length and its crc32c. Operator and key
groups are inside the handle because the snapshot's checksum does not cover its outer fields. `open` and `verify`
compare both, so a snapshot with a widened range or another operator is refused.

**Rules.**

- A reader accepts versions `MIN..=CURRENT`, with a separate pair for data files, manifests and handles. A writer writes
  only `CURRENT`. An unknown version or required feature is a version error, never reported as damage.
- Version 1 is frozen before the first release candidate. A fixture written by that build is committed and read by every
  later build. Until then the version is 0, which no release reads.
- **Every released version stays readable; `MIN` does not rise with a release.** Old files are not rewritten at an
  upgrade, and compaction may never reach the files of idle state. So a checkpoint that the previous release wrote can
  name data files of any earlier version, and ADR 0026 asks us to read that checkpoint. The price is one small decoder
  and one fixture for each version.
- If a version ever has to go, that needs an ADR and two releases. The first rewrites all older files in the background,
  within the limits of section 8, and shows how many are left. The second raises `MIN`. Each file entry has its
  data file's version, so the second release sees at the start (10.1), before it writes anything, whether the
  checkpoint still names an older file. It then refuses and says to run the first release until none is left.
- **That must also end for a query without input,** which runs no epoch and so has no seal that could name the new
  files. In the first of the two releases a finished rewrite therefore counts as a write (3.5), and the driver runs
  epochs without input, at most about one a minute, as long as a rewrite waits or a retained checkpoint names an older
  file. These checkpoints also move the retention on, so the old ones are released in the normal way. "Left" counts the
  older files (data files, manifests and handles) of **all** retained and pinned checkpoints, with the snapshots of
  ended tasks. Their files are rewritten like all others, because they are in the store's version: a start opens the
  handles of all tasks. A restart inside the process that keeps the acks of ended tasks (3.2) does not. So in the first
  of the two releases it keeps them only if the checkpoint names no older data file, manifest or handle; otherwise
  every task runs again from the checkpoint, as at a start. Pinned checkpoints are shown on their own, because only the
  user can let them go. Nothing of this is needed for version 1.
- A wrong checksum is a hard error with the object's name. The start then uses the existing fall-back to an older
  checkpoint.

**Size.** An entry is about 250 bytes. 10 GB in 64 MiB files is about 160 entries plus the recent small files: under
100 KB a commit. A full manifest is fine to about 4,000 files (250 GB in a process; less if the pool is so full that
compaction writes small files, section 8). Version 1 stops there with a named error. **It also stops at 16 MiB of
manifest,** entries, valid parts and cuts together, whichever comes first. The size is known before the bytes are
built, so the seal fails with that error and not for lack of memory. A start whose manifests together would pass a
limit in one process is refused in the read-only check of 10.1, before it writes.

## 7. Reads (question 5)

A handle is a view: its key groups, its slots, its fragments, and the current **version** (the file list of the
newest sealed manifest). Versions are immutable and shared. The last four stay in memory, which gives reads at an
older epoch without storing an epoch in each row.

**Whose rows.** With one SlateDB instance per operator and range, a read cannot meet another operator's rows. In
shared files it can: between two key groups of one slot lie all other slots. So the view enforces it. A lookup outside
its key groups or the slots given to `open` is refused as an engine error. **A slot belongs to one operator for each
key group, live or retired.** `open` refuses if any of its slots, live or retired, is held in either form by a handle
of another operator for one of the same key groups, whichever opened first. Otherwise one operator could retire a slot
that another one uses, read its rows, and cut them away in its first commit. So a caller that gives one slot to two
operators fails at once. A scan is split into one range for each key group and slot given to `open`, and so returns
the same rows as an instance of its own.

**Retired slots stay readable until they are deleted.** `open` gets them, and the idle-epochs branch expects their rows
to be there until the first commit. So `native` adds the cuts for them in the first `commit_epoch` and not in `open`.
Reads do not hide a retired slot by its number: after that commit its rows are missing because the cuts hide them. So
a retirement that did nothing shows.

- **Batched lookups.** Keys come sorted. Order: own fragments, cuts, file bounds, filter, index, block. Missing blocks
  of all keys are collected first; neighbours less than 128 KiB apart become one request; at most 16 requests run at
  once in the process. Newest file first, and a key stops at its first hit.
- **Scans.** A merge over the files that overlap the range, with read-ahead of two blocks a file, as long
  as the pool gives the memory for it. A file that is cut completely in the range is not opened.
- **Memory of a scan.** 200 files with rows of 20 MiB must not mean 200 such rows in memory. Three rules bound it:
  - A row over 16 KiB gets **a block of its own**, and the index marks it as one (6). A merge therefore knows its key
    from the index and reads the value only when it is this row's turn, and never for a row that is hidden by a newer
    one or by a cut. Every other block is at most 32 KiB when decoded.
  - So a normal scan needs one or two small blocks for each overlapping file, its index parts, and **one** large row at
    a time. It asks the pool for that before it opens the files.
  - If the pool refuses, it goes on in **narrow mode**, from a reserve of 16 MiB that the store takes when it opens (a
    file ends when its index reaches 8 MiB, so one index always fits). For each file the scan then keeps only its
    position and the first 64 bytes of its next key, 128 bytes in all, and reads one index and one block at a time.
    Equal beginnings are settled by reading the two full keys. That is slow, but its memory does not grow with the
    size of the rows, and it serves 16,000 files; above that the scan ends with a named error. Only one batch at a time
    uses the reserve, and it is given back **before the batch is handed out**: the scan keeps only the last key that it
    returned and looks its places up again. So two scans of one task cannot wait for each other. Lookups use the
    reserve in the same way, a few keys at a time.
  - A single large row, or its batch, is always asked from the pool, because the caller must hold it anyway. If that is
    refused, the scan ends with the pool's error, as for a write (3.4).
- **Cuts of a read, the one exception.** A lookup or scan needs the cuts that overlap its keys. 256 KiB of them are
  held back for it; more is asked from the pool. If the pool refuses, the read ends with an error that names the pool,
  never with a row that a cut should hide. The same read works again when the pool has memory. Nothing else is promised:
  a merge may make the cuts fewer, but only when one of its rules asks for it (8), and its result counts from the next
  seal that writes. So while the pool stays full, the error can come again, as for a large row. A full pool cannot stop
  a merge that is due, because it runs from its own reserve (T12).
- **Filters.** Bloom filters for lookups; key bounds and per-slot bounds for both. Values are opaque, so there is no
  filter on them.
- **Cache.** One per process, `krishiv.state.blockCacheBytes`, shared with SlateDB's setting. It is reserved from
  krishiv-memory and shrinks when the pool asks. Blocks, index parts and filter parts all count in it. New files put
  their blocks in on write, so fresh state is not read back.

**An honest limit.** 100 million rows of 100 bytes need about 125 MB of filters and 26 MB of index in a 256 MiB cache,
so lookups in 10 GB of cold state cost more than one request until filter parts are cached. An earlier prototype of
ours also had slower scans over many small runs than SlateDB. So reads are measured, not assumed.

## 8. Compaction (question 6)

- **Where.** On background tasks of the process that owns the store, at most two at a time for all queries. A job is a
  function: files and cuts in, files out. Only the writer adds the result, **in the next seal**, so compaction writes no
  manifest.
- **What.** A **run** is all the files that one write cuts from one sorted stream, by size, so no key is in two of
  them. There are three kinds of write: the last one of a seal, with everything that the checkpoint takes from memory,
  of all handles together; one spill, likewise with all that it moves; and one job. All files of a run have the same
  `(epoch, part)`. The epochs of seals rise, a seal has one last write, and the store counts `part` up for each spill
  and never back while the process lives. So two writes from fragments never get the same `(epoch, part)`, and where
  other runs tie, their valid parts share no group of a slot (order rule). The format therefore needs no run number:
  **files with the same `(epoch, part)` whose valid parts share a key group of a slot are one run,** directly or through
  other such files, and its level is the highest of its files. That also holds after a restore from manifests of two
  epochs, where one file of a run may have a smaller valid part or a lower level than the next. **A job always takes
  whole runs**, from up to eight places in `(epoch, part)` order. Runs of single epochs are level 0. Eight of them make
  a run at level 1, eight of those one at level 2, etc.
- **Order rule.** The output takes the place of the newest input in `(epoch, part)` order. An output does not tie with
  an input, because it replaces the run whose place it takes. Two cases tie, and in both the valid parts have no group
  of a slot in common, so no row of one can meet a row of the other: runs of two old processes after a rescale, and the
  two runs of a split or of a write that keeps windowed slots apart (both below). A job is therefore allowed only if no
  run outside it is newer than its oldest input, not newer than its newest input, and shares a key group of the same
  slot with any of its inputs, counting valid parts only. Otherwise an old row could end up beside or above a newer
  one. That is also why a run is never split: an old file merged with one file of a newer run would get the same place
  as the run's other files, and its rows in their key ranges could not be told from theirs. The file entries' bounds
  answer this. It is checked when the job is picked and again when its result is added.
- **The valid part of an output** is the union of its inputs' valid parts, slot by slot ("all" only if an input has
  "all"). It must not become "all" by itself. Otherwise a tied run with groups 0 and 2, merged with an older run of
  group 0, would claim group 1 too, which belongs to another run of its place. With the union, tied runs stay disjoint:
  the order rule allows the job only if a tied run outside it shares no group of a slot with **any** input, so it shares
  none with their union. The two runs of a split get the valid part of their input, each limited to its own slots; for
  an input with "all" these are listed with all key groups.
- **Runs that tie count as one input.** They have the same place, and their valid parts share no group of a slot. Every
  key begins with its group and slot, so the merge reads such runs as one sorted stream: at any key only one of them
  has a valid row, and it changes from one to another at most once for each group and slot. It keeps one block and one
  index part of that stream in memory, however many runs tie, and reads an index part again after a change. So a job
  can take all runs of a place, and the tie then blocks nothing.
- **Windowed files (step B).** A slot counts as windowed once a cut in a later epoch has **the same lower bound as an
  earlier cut of the slot and a higher upper bound**. That is what closing windows looks like, whatever key it starts
  from. The runtime starts at the window end `i64::MIN`, the soak at 0, and neither is the start of the slot. Deleting
  one wide key's rows again has the same upper bound and does not count. The store keeps the last such cut of each slot
  in memory; after a restart it learns this again with the second closed window. From then on the writer
  puts windowed slots into their own files, so that a long-lived state does not keep them alive. Such a write makes two
  runs, like a split (below): the valid part of each lists its slots, with all key groups. The windowed run waits up
  to 64 epochs before it is merged, because it will probably be dropped whole. Files written before that hold both
  kinds, and the order rule blocks jobs that would jump over a newer file of either kind. A mixed file is therefore
  first split by a job of its own into two runs, one with the windowed slots and one with the others. Both keep its
  place, which changes no order.
- **Correctness.** A merge leaves out rows and cuts outside the valid part of their input, so everything in its output
  counts. It applies to each row every newer cut of the version that the job started from, also those in files that are
  not inputs. For cuts up to the newest input it must, because the output is newer than those, so nobody could apply
  them later. For the others it does, so that they can leave (section 4). Its output has the `(epoch, part)` of the
  newest input, so a cut that arrives during the merge still applies to it. Delete marks go when no older file
  overlaps.
- **Adding the result.** At the seal, the order rule must hold and all inputs of the job must still be in the version,
  up to files that a cut covers whole. A cut that arrives while a job runs stays in the version until the job is added
  or given up, also if it covers every file it met, and it applies to the output, which is older than it. So rows
  deleted during the merge cannot come back, and a long job is not lost because one window closed. If an input is
  missing for any other reason, the output is thrown away.
- **Cost.** A byte that lives long is written once per level, and the number of levels follows from the number of
  *files*, about log₈(live bytes / size of one epoch's file), not from the live bytes alone. At 3.5 MB/s, 10 GB and one
  file a second that is 4 levels: about 14 MB/s written and as much read again, plus the first write of 3.5 MB/s.
  Smaller epochs give more levels. Replaced files stay until the epochs that name them are released, which can double
  the stored bytes for a time. Closed windows are mostly not rewritten. These are estimates; T4 measures them.
- **Limits.** Only level-0 files of the last sealed version count, without those that wait to be dropped. The files of
  epochs that are not sealed yet never count, because no job may take them. More than 32: compaction gets both slots
  and a metric shows it. More than 64: the next `seal` waits **before** it adds its own files.
- **Memory of a job.** Every file is created with one request that holds all its bytes: in the `object_store` crate
  only a whole put can be create-only, and a multipart upload always overwrites. So a normal output is built in memory.
  A job has 32 MiB: 16 MiB for the output, up to 1 MiB for each of eight inputs (a compressed piece and its decoded
  block; the files of a run, and runs that tie, are read as one stream, so 600 of them need no more than one file), and
  8 MiB for index, filter and cut parts. With that it writes files of 16 MiB. With very long keys the index can grow as
  fast as the rows, so an output also ends when one of these areas is full. A normal job asks the pool for 48 MiB more
  and then writes files of 64 MiB; if the pool refuses, it stays at 16 MiB, and a later merge joins them.
- **Cuts of a job.** A job needs all newer cuts of the version that overlap its inputs, also from files that are not
  inputs, and there can be far more than fit in memory. It asks the pool for them. If the pool refuses, it does not
  hold them all:
  - a job whose inputs all go up to a level below the top then only moves them up, unread, and leaves the cuts to a
    later job;
  - any other job works in **spans of keys**. For the rows, 32 MiB are then 12 MiB for the output, 6 MiB for the inputs,
    4 MiB for cuts, and the rest for index, filter and cut parts. For each span it reads the cut pieces that can matter,
    by their slots and key groups, one file at a time, and keeps **for each key only the newest cut that hides it**:
    where cuts overlap, they are divided at their bounds, and the older one goes. That is enough, because a row is
    hidden if any newer cut covers it. The span ends where the 4 MiB are full. Cuts that older files still need are
    first copied, piece by piece, into files of their own.

  However many cuts overlap one key, they leave one piece there, with two bounds of at most 64 KiB each. So every span
  has room for at least one piece and goes past its start, every job ends within its 32 MiB, and its output has all of
  them applied, as section 4 needs it. The price is time: **each span reads the matching pieces again.** A span is as
  long as 4 MiB of cuts allow, so the bytes read grow with the cuts twice, once by their size and once by the number of
  spans. At the limit of the rule for applying below, that is slow, but it ends: with a full pool, more than 256 MiB of
  cuts that count and bounds alike in their first 32 bytes, one seal waited 395 s and read 49 GB (measured once, debug
  build, files in memory), and every row was right afterwards. T1 has this case.
- **Rows larger than a job's memory.** A row over 16 KiB is alone in its block (6), and the merge knows its key from
  the index. So the merge never decodes such a block: it copies the stored bytes in pieces of at most 1 MiB, and
  computes the block's checksum on the way. If the output with this row does not fit in the 16 MiB, it is **uploaded in
  parts** of 8 MiB from the same memory, and ends at 64 MiB or after the row that passes it. The file's checksum is
  computed as it goes, and the footer comes last anyway. So a job needs its 32 MiB for rows of any size, and every job
  that the order rule allows can run, at every level. An upload in parts replaces an existing object, but here none can
  exist: the name has this store's own uuid and a number that is used once. A wrong checksum, an error or an unclear
  answer at the end fails the job, the upload is given up, and the next try has a new name. A killed process can leave
  parts in a remote store that no listing shows; the documentation asks for a bucket rule that removes them, as SlateDB
  needs it too.
- **The wait always ends.** The waiting seal does not depend on another seal: it takes finished results into the
  version it is building, starts the next job on that version, and goes on when at most 64 are left. For its job it
  takes the oldest level-0 **runs** in order, from up to eight places and of each place all runs that tie there, for as
  long as the order rule allows it, and never a part of a run; here also runs that otherwise wait to be dropped, if they
  lie between. The rule does not always allow two. After a rescale an old level-0
  run of A may be followed by a level-1 run of B and then by newer level-0 runs with both; A's run must not be
  merged past B's. **If fewer than two places fit together, the level-0 runs of the oldest place move to level 1 as they
  are, with all their files,** without being read. A
  level is only a mark for choosing jobs, readers go by `(epoch, part)`, so that changes no order and is always
  allowed. Each step leaves at least one level-0 file less, so the wait ends. It goes before other queries' jobs, and
  the 32 MiB of one job are reserved when the store opens, so neither waiting writes nor the rest of the engine can
  take them. It needs no more than that, also with very large rows. So one epoch may write any number of files: its own
  seal goes through, and the next one waits until compaction has caught up.
- **Higher levels cannot get stuck either.** If the order rule blocks every job of a level that has more than 16 runs,
  the job takes consecutive places of **any** level, up to eight, from the oldest run of that level on, and **of each
  place all runs that tie there**. So no run outside lies between the inputs or ties with one of them, and the rule
  always allows it, however many files or runs a place has. Taking only some runs of a place would not do: after a
  rescale an old run with eight groups can lie before eight tied runs with one group each, and the one left out would
  overlap the old run and tie with the output. At least two runs go in, if necessary from one place alone (only a job
  that applies cuts may take a single one). If a running job holds one of them, this job waits until that one ends.
  The output gets the highest level among them, so each such job leaves fewer runs.
- **Cut files get jobs of their own.** A query may delete long ranges for days and write no row. Its cuts then stand
  in cut files, all still needed as long as one old file overlaps them, and no level fills up. Two rules keep their
  number and size small:
  - **Size.** Both rules count what a cut file takes **in an output**, not what it takes now. An output has cuts of
    several inputs, and none may reach into another's key groups. So a cut over many key groups is written there once
    for each separate group range that it keeps, each time with its bounds. The new cut file then has the valid part
    "all": it has no rows, so it cannot tie with anything. The size is therefore the **charged size** of its cuts, times
    the largest number of separate group ranges that a slot has in the file's valid part. Both numbers are in the
    manifest. The charged size is an upper bound of the encoded bytes: each cut counts as if it stood in a piece of its
    own, with its two bounds, 32 bytes for its other fields at their longest, 4 for the piece's checksum and 24 for
    the piece's index entry, which is more than its five numbers (6) can take. Pieces of cuts are never compressed. So
    the sum does not depend on how cuts are packed, and the sizes of several files add up. For a file that this process
    wrote the factor is 1. Only a rescale makes it larger.
  - **Joining.** An output of 16 MiB keeps 64 KiB for its header, its footer and the fixed parts of its index;
    the rest is for the charged sizes. A cut file is **small** if its size is less than **half of that rest**. When
    there are eight small ones, a job joins the smallest first, as many as fit into the rest, up to eight. **Two always
    fit,** as complete encoded files and in the memory that every job has, so each such job leaves at least one small
    file less. It needs no
    row file and is always allowed, because every cut keeps its own `(epoch, part)`. Cuts that no older file needs, and
    cuts that a newer and wider one covers, are left out. If more than 64 **small** cut files stand in the version, the
    next `seal` waits and joins; this wait ends, because two of them can always be joined. Larger cut files do not
    count here. No joining would make them fewer, so a wait for that might never end. Their bytes are limited by the
    next rule, and with that their number.
  - **Applying.** This counts the cuts of **all** files, also of those with rows: a query that writes one row an epoch
    makes no cut file at all, and its cuts would otherwise grow without a limit. A file counts as long as an older file
    that overlaps it has not had its cuts applied. If these sizes together are more than 64 MiB, and more than a tenth
    of the bytes of those older files, a job rewrites the place whose files have the oldest "applied" epoch (section 4),
    and of those the oldest: **all runs that tie there**, even if it is only one. Each such job reads all the cuts, so
    the places **directly after it** go with it if they need cuts too, are in no other job and have no files of windows:
    together at most 1,024 files, and at most 64 MiB in those after the first. Nothing outside lies between them, and the
    output gets their highest level, so the order rule always allows it. The next places follow, each once. After the last
    one no older file needs these cuts, and they leave. If the cuts pass four times both numbers, the next `seal` waits
    for such jobs until they are below that again. Each job rewrites at least one more place, and their number is
    finite, so this wait ends as well.
  So each such rewrite is paid for by at least a tenth of its size in new cuts, and the number of files stays
  bounded by the live rows, also if a query only deletes. After a rescale the factor can bring one such rewrite earlier
  than the bytes alone would. It happens once, because the cuts are gone after it.
- **Whose memory.** A job runs in the 32 MiB of **its own store**, so a store has at most one job at a time, and two
  slots always belong to two stores. A waiting seal's job uses the same 32 MiB: it waits for a running job of its store
  first, whose result it can take. So no job runs on memory that nobody counts. The requests in flight, at most 16 in
  the process, are counted with the job or read that sent them.
- **Large jobs.** A job at the top level can rewrite the whole state, 10 GB in one job of some minutes. Only one job
  with more than 1 GB of input runs at a time, so the other slot stays free for level 0. A waiting seal's job
  needs no slot. If a run of level 0 is an input of a running job, it no longer counts
  in the limit of 64, because the wait could do nothing for it.
- **Failure.** A failed job is tried again with new file names, and by itself never fails the query. Only when a seal
  waits for it and it has failed three times in a row does the seal fail, with the job's error.

## 9. Recovery and rescaling (question 7)

**Restart.** Read the checkpoint, read the manifests it names (one in a single process), **check the files**, build the
version, and give each handle its view. Nothing is copied or written before the first seal.

**The check** is the product's `verify`, the same for both stores. `Structure` reads size, footer (with version and
required features) and index of every file: about 160 files for 10 GB, each once, although 600 snapshots name them.
The index parts stay in the cache. After an unexplained crash the start asks for `Full`, which reads every byte. A
`Structure` start that may fall back owes a `Full` check in the background, and its files are pinned against release
until it ends. Recovery is measured with this check, from process start to the first committed epoch, because filters
load on first use.

**Memory of the check, the open and the sweep.** `verify` asks the pool for 7 MiB for each file that it checks at once,
at most eight. If the pool refuses, it takes the files one by one in the 16 MiB reserve of the narrow reads (7). `Full`
asks for a large row in addition, and a refusal is the pool's error, never damage. A manifest's length is in the
snapshot handle, so it is asked from the pool **before** the manifest is read, and manifests are read one at a time.
What stays of them, the file entries, is counted as in 3.4. A sweep keeps of each retained manifest only the names of
its files. If the pool refuses, the sweep ends without a delete and comes again later.

**A start that the pool refuses** fails with the pool's error. In the read-only check (10.1), which reads the newest
checkpoint's manifests and footers, that is before it writes. `verify`, an older checkpoint after a fall-back and the
open come after the start entry, as today, because only the start that owns the log may judge the state. A refusal
there has already fenced the old process off. It is no damage, so the start does not fall back because of it, an owed
`Full` check stays owed, and the next start with enough memory goes on from the same checkpoint.

**Rescale.** Files are not split by key group. A new handle takes the parts of all snapshots that cover its groups;
the file list is the union. Within one process a new partition count is only new views. Between workers, two may read
the same old file, and each rewrites its own part at its next compaction.

**Whose part of a file.** Key groups alone do not say it. Let operators A and B share a file, and let their groups 0
to 9 move to different workers. If A's worker kept the file for "groups 0 to 9", it would also keep B's old rows. B's
worker may later delete such a row, and compact the row and its delete mark away. A second rescale that brings both
together would then return the row from A's list. So each handle takes over, from its snapshot's manifest, only

```text
valid part in that manifest  ∩  (slots given to open) × (groups of the snapshot ∩ groups of the handle)
```

The new valid part of a file is the union of this over all handles of the process, and it can only shrink from one
restore to the next. Cuts are limited in the same way; those in a cut block follow their file. If two manifests name
the same file, it becomes one entry with both parts. An operator that has left the plan opens no handle, so no
reader sees its rows any more.

All snapshots must come from one checkpoint. None may be newer than it; an older one is right, because its part did
not change since. The state is entered at the checkpoint's epoch.

**Damage** in a shared file hits many partitions at once, and an older checkpoint often names the same file. Then
falling back does not help, and the start says so. This is a real disadvantage of sharing. SlateDB has it too, for files
that live long.

## 10. Both stores, and moving between them (question 8)

### 10.1 One choice per query

- `krishiv.state.store` = `slatedb` or `native`, read when the query first starts.
- The checkpoint records the store: every snapshot has its backend name. All must be equal; a mix is an error.
- A restart takes the store from the checkpoint. If the setting is not given, a new default in a later release therefore
  changes nothing for a running query. If it is given and differs, the start is refused before anything is opened or
  written: `KRISHIV_STATE_STORE_MISMATCH`, with both names, the checkpoint and the two ways out (remove the setting, or
  start again with a new checkpoint location). A build without the store refuses too.
- Before the first checkpoint there is no state, so the setting still decides.

**What this changes in the start.** Today `QueryState::choose` runs without the checkpoint, and `recovery::start`
compares one state format version before it looks at backend names. New order: read the newest readable checkpoint
without writing, take the store from it, choose, **check the formats**, and only then run the start. The generation
record, which has the state format version, records the store beside it, and the checks for a downgrade and for the
writer token compare versions of the same store only. Old records mean `slatedb`. The record refuses unknown fields, so
the field belongs to the record version and checkpoint level that the release limit brings (below); both have to be in
the same release.

**One number stands for everything a store writes.** `WriterClaim::check_format` compares one number, but `native` has
three versions (handle, manifest, data file) and required features. If only the data file's version rose,
`stateFormatUpgrade=refuse` would let the new build start, and the previous one could not come back. So the format
version of `native`, in the generation record and in every snapshot, is a **format level**: it goes up by one with each
change of any of the three versions, and with each required feature that a build may write for the first time. The
format page lists what each level contains. A test compares that list with the constants of the code and fails if one
changed and the level did not.

**The query's own files need such a number too, for both stores.** The start entry gets a new record version here, and
the checkpoint gets the release limit (5.2). An earlier build refuses newer versions and unknown fields, so it cannot
come back after that, although the state format of SlateDB has not changed. Today `check_format` would not notice it. So
there is a second number, the **checkpoint level**. It goes up with each change of a log entry, a checkpoint, a
generation or restore record, an epoch record or cut, a commit marker, the metadata or a source or sink log that the
previous build cannot read. The start entry **and the generation record** have it; none means level 1, all builds until
now. A start takes the highest level among all generation records, the start entries it reads and the newest
checkpoint, whose own version shows one too. The start entry alone is not enough: a later start reads the log only from
a hint on, and the entry may lie before that. It is needed for a start that died before it wrote its generation record.
The hint passes such an entry only after a later generation's checkpoint, and that generation has a record.
`check_format` compares **both** numbers before the start writes anything, also a generation record: the checkpoint
level always, the state's level for the same store. With `stateFormatUpgrade=refuse`, which is the default with a writer
token, either one is enough to refuse, and the error names which. The same kind of test as above compares the list with
the constants of the code. This check must come **in the same change as the first new field**, so with the release limit
and not later with the setting. The formats of the checkpoint that change get new version numbers, so that an old build
reports a version and not damage.

**Operator actions write into the log too,** a fence and a seal, and they run without a start and without this check.
Today one version number covers every kind of log entry. A fence from a new build would then carry the new number, and
the previous build could no longer read the log, although no start had agreed to the upgrade. So **each kind of entry
has its own version**, and an entry is written with the lowest one that can hold it. Fences and seals do not change
here and stay at version 1. If one of them ever has to change, the operator action must first make the same comparison
as a start, with the same setting, and refuse before it writes. A test reads a fence and a seal of this build and
expects version 1. Reading is not permission to start: a sealed log refuses every start, of any build.

**Formats are checked before the start writes.** Today the start creates its entry, which fences the old process off,
and opens state files only after that. A build that cannot read the state would so stop a query that was running well.
The new check is part of the start's read-only half, and each store implements it:

- `native` reads the state manifests that the chosen checkpoint names, one for each process that wrote it. Their
  envelope has the manifest's version and features. Then it reads **the footer of every data file** in them, up to 32
  at a time, because the file itself decides which version it has, not what the manifest repeats. That is about 160
  small reads for 10 GB, and they are not extra: `verify` gets the footers from memory afterwards. An unknown version
  or required feature in any of them is the version error, and nothing was written.
- SlateDB: the format version in the snapshot is compared first, then the version fields of the files themselves. That,
  a checksum for SlateDB's manifests, the check of a clone and the sweep of its instances concern only the default
  store. They have a document of their own, `slatedb-checks.md` (branch `p4/slatedb-checks`), which is reviewed
  separately. `native` does not depend on it.

If another process adds a checkpoint in between, the start finds its slot in the log taken and begins again, with this
check. A manifest that is damaged here is no version error: the start goes on, and `verify` and the fall-back handle
it. A footer whose checksum holds and whose version or required features this build does not know is **always the
version error, never damage**, also in `verify` and in a fall-back, so no start falls back past it. A footer that this
build can read but that differs from the file entry is damage. If the start then falls back, the older checkpoint is
checked in the same way, but by then the start entry exists. An older checkpoint in a newer format cannot come from
normal use, because the older build would have refused to run after it.

### 10.2 What moves over

Files do not: neither store reads the other's. Opening a SlateDB checkpoint with `native`, or the reverse, is the
refusal above. Nothing is converted silently.

**Converting a stopped query** is feasible but not part of this work. Both stores hold the same keys and values, so the
tool scans each operator and key-group range, `put`s into the new store, and calls `commit_epoch` and then `seal`. It
also needs: a read-only open, because SlateDB's `open` makes a clone and so writes into the old root; and a new root
that a restart accepts, with the checkpoint, the epoch's record (settings), the generation and restore records (source
identities) and the fencing history. At the end it compares row counts and a checksum over all rows. The old root stays
as the way back. Cost: about 5 lane-days.

### 10.3 Life of the store that is not chosen

"Release 1" is the first release with both stores, "release 2" the next minor release.

| | New query, no setting | New query, setting names the other store | Restart of a query on the other store |
|---|---|---|---|
| Release 1 | default store | works, with a warning that release 2 removes it | works, same warning |
| Release 2 | default store | refused: `KRISHIV_STATE_STORE_REMOVED` | refused with the same error before anything is written |

The error names the store and the checkpoint. The safe way on is to finish the query on release 1. Starting again with a
new checkpoint location is right **only if** the sources still have all their input and the output can be emptied first.
Otherwise input is missing or output appears twice, and the error text must say so. For such a query there is **no
upgrade without loss unless the converter exists**. If SlateDB is the store that goes, this also holds for queries
started before release 1.

**This is an exception to ADR 0026.** Release N must read what N−1 wrote, and release 2 will not read the removed store.
The exception has to be recorded in an ADR and in the notes of release 1. If queries on the fallback must survive the
upgrade, the converter is needed, and it has to ship in release 1, because release 2 can no longer read the old files.

**Built so that it can be removed.** These rules hold from the first line of code:

- Everything of one store is in its own directory (`src/slate/`, `src/native/`) behind its own build feature. They share
  only the trait, the key helpers and the cache setting.
- Outside the crate, one place names the stores: `QueryState::choose`. No operator, no coordinator code and no shared
  test asks which store it runs on.
- A test builds and runs the crate with each feature alone. Today that would prove nothing: `test-store` turns `slatedb`
  on, and the crate's own tests, `krishiv-stream` and `krishiv-sim` use it. These features are split first (½ day,
  section 12).
- Tests take the store as a parameter. Tests of one store only are in its directory.
- Settings of one store carry its name (`krishiv.state.native.*`).

**Removing it** then means: delete its directory, tests, benches, fixtures, build feature and dependencies; reduce
`choose` to one case; keep the old name for ever in a list of removed stores, for the error; keep `krishiv.state.store`
as a known setting for one more release; update the documentation. A last test opens a release 1 checkpoint of the
removed store and expects the error. Size: 1½ lane-days, and ½ more if SlateDB goes, for its three settings.

### 10.4 What it costs to support both

| Item | Once | Each release with both |
|---|---|---|
| Setting, start order, refusal, warning, docs (B8) | 3½ days | – |
| Tests of section 13 for both | 1 day | about 1 day, and twice the machine time |
| Upgrade fixtures, one per store | ½ day | with each layout change, tested on both |
| Format changes | – | two version counters; SlateDB's changes when its version does, which we do not control |
| Bugs, tuning, metrics, support | – | about 1 to 2 days |
| Removal | 1½ to 2 days | – |

So about 7 days once and 2 to 3 for the one release. Fixes for the fallback in that release are limited to wrong
results, lost state and crashes.

## 11. How others do it

No code was or will be copied. Ideas come from public documents.

| System | Sharing (1) | Range delete (2) | Release and clean-up (3) | Licence |
|---|---|---|---|---|
| RisingWave Hummock [[1]][h1] [[2]][h2] [[3]][h3] | One buffer per worker node, "so as to reduce SST number". A file can hold several tables. An epoch commits after all nodes have uploaded | *Table watermarks*, "a lighter weight range delete": keys below are invisible and removed by compaction | A central manager pins versions, a vacuum task deletes, and a full scan with a retention time finds orphans | Apache-2.0 |
| Flink ForSt [[4]][f1] [[5]][f2] | No: one RocksDB-based store per operator subtask. A checkpoint reuses the files in place | Expired entries are dropped during compaction; range deletes cut key groups at a rescale | File ownership moves to the job manager once a checkpoint uses the file | Apache-2.0 |
| Feldera [[6]][d1] [[7]][d2] | No: each large batch is its own file, per worker thread | A merge can drop rows that no longer influence results | Keeps the newest checkpoint and deletes the older one with the files only it uses | MIT, except the enterprise parts |

From Hummock we take the node-wide buffer and the watermark idea, from ForSt files that checkpoints reuse in place.
Unlike them we have no central metadata service: the query's own checkpoint is the commit, and clean-up follows from
what it names, without a retention time. We found no public text on how Feldera's clean-up handles two writers.

## 12. Work split

### 12.1 Step A: the small version, two lanes

New directory `src/native/`. The border is fixed by one shared pull request on day 1: `types.rs` (file entry, cut,
version, fragment), the signatures below, and a simple in-memory version of each, so that both lanes can test alone.

| Lane F: files | Lane C: commits |
|---|---|
| `file/{block,filter,index,writer,reader}.rs`, `read.rs`, `cache.rs`, `merge.rs`, `verify.rs` | `handle.rs`, `buffer.rs`, `seal.rs`, `manifest.rs`, `version.rs`, `release.rs`, `sweep.rs`, `open.rs`; `seal` in the trait, `krishiv-stream` hook, `krishiv-sim` and soak changes |
| `write(sorted fragments) -> file entries` | takes the entries into the manifest |
| `get(version, keys)`, `scan(version, range)` | owns the version and the fragments, and overlays them |
| `pick(version) -> job`, `merge(job) -> file entries` | starts jobs and adds results at the next seal |

`types.rs` changes only with both lanes' agreement. Nobody else edits `backend.rs`.

| Part of A | Lane | Size |
|---|---|---|
| Border, trait change | both | 1 + 1 |
| Files, filter, index, cut block, damage tests | F | 2 |
| Lookups, scans with bounded memory, simple cache | F | 2 |
| Merge and simple compaction (needed: without it a soak reads ever more files), large rows copied in pieces | F | 2 |
| `verify` with both depths, each file once, pins | F | 1 |
| Buffers, fragments, seal, manifest | C | 1½ |
| `seal` in the write lane, ended tasks; `flush` in the operators | C | 1½ |
| Open, exact restart, in-process rescale, valid parts, release, sweep | C | 2 |
| Release limit in the checkpoint and in the start check, checkpoints without one, checkpoint level, reading the log by number; syncs of directories and of an earlier build's files | C | 2½ |
| Conformance, crash sweep, two writers, soak adapter | C, F helps | 1½ |
| Fixes, first 10-minute run | both | ½ + ½ |
| **Total** | | **19: F about 9½, C about 9½** |

**Preparation, needed for both stores, 3½ days, a third lane:** the four additions to `BeneathStore`, the random
staging names, the syncs above the anchor and the confined handle for the state store (2, see 5.1 and 5.3; lane C
starts on the plain local store behind the same trait); split the test features (½); make the soak count and check
correctly (1). Today it assigns requests to q8 by the path `state/8/`, throws scan results away and does not compare
lookups. Each query gets its own root and counter, and all results are compared with a reference outside the timed
part. **Each state gets its own slot.** Today both states of q8 use slot 0. With one instance per operator that is
harmless, but in shared files persons and auctions would mix, and an auction scan would return the person. The slots
must differ in keys, scans, deletes and `open`, and in the same way for both stores. The idle-epoch bench has one slot
for all its operators too.

A leaves out: files of their own for windowed slots, the jobs for cut files, the waiting seal, shrinking under pool
pressure, several workers, and the upgrade fixture. Without the first, windowed rows are merged like all others, which
costs writes and changes no result. In every other case that A cannot handle it refuses with an error.

### 12.2 Step B: up to a release

`native` ships in release 1 as the default or as the fallback. So its format must be final and its tests complete in
both cases, and most of step B does not depend on the comparison. Only B2 and B3 can be cut to their limits if it is
the fallback; that saves about 3 days.

| # | Part | Size | Depends on |
|---|---|---|---|
| B1 | Final format review and freeze, version 1 fixture, version tests, format page | 2 | A |
| B2 | Compaction policy: windowed files, limits, back-pressure, metrics | 3 | A |
| B3 | Reads: cached filter and index parts, read-ahead, request limits | 2 | A |
| B4 | The limits on files, cuts and manifest bytes, tested with 4,000 files and with the longest keys | 1 | B1's field list |
| B5 | Memory: reservations, shrinking, spill under pressure | 2 | A |
| B6 | Rescale and restart through real queries, several manifests, the seal request to several workers | 2½ | A |
| B7 | Faults: disk full, slow and failing store, real S3-compatible store | 2 | A |
| B8 | Setting, new start order, format check before the first write, store name in the generation record, checks per store, refusal, warning, documentation | 3½ | – |
| B9 | The full test scope of section 13 for **both** stores, the repeated comparison (14), and fixes | 6 | all |
| **Total** | | **24** | |

**In parallel:** three groups touch different files: B2 + B3 (`merge`, `read`, `cache`), B1 + B4 + B6 (`manifest`,
`version`, `open`), and B5 + B8 (`buffer`, `krishiv-stream`). B7 is tests and goes to the lane that is free first. Three
lanes finish B1 to B8 in about 6 days. B9 needs a quiet machine and does not get shorter with more lanes. Not in this
list: compaction on other workers, the converter (5 days), and the removal (1½ to 2 days, in release 2).

**Needed from the runtime, for both stores:** T5 and T6 use real queries. Three things are missing, and without them
the tests cannot run for either store. None of them is in the sizes above.

1. Restoring operator state. On main, `query::run_generation` and the local checkpoint writer refuse it. It is being
   built on another branch.
2. Falling back to an older checkpoint. Refused on main and on that branch.
3. **Changing the number of partitions at a restart.** Both branches always take the checkpoint's number
   (`StateStart::partitions`) and look for a snapshot with exactly the same key groups (`snapshot_of`). The runtime
   needs an explicit way to ask for a new number, must claim instances and memory for it, give each `open` all
   snapshots that overlap its groups, and write the new number into the next checkpoint. **Before it picks them, it
   checks the whole checkpoint:** for every operator with a stored state layout, the snapshots together must cover all
   key groups, each exactly once. Otherwise the start is refused, with the operator and the groups, before anything is
   opened or written. Today the search for exactly the same groups finds a missing snapshot. A search for overlaps does
   not: a range inside the gap would get an empty list, and `open` takes that as a new state. An empty list is
   therefore only allowed for an operator that the checkpoint does not name. The check also runs when the number stays
   the same.
   `spark.sql.shuffle.partitions` should not be that way: Spark keeps the checkpoint's value at a restart.

## 13. Tests that both stores must pass

The same list for the default and for the fallback, on the build that is to be released. "Rows equal" means equal to the
memory backend.

| # | Test | Pass |
|---|---|---|
| T1 | Conformance suite and the random-operations model | all cases, no exclusions. Includes two operators in one store whose lookups and scans never see each other's rows; a slot that becomes windowed between two compactions, once with the lower bound of the runtime's eviction (`StatePlace::expired`) and once with the soak's: from then on its rows are in files of their own (`native`); a run of eight overlapping files merged with one older file; two tasks that end in successive `EpochOnly` epochs; a spill cut away before each seal, 1,000 times, after which no more files are there than the manifests name; reads of the last four epochs during a sweep with a retention of one; two operators that ask for the same slot are refused, also if one of them only retires it, in both orders (`native`); a range delete to the end of slot 65,535 and of a slot whose user keys are all `0xFF`; a range delete whose lower bound is longer than a key, also one of 20 MiB and one all `0xFF`: it deletes the same rows as in the memory store; one whose upper bound has 20 MiB, and one whose upper bound is longer than a key and all `0xFF`, with rows of the longest keys just below and above: the same rows go as in the memory backend, and every seal ends while other users hold the rest of the pool; an empty range delete and a reversed one, inside a slot and from slot 2 to slot 1: no row goes; a checkpoint whose last write needs several files, then eight like it, merged: rows equal, no file of a run is left behind, also after a restore from two manifests, where the older one names a file of the run that the newer one has dropped and gives the others a lower level (`native`); one file with long-lived rows, then 100,000 epochs that only delete separate ranges with long bounds: never more files than the limits of section 8 allow, rows equal (`native`); 65 cut files of 15 MiB with separate cuts that do not compress, over 12 GiB of older rows (sizes and limits scaled down together), then 65 of 7 MiB, and then 65 of 7 MiB taken over with a valid part of 20 separate group ranges, each cut over all of them, while other users hold all the rest of the pool: every seal ends (`native`); on local disk SlateDB's collector over 1,000 manifests: at most the ones it must keep are left, and a writer that slept meanwhile fails; one epoch with 200 spilled files, then ten small ones, while other users hold all the rest of the pool, once with small rows and once with rows of 20 MiB: every seal ends, and at most 64 level-0 files are left before the last one adds its own (`native`); 300 files with keys of 65,535 bytes that differ only at the end, cuts with bounds as long, and 200 slots: rows equal, the manifest under 1 MiB (`native`); a handle that commits *n+1* before `seal(n)` ends, and then nobody writes: `seal(n+1)` holds its rows; 200 overlapping spilled files with rows of 20 MiB, scanned while the pool gives room for one such row only, and two such scans at once in one task: rows equal, the pool's limit kept, both end (`native`); 20 keys with incompressible rows of 20 MiB, each written again 300 times, while other users hold the rest of the pool: rows equal, never more than 100 files in the version after compaction has caught up, and jobs above level 0 have run (`native`); a retired slot: its rows are there before the first commit and gone after it, **also when the next `open` names the slot as live again**, and after compaction no data file holds a row of it (SlateDB: the same `open`, and a scan of the database without the slot check); after a rescale an old level-0 file, a level-1 file of another group and 70 newer level-0 files of both: the next seal ends, rows equal (`native`); 70 cut files each just under the limit for small ones, once with few cuts whose bounds are 65,535 random bytes and once with many short ones, while other users hold the rest of the pool: every seal ends, and no output is over 16 MiB (`native`); in epoch 0 a spill with rows, then a range delete over them and a second spill: the rows stay deleted in reads, after the seal, after a merge and after a restart (`native`); more than 4 MiB of overlapping cuts with long bounds over one key, a full pool and a waiting seal: the job and the seal end, rows equal (`native`); 2,000 epochs that each write one short row and cuts with long bounds in one slot, over an old file of the same slot: the cuts are applied, the number of files stays within the limits of section 8, rows equal (`native`); one first write of 70 files in one run, then an older and a newer run beside it: the next seal ends, all 70 files have one level, rows equal (`native`); a row of 50 MiB and two of 20 MiB, spilled and sealed while other users hold the rest of the pool: the pool's limit kept, and each file is one create request (`native`); the 4,001st file, and a manifest over 16 MiB: the seal fails with the named error and writes no manifest (`native`) |
| T2 | Crash at every await and every object-store request, before and after it, in a commit, seal, release, compaction, restore and sweep; several handles, one of them an epoch ahead with a spill; a task that has ended two checkpoints before, and one that ended in an epoch without a checkpoint, with more cuts than a manifest holds, already spilled; an epoch that aligns with a newly ended split and new late rows while the seal of the one before is held back, then a crash after that one's checkpoint; one task ends, two more checkpoints, a release, a restart; the same with a restart inside the process after the first of them, then two more checkpoints, a release, a sweep and a restart of the process, also for a task that ended in an epoch without a checkpoint; a seal that waits for compaction; a process that starts after an earlier one has removed old checkpoints, writes one checkpoint and is then idle: its first sweep ends and deletes, also if the earlier process removes the checkpoint at its limit *r* while that sweep reads; a process killed in the middle of a local create, for a spill, a compaction output (also one uploaded in parts) and a manifest; a local create that is held before its link or rename while a sweep removes its staging file and another create of the same name begins: the first one fails and publishes nothing; a clone that writes its pin into an older parent while the sweep runs; a worker that is lost while its seal runs, an answer to a seal that comes after the next generation has begun, and a worker that has only ended tasks left; a sweep for which one worker does not answer, and one in which a worker still reads an older file: it deletes nothing that could be needed; first start and restart | rows equal, no input skipped or read twice, no named file missing. Garbage is gone in bounded time: `native`, after the next generation's first complete sweep; SlateDB, after the first sweep that follows the release of the last checkpoint that needs the instance, itself or through a clone, because its sweep keeps or deletes whole instances. The test goes on until then, and it looks at the directory itself, because the store's listing hides staging files. A staging file goes in the first sweep after it is an hour old; the test sets a shorter time |
| T3 | Two writers: the old one wakes at every step and writes, commits, releases and sweeps, also while the new one falls back to an older checkpoint and removes checkpoints itself; again with a larger `minEpochsToRetain` at each restart; again with a background `Full` check that takes longer than the retention and then finds damage; again with a store whose listings leave out entries that are added or removed while the listing runs, during a fall-back and a sweep; a sweep that stops after choosing its first number, while its own process adds a checkpoint, a new one falls back below both, takes over an old file, writes two checkpoints and removes the ones before: the sweep deletes nothing; again with a SlateDB root of an earlier build whose old process has a delete waiting: the start takes the newest checkpoint, and refuses if that one is damaged; again with the two newest checkpoints both unreadable: refused, nothing written | the new one's rows equal and no file of it deleted; the old one fails |
| T4 | 6 hours, 600 instances, q5 and q8, a commit every second | event latency p99 under 1 s, no stall over 10 s, stored bytes at hour 6 at most 1.25 × hour 2, memory at most 1.10 × |
| T5 | 10 GB recovery through a real query, killed at six points (random, before the first state write, after the checkpoint, before the sink commit, during compaction, during a recovery) | output rows exact, ready within 30 s, also after nine restarts in a row |
| T6 | Rescale up and down (200 → 64 → 333) through a real query, also from an older checkpoint; with an ended task and an idle worker, so with snapshots of older epochs; a snapshot newer than the checkpoint; a checkpoint that lacks one snapshot of an operator, one that lacks all of them, and one with two that overlap, each with the old number and with one whose ranges lie inside the gap. Two operators that share files: their groups go to different workers, one deletes rows and compacts, then both come together again. Two manifests with 4,096 cuts each that do not join, and rows written after those cuts: the first seal, without new writes, then a compaction and a restart (`native`). Two runs that tie, one with groups 0 and 2 and one with group 1, and an older run of group 0: the older one is merged with the first, then both with the second, rows equal after each (`native`). An older run with eight groups before eight runs that tie with one group each, and more than 16 runs at that level: compaction gets on (`native`). Manifests that are each within the limits and together over 4,000 files, or over 16 MiB, for one process (`native`) | after each restart the open handles and the next checkpoint have the new number of key group ranges, so the test cannot pass without a rescale; rows equal, no deleted row comes back; the newer snapshot, the incomplete checkpoints and the manifests over a limit refused, nothing written |
| T7 | Upgrade: a fixture of every released format (from the second release on), one of idle state that went through all of them without a rewrite, so that its newest checkpoint names files of the first; of the release candidate; an unknown newer version, and an unknown required feature (where the store has them), each in the manifest and in a data file (for SlateDB in its manifest and an SST, under a snapshot version that this build knows), with `Structure` and with `Full`, while the old process still runs; a build in which only the data file's version, or only a required feature, is newer, started with a writer token and with `stateFormatUpgrade=refuse` (`native`); a checkpoint of the build before the checkpoint level, with the state format unchanged, started in the same way, for each store; in a build that retires a version, a query that never gets input, with one ended task and one pinned checkpoint, once with a restart inside the process: the number of older files falls to those of the pinned one, to zero after it is let go, and the next build then starts (`native`, from the first retirement on). What an operator action of this build writes, into a log that only the build before has used: that build **reads** a fence and a seal of this one; after the fence it still starts, with the new writer token; after the seal it refuses with the error "the log is sealed", as for a seal of its own, and not with "unreadable" or a version error | all read; named version error for the unknown ones, and the upgrade refused for the last two; in each of these cases nothing written, and the old process goes on |
| T8 | Disk full, during each kind of write: the store's own files, and the query's files that both stores share (log entry, epoch record, checkpoint) | last checkpoint usable, and after space is freed the query goes on or restarts from it, rows equal. **Shared files, with either store:** the create fails for good (5.3), the query ends with an error; for a checkpoint that is after SlateDB has committed. The restart takes the newest checkpoint that is there: as a rule the one before, but the failed one if its file had its name already and only the directory sync failed, and the restart could sync it (5.3). **The store's files:** `native`: an error with "no storage space" and the path in its chain of causes, also when the system words it differently ("No space left on device"). SlateDB: its commit waits and then goes on, and a warning with the same text comes within 30 s and then once a minute |
| T9 | Slow store: ten times the delay for 5 minutes, and single requests of 60 s | no wrong rows, bounded memory, catches up after it |
| T10 | Failing store: 1 % and 20 % errors, a 5-minute outage, writes that succeed but answer with an error; on local files a file sync that fails, and a directory sync that fails after the link or rename, for each kind of file in the checkpoint root and each kind of write (exclusive create, overwriting put, multipart upload; for SlateDB an SST under and over the size at which it changes to multipart), then a power loss at once, and again after a restart and one more checkpoint; a fence, a seal and a fence over a damaged entry whose directory sync fails: the action fails, and once a second call has answered with success, a power loss does not take the entry back; the same with a checkpoint location of which three directories do not exist yet, also with a first start that is killed after it made them and before it synced them; a root of an earlier build with bytes that were never synced, taken over by the new build, then a power loss after its first checkpoint; a raise of SlateDB's boundary whose directory sync fails after the rename, then another pass of the collector, then a power loss, then a writer that slept meanwhile: its write under a deleted manifest number fails and is never read as the newest manifest, although the object itself may appear and stay until the next pass; the first fence and the first seal on an empty log below directories that a killed process made and did not sync, then a power loss: the entry is still there | rows equal or a clean restart, never a lost epoch |
| T11 | A real S3-compatible store: T1, a short T4 and T5 | as above; exclusive create, read after write and listing after create and delete checked; garbage is gone after a sweep |
| T12 | Memory: the smallest supported pool, 600 instances, cache and buffers full, compaction running; a full pool with more than 256 KiB of cuts not yet applied (`native`); a full pool during a start with `Full` with a large row, during a fall-back to an older checkpoint, and during an open from several manifests of 10 MiB, a sweep over 100 retained ones, and jobs of two stores at once (`native`) | stays in the pool, no out-of-memory kill, refused at start if it cannot fit. Full pool: a read gives the right rows or an error that names the pool, a merge that is due by the rules of section 8 still runs, and once the pool has memory again the same read succeeds. A start that the pool refuses ends with an error that names the pool and does not fall back because of it; the next start with enough memory goes on from the same checkpoint, rows equal |
| T13 | Damage: one changed byte in each kind of object, a missing object; a data file and a manifest replaced by a whole, valid one of the same size, the data file with the same keys and other values, with `Structure` and with `Full` (`native`); on local files a link put in the place of each directory below the checkpoint root, before a write, read, sync, release and sweep; a SlateDB manifest whose checkpoint entry names another kept manifest, at the restart and before the clone; one whose bytes changed but still decode; a SlateDB manifest whose parent path leads to another query's root below the same anchor, or through `..`, on local disk and on a remote store; a local root on a system without the anchored store, with each store and with the default | always a named error, and nothing is written, synced or deleted through the link or outside `state/` of the root, and nothing read there. Then, by case: setting `fail` (the default) or a source or plan that forbids it: refused. Fall-back allowed: older checkpoint, rows equal. The older one names the same file: refused. The store only failed for a moment: tried again, never treated as damage. No anchored store: refused, nothing written |
| T14 | The other store's checkpoint; a mix of both; a store the build does not have | refusal of 10.1, nothing written |

T4 is the only item where the fallback may miss the limits: it then ships with its measured limit in the documentation.
A store that fails T1 to T3, T5's rows or T13 does not ship, not even as a fallback.

**What step A must pass.** The table is for the final builds. The comparison (14) and its stop rule use the **step A
part of T1 and T2**, which is every case except these, each of which needs the part of step B in brackets:

- T1: the slot that becomes windowed (B2); 100,000 epochs that only delete, and the 65 cut files (B2); 200 spilled files
  and then ten small ones (B2, B5); 300 files with the longest keys (B4); the scans of 20 MiB rows while the pool is
  full (B3, B5); 20 keys written 300 times (B2, B5); the old level-0 file with 70 newer ones after a rescale (B2); the
  two cases of 70 small cut files (B2, B5); the one row an epoch with long cuts (B2); the cuts over one key with a full
  pool (B2, B5); the large first write of 70 files (B2); of the range delete with an upper bound of 20 MiB only the half
  in which other users hold the rest of the pool (B5); the limits of 4,000 files and 16 MiB at a seal (B4);
- T2: a seal that waits for compaction (B2), the cases with several workers (B6), and the clone that writes its pin
  while the sweep runs (SlateDB alone, with its sweep fix).

The report names these as not run. No other case may be left out, also not because it fails. Before a release both
stores pass the whole table, as said above, and the repeated comparison uses only such builds.

## 14. The comparison, fixed before anything is measured

It gives the numbers and a recommendation; the choice of the default is made from them.

**Builds.** SlateDB with its three fixes (one manifest write a commit, release outside the epoch, cheaper window
deletes) and `native` step A, both on the same main commit, each frozen by its commit id. The step A part of T1 and T2
(13) must be green on both. If a fix is not ready, SlateDB is measured without it, and the report says so. Step B
changes compaction, caches and memory, so **this result is provisional: the same comparison is repeated on the final
builds of both**, before the release. If the recommendation changes, the choice is opened again.

**Setup.** One machine with nothing else running. The soak tool with q5 and q8, 600 instances, 10,000 events/s a
query, a commit every second, 100 retained checkpoints, its delay model on, the same seed, cache and total memory. The
commit time includes `seal`, and release must use the product's path in both. Filters and index count inside the
cache. Each query has its own root, and its requests are counted there. Each state has its own slot (12.1).
The rows of q8 are text with numbers that blocks of `native` compress 2 to 4 times, the same bytes for both stores.
This was changed before anything was measured: the rows were one repeated byte, which nearly vanishes in `native`, while
SlateDB does not compress here. The measured ratio stands next to the results.

**Order.** Three pairs of 10-minute runs, in the order SN NS SN, then one 6-hour run of each, then three recoveries of
each, alternating. Only epochs after 150 count, because release starts at 101. A run is repeated only for a cause
outside the store, and that is reported.

| Measure | Definition |
|---|---|
| Commit time | From the first `commit_epoch` call of an epoch to the end of its `seal`, p50 and p99, for q5 and for q8 |
| Recovery time | 10 GB of live rows, block cache empty: from process start, with the product's `verify`, to the first new epoch committed |
| Slowest reads | p99 of one `multi_get`, sent at a fixed rate (half of what the slower store can do), waiting time included, with the cache a quarter of the state |
| Request cost | All requests of the run, with compaction and release: a write or list counts 12.5, a read 1, a delete 0. Per million events |

p99.9, CPU, memory, bytes read and written, and files per lookup are reported but do not decide.

**`native` wins** if all of these hold:

1. It keeps up in the 6-hour run: T4's limits, for q5 and q8.
2. It is at least 2 times better on two of the four measures. For commit time and request cost both queries must reach
   2, and for commit time both p50 and p99. The median of the pairs counts, and all three pairs must agree on which is
   faster.
3. It is not more than 1.5 times worse on any of the four.
4. No wrong or missing row in any run: every lookup, scan and output row is compared with the reference.

| Result | Recommendation |
|---|---|
| `native` wins | Recommend `native` as the default, SlateDB as the fallback |
| SlateDB keeps up and `native` does not win | Recommend SlateDB as the default, `native` as the fallback |
| SlateDB does not keep up, `native` keeps up but misses rule 2 or 3 | ADR 0019's rule says no. Reported as an open decision, because then no store meets both |
| Neither keeps up | Neither is ready at a commit every second. Both are run once at the default interval of 10 s, and the decision is reported as open |

**What we expect**, written down so that it can be wrong: request cost over 20 times better, because 2 to 6 writes an
epoch replace a file and a manifest per instance; commit time 2 to 5 times better; recovery under 2 times better through
a query; reads equal or up to 1.5 times worse. So rule 2 is likely to follow from sharing itself. The risks are
correctness, the time to prove it, and reads.

**What would make us stop `native`** and ship SlateDB alone:

- Day 5 of step A: 600 handles, commit plus seal without compaction. If p50 is over 300 ms with the delay model, the
  idea has failed.
- The crash sweep or the two-writer test shows lost or wrong rows, and the cause is in the design (sections 3 to 5), not
  in the code.
- Step A does not pass its part of T1 and T2 (13) within 11 days of its start.
- The trait change is rejected and the per-operator fallback of 3.1 misses the day-5 limit.

## 15. Decisions to record

The choice of the default, the one-release fallback and the exception to ADR 0026 (10.3) need an ADR. ADR 0019 needs an
update as soon as `native` ships in any role, because this design departs from its text in four places: files may hold
several key groups and operators; several tasks share one writer and one manifest; blocks hold rows and not Arrow
columns in version 1; and durability moves from `commit_epoch` to `seal`. ADR 0026's table gets the two new formats. The
release limit in the checkpoint (5.2), the store name in the generation record, and the checkpoint level in the start
entry and the generation record (10.1) change three formats of the query's own files, each with its own version, for
both stores.

**Open:** (a) is 256 MiB for each query right when many small queries run in one process, or should small ones start
lower and grow; (b) should local state be possible on systems that are not Unix, with an anchored store built for
them, or stay refused (5.1); (c) is it acceptable that a start refuses to fall back when the two newest checkpoints
are both unreadable (5.2)?

[h1]: https://risingwavelabs.github.io/risingwave/design/shared-buffer.html
[h2]: https://risingwavelabs.github.io/risingwave/design/state-store-overview.html
[h3]: https://github.com/risingwavelabs/risingwave/blob/main/proto/hummock.proto
[f1]: https://github.com/apache/flink/blob/67f699dd3aec9c8e936a9b8f5a95f6d5eef625f8/docs/content/docs/ops/state/disaggregated_state.md
[f2]: https://github.com/ververica/ForSt
[d1]: https://www.feldera.com/blog/feldera-storage
[d2]: https://docs.feldera.com/pipelines/fault-tolerance/
