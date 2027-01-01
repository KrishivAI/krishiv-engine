# SlateDB state: checks around the library

Status: design, no code yet. It belongs to the default store and changes nothing in the format of the second store
(`native`, `own-store.md` on its own branch). "Adapter" is the confined store of that document's section 5.1: every
file call of SlateDB goes through it, and it refuses every path outside `state/` of the checkpoint root.

**The problem.** SlateDB checks the bytes of its SST files, but its manifests have no checksum, and no file's checksum
covers its version field. Our snapshots name a SlateDB checkpoint and not the manifest that it keeps. And our sweep
asks an old instance itself whether somebody still needs it. In all three places one lost or changed file can lead to
wrong or missing rows without an error.

Words: an **instance** is one SlateDB database, one for each operator, key-group range and start. A restore makes a
**clone**: a new instance whose manifest names SST files of older ones, its **ancestors**. A **pin** is the checkpoint
that a clone writes into each ancestor, with an id of its own, so that the ancestor keeps those files.

## 1. Which manifest a snapshot means

An entry in the newest manifest says which older manifest a checkpoint keeps. One changed byte in that number can lead
to another valid manifest. Its rows are older, its files are all intact, and even a `Full` check would accept it beside
the newer source offsets. Today `verify` and SlateDB's clone both follow that number. So the snapshot's handle, which
the snapshot's own checksum covers, also records the kept manifest's **number, length and crc32c**:

- The adapter notes number, length and checksum of every manifest that SlateDB writes in this process, so
  `commit_epoch` needs no extra request. It compares them each time SlateDB reads such a manifest again, so a damaged
  one is an error and is not copied into the next. If the newest manifest of an open instance has a lower number than
  the last one written here, that is an error too.
- `verify`, with either depth, reads the kept manifest by the number **in the handle**, checks length and checksum,
  and requires that the checkpoint's entry in the newest manifest has the same number. The start needs to know **why**
  a check failed, so the three results of `verify` stay apart:
  - *damaged:* the file was read and differs in length or checksum or cannot be decoded, or the entry names another
    number;
  - *missing:* the kept manifest, the newest one or the checkpoint's entry is not there. The start lists the query's
    checkpoints again before it believes that, because another process may have released this one;
  - *store:* the request failed after its retries, or the version is unknown (section 4). The start ends with this
    error and never falls back on it.
- **The pins are checked too.** SlateDB makes each new pin from the one before it: a clone of a clone needs, in every
  ancestor whose files are in the kept manifest's list, the pin that this manifest names. So `verify`, with either
  depth, looks for each of them in the ancestor's newest manifest. One that is not there, or an ancestor without any
  manifest, is *missing*. The start then falls back where that is allowed, or ends with an error that names the
  instance and the pin, before it writes anything. We do not write the pin again: the entry would have to be made up.
- `open` does the same for every source before the clone, and checks the clone afterwards (section 2).

The three fields are part of **version 1** of SlateDB's handle, which no release has written yet. So every snapshot that
a release writes has them, and there is no older form to read. This holds only if they are merged before the format is
frozen; after that they would need a version 2 and rules for snapshots without them.

## 2. The clone holds what it should

After the clone is made and **before its writer opens**, so before any compaction can change it, `open` reads the
clone's manifest and compares it with the kept manifests of the sources. The two are not simply equal. If a handle
takes only a part of a source's key groups, or has several sources, SlateDB cuts each source to its part. It leaves out
SSTs without a key there and narrows the range in which the others are read. Then it joins the sources; their key
ranges do not overlap.

So for each source, with its part of the key groups (the whole source if it was not cut):

- **Nothing foreign.** Every SST that the clone names is in the kept manifest of exactly the sources whose part it
  serves, with the same id, owner and size. The clone reads it in **exactly** the source's own range for it, cut to
  the part. In a sorted run that is cut, a file ends where the next one begins; a key that both hold counts to both.
- **Nothing missing.** An SST of the source that the clone does not name can have no key in the part, by the bounds in
  the source's manifest: its range there does not meet the part, or its first key lies behind the part, or its last key
  before it. In a sorted run the first key of the next file is such a bound too: a file is out if the next one begins
  before the part does. If that does not show it, the SST is missing.
- **The same order.** The files of one source stand in the same order as before, level 0 as well as the sorted runs, and
  each is still in the same kind of place. Numbers of runs and views may change; a join gives new ones.
- **The ancestors.** The clone's list of ancestors holds, for each SST of another instance that it names, that instance
  with that id and a pin.
- **The newest sequence number** is the highest one of the sources, because the clone's own writes continue from it.

If one of these fails, the open fails before a row is read. This is an error of the restore and not damage of the
checkpoint, because the sources were just checked. The clone's own directory is garbage for the next sweep.

## 3. The sweep decides by who needs an instance, not by the instance's own list

Today the sweep keeps the instances that a retained snapshot names. For every other old one it reads the pins in **that
instance's newest manifest**, and deletes the instance if there are none. If this manifest is lost, the one before it
is the newest, and it may not have the pin yet. The child is intact and so are all SSTs, so `verify` finds nothing, and
the sweep then deletes files that a retained checkpoint needs. An instance that has lost all its manifests is deleted
even without that question.

**New: the needed set.** Before it deletes or changes anything, and after the steps that show that it is still the
newest process, the sweep collects which instances are needed, and which SSTs of them:

1. from the newest manifest of each instance that this process has open;
2. then from the kept manifest of each snapshot that this process has taken and not released, also if no checkpoint
   names it yet, and of each source of an `open` under way;
3. then from the kept manifest of each snapshot of a retained or pinned checkpoint.

Each is read by its number and compared with length and checksum (section 1). SlateDB copies the whole list of ancestors
into each clone, so one manifest is enough for its whole chain. An ancestor counts if the manifest names at least one
SST of it. The order matters: an instance needs fewer ancestors over time and never a new one, so a snapshot that is
taken during the sweep needs nothing that step 1 did not already show.

**What it may do then:**

- **If one of these manifests cannot be read, or differs, the sweep deletes nothing** and reports which one.
- **A needed instance is never deleted,** whatever its own manifests show, and also if it has none.
- SlateDB's collector may run in a needed instance only if each pin that the needing manifests expect is there, by its
  id, and the manifest that the pin keeps names all the needed SSTs. The collector trusts these entries. If one is
  missing, the sweep touches nothing in this instance and reports it as damaged. An instance that is already open reads
  the files directly and goes on. A restart from a checkpoint that needs the missing pin is refused (section 1); what
  the sweep saves here is the running query and its files, not that restart.
- An instance that nothing needs goes the way it goes today: it stays while it shows a pin, because the clone may
  belong to an instance that is itself not swept yet, and otherwise it is deleted. So a damaged ancestor is
  removed as well once the last checkpoint that needs it is gone. **But first its newest manifest is compared with the
  needed set:** `delete_db` and SlateDB's collector remove pins in other instances, by the ids in this manifest. Ids are
  never used twice, and a pin in the set belongs to a needed instance. So if the manifest lists one of them, it is not
  this instance's own manifest. Then neither of the two runs, and the sweep reports the instance as damaged and leaves
  it. If a child's newest manifest was lost, one of its
  pins can stay behind in an ancestor. That costs space and no rows; the report counts such instances as pinned.

**A newer process** may clone while an old one sweeps. Its sources are snapshots of retained checkpoints, so what the
clone needs is in the set. That an old process does not work with an old list of checkpoints is the task of the release
limit and the sweep rule (`own-store.md` 5.2, 5.4), not of this set.

**Cost.** One small read for each kept manifest that this process has not written or read before. The result is kept in
memory as long as the snapshot is retained: only paths, SST ids and pins of ancestors. A manifest never changes after it
is written, so what was once read with the right checksum stays the right answer, also if the file is lost or damaged
later. The sweep needs to know what is needed, not whether the file is still good; the latter is the task of `verify`.
"Cannot be read" above therefore means: this process has never had its content. A sweep without an old instance reads
nothing. If a child lets go of its last checkpoint between these reads and the look at the pins, one sweep can report
an ancestor as damaged that is not; the next sweep reads again.

## 4. Unknown versions are not damage

SlateDB reports an unknown version and damage as the same kind of error. A start that falls back on damage could so go
past a checkpoint that a newer build wrote. The format version in our snapshot is compared first. When an upgrade of
SlateDB changes its files so that the previous release cannot read them, our format version for it goes up. That rule
can be broken by mistake, so the files are asked too, in the read-only half of the start, before anything is written:

- The check reads the version field of each manifest that the snapshot needs (the first two bytes) and of each SST that
  they name (the last two), and compares them with the versions that the SlateDB in this build reads.
- `verify` makes the same comparison **before** it lets SlateDB decode a file, and never calls an unknown version
  damage.
- A data file that is shorter than the parts its manifest lists has lost its end. Its last two bytes are then not a
  version, so the length is compared first and the file counts as damaged.
- SlateDB's checksums do not cover these fields. A flipped bit in an SST's field is therefore reported as an unknown
  version, and the start is refused where it could have fallen back. That is the safe side. For a kept
  manifest, length and checksum are compared first, so there a flipped bit is damage.
- A test compares our list of versions with what the SlateDB in use writes.

## 5. Tests

They come on top of the list that both stores must pass (`own-store.md`, section 13).

| Case | Pass |
|---|---|
| The checkpoint entry names another kept manifest, at the restart and before the clone; a kept manifest whose bytes changed but still decode | named error, or an older checkpoint where falling back is allowed |
| Rescale 200 → 64 → 333 → 200 with SSTs that lie outside a part, at its border, and over several parts; a run whose neighbouring files share their border key | every open passes the check of section 2, rows equal |
| A clone whose manifest was changed before the check: an SST left out, one added from another instance, a range too wide, two level-0 files exchanged, a pin removed | the open fails before a row is read |
| **An ancestor loses its newest manifest, which held the pin; then its last two; then all.** After each: ten sweeps with the shortest ages, while the query runs on, then a restart | no file that a retained checkpoint needs is gone, the instance is reported, the running query's rows equal; the restart falls back to a checkpoint that does not need the pin, or ends with an error that names instance and pin, and has written nothing |
| The newest manifest of an unneeded instance is replaced by that of a retained sibling | no pin of the sibling is removed, the instance is reported and left, the sibling's checkpoint restores with equal rows |
| A read of a manifest fails at the start until the retries end; a checkpoint is released by another process during `verify` | the store's error and no fall-back; the list is read again |
| The same, then the checkpoints that need it are released | the instance is deleted |
| A kept manifest of a retained snapshot is missing or changed before this process has read it | the sweep deletes nothing and says why |
| The same, after this process has read or written it | the sweep deletes only what the set does not need; every file of that snapshot is still there, and `verify` reports the manifest |
| A checkpoint is taken, and an ancestor detached by compaction, at every step of a sweep | no needed file deleted |
| An unknown version in a manifest and in an SST, under a snapshot version that this build knows | named version error, nothing written, no fall-back |
