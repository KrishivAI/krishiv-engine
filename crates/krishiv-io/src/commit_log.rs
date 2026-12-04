// SPDX-License-Identifier: Apache-2.0
//! The commit log of a plain directory (P2-T082b unit 3, design §2.3/§2.4).
//!
//! `<root>/_krishiv_log/<version:020>.json` holds one commit per object,
//! created with put-if-absent, so two writers taking one version cannot both
//! win. A checkpoint `<version:020>.checkpoint.json` (the files visible after
//! that version) bounds replay. The `_` prefix makes Spark's listings skip the
//! directory. A reader replays the log instead of listing the data files, so
//! it sees only committed files.

use std::collections::BTreeMap;

use bytes::Bytes;
use krishiv_common::error::{ErrorClass, KrishivError};
use object_store::path::Path;
use serde_json::{Value, json};

use crate::error::{Result, internal};
use crate::io::{IoContext, PutIfAbsent, StoreId};

/// The log's directory name under the data root.
pub const LOG_DIR: &str = "_krishiv_log";
/// A checkpoint is written every this many versions.
pub const CHECKPOINT_EVERY: u64 = 64;
/// The version of the entry format.
const FORMAT: u64 = 1;
/// Commits re-tried after losing a race to an append.
const MAX_RACES: u32 = 32;
/// How often a read lists the log again when a concurrent prune removed what it listed.
const MAX_PRUNED_REREADS: u32 = 3;
/// The most objects one prune deletes. The first prune of a log grown before pruning existed
/// (QA3-4: 11,980 entries) would otherwise delete all of it inside one commit; the oldest go first,
/// so the next checkpoint's prune continues where this one stopped.
const MAX_PRUNED_OBJECTS: usize = 1024;

/// A data file a commit adds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddedFile {
    /// Path relative to the data root.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// Rows in the file.
    pub rows: u64,
    /// The `name=value` partition values, `None` for NULL.
    pub partition: Vec<(String, Option<String>)>,
}

/// How a commit changes the directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitMode {
    /// Adds files; never conflicts.
    Append,
    /// Replaces files; conflicts with any commit after its base version.
    Overwrite,
}

/// One commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    /// Identifies the writer's attempt, so a commit whose response was lost
    /// is recognised on read-back.
    pub query_id: String,
    /// See `query_id`.
    pub write_id: String,
    /// The write's job uuid.
    pub job_uuid: String,
    /// Append or overwrite.
    pub mode: CommitMode,
    /// Files made visible.
    pub add: Vec<AddedFile>,
    /// Paths (relative to the root) no longer visible.
    pub remove: Vec<String>,
    /// The caller's idempotency key (`krishiv.write.idempotencyKey`, E34): a commit whose key a
    /// log version already carries is not made again. Absent in logs of writers before E34.
    pub idempotency_key: Option<String>,
}

/// How [`CommitLog::commit_keyed`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keyed {
    /// The entry was written as this version.
    Committed(u64),
    /// The entry's key was already in the log at this version; nothing was written.
    Replayed(u64),
}

/// The files visible at a log version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// The newest version replayed; `None` for an empty log.
    pub version: Option<u64>,
    /// Visible files by relative path.
    pub files: BTreeMap<String, AddedFile>,
    /// The idempotency keys of the commits so far, each with the version that carries it (kept
    /// through checkpoints).
    pub idempotency_keys: BTreeMap<String, u64>,
}

/// The log of the data root `root` in `store`.
#[derive(Debug)]
pub struct CommitLog<'a> {
    io: &'a IoContext,
    store: StoreId,
    root: Path,
    display: String,
}

impl<'a> CommitLog<'a> {
    /// The log under `root`; `display` names the root in errors.
    #[must_use]
    pub fn new(io: &'a IoContext, store: StoreId, root: Path, display: String) -> Self {
        Self {
            io,
            store,
            root,
            display,
        }
    }

    /// Whether the store of this root creates objects only if absent: two
    /// creates of one probe object, of which the second must fail with
    /// "exists" (a service that ignores `If-None-Match` overwrites instead).
    /// The probe object is deleted.
    ///
    /// # Errors
    /// Storage failures.
    pub async fn supports_put_if_absent(&self, probe_id: &str) -> Result<bool> {
        let path = self.dir().join(format!("_probe-{probe_id}"));
        let first = self
            .io
            .put_if_absent(&self.store, &path, Bytes::from_static(b"probe-1"))
            .await?;
        if first == PutIfAbsent::Unsupported {
            return Ok(false);
        }
        let second = self
            .io
            // Another payload: a retry's read-back must tell the first probe's object from a second create.
            .put_if_absent(&self.store, &path, Bytes::from_static(b"probe-2"))
            .await?;
        self.io.delete(&self.store, &path).await?;
        // A store that rejects the operation (`Unsupported`) simply has no put-if-absent.
        Ok(first == PutIfAbsent::Created && second == PutIfAbsent::Exists)
    }

    fn dir(&self) -> Path {
        self.root.clone().join(LOG_DIR)
    }

    fn entry_path(&self, version: u64) -> Path {
        self.dir().join(format!("{version:020}.json"))
    }

    fn checkpoint_path(&self, version: u64) -> Path {
        self.dir().join(format!("{version:020}.checkpoint.json"))
    }

    fn corrupt(&self, reason: &str) -> KrishivError {
        krishiv_common::error::KrishivCommitLogCorrupt {
            root: self.display.clone(),
            reason: reason.to_owned(),
        }
        .into()
    }

    /// Whether the root has a log (an entry or a checkpoint under `_krishiv_log/`).
    ///
    /// # Errors
    /// Storage failures.
    pub async fn exists(&self) -> Result<bool> {
        // Probe leftovers and strays are not versions.
        let (entries, checkpoint) = self.versions().await?;
        Ok(!entries.is_empty() || checkpoint.is_some())
    }

    /// The files visible at the newest version.
    ///
    /// # Errors
    /// Storage failures; `KRISHIV_COMMIT_LOG_CORRUPT` for a gap or an
    /// unreadable entry.
    pub async fn snapshot(&self) -> Result<Snapshot> {
        self.snapshot_to(u64::MAX).await
    }

    /// The snapshot at the newest version, or `None` when the root has no log:
    /// [`Self::exists`] and [`Self::snapshot`] over one listing of `_krishiv_log/`.
    ///
    /// # Errors
    /// As [`Self::snapshot`].
    pub async fn snapshot_if_exists(&self) -> Result<Option<Snapshot>> {
        let listed = self.versions().await?;
        self.snapshot_listed(listed).await
    }

    /// The newest snapshot from `listed` (entries and the newest checkpoint of one listing); `None`
    /// for an empty log. When a writer pruned what the listing named (two checkpoints were written
    /// since it was made), the log is listed again: a fresh listing starts from a newer checkpoint.
    async fn snapshot_listed(
        &self,
        mut listed: (Vec<u64>, Option<u64>),
    ) -> Result<Option<Snapshot>> {
        let mut attempt = 0;
        loop {
            let (entries, checkpoint) = listed;
            if entries.is_empty() && checkpoint.is_none() {
                return Ok(None);
            }
            match self.replay(entries, checkpoint, u64::MAX).await {
                Ok(snap) => return Ok(Some(snap)),
                Err(e) if attempt < MAX_PRUNED_REREADS && self.pruned_since(checkpoint).await? => {
                    tracing::debug!(%e, "commit log pruned during a read; listing again");
                    attempt += 1;
                    listed = self.versions().await?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Whether the log may have been pruned since a listing whose newest checkpoint was
    /// `checkpoint`: it now has a newer checkpoint (or one at all, when the listing had none). A
    /// prune of anything that listing named needs one, written before the prune's first delete, so
    /// this holds while a prune is still deleting and after one that stopped part way (the
    /// listing's own checkpoint may still be there); a log that has not moved since answers `false`.
    async fn pruned_since(&self, checkpoint: Option<u64>) -> Result<bool> {
        let (_, checkpoints) = self.listing().await?;
        Ok(match (checkpoints.last(), checkpoint) {
            (Some(newest), Some(c)) => *newest > c,
            (Some(_), None) => true,
            (None, _) => false,
        })
    }

    /// The checkpoints at or after the entry slot `version` (ascending) when it was pruned: the log
    /// has two of them. A prune deletes entries only up to a checkpoint older than the one that
    /// triggered it, and later prunes keep the two newest checkpoints, so from before a slot's
    /// entry is deleted the log always has two checkpoints at or after it. A slot taken in a live
    /// log gets two only once others have committed more than [`CHECKPOINT_EVERY`] versions after
    /// it. `None` when the slot was not pruned. A listing that fails is tried once more.
    async fn pruned_slot_checkpoints(&self, version: u64) -> Result<Option<Vec<u64>>> {
        let (_, checkpoints) = match self.listing().await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::debug!(%e, version, "commit log listing failed after a put; listing again");
                self.listing().await?
            }
        };
        let after: Vec<u64> = checkpoints.into_iter().filter(|c| *c >= version).collect();
        Ok((after.len() >= 2).then_some(after))
    }

    /// Deletes what no reader starting now needs, after the checkpoint of `version` was written:
    /// the entries up to the checkpoint before it and every older checkpoint. The entries between
    /// the two checkpoints stay, so a reader that listed the log before `version`'s checkpoint
    /// existed still replays from the older one; a pinned version older than that one is no longer
    /// readable ([`Self::snapshot_at`]). Without an older checkpoint nothing is deleted. Objects are
    /// deleted oldest first, at most [`MAX_PRUNED_OBJECTS`] per prune, so a prune that stops part
    /// way (or at the cap) leaves the log readable and the next one deletes the rest.
    async fn prune(&self, version: u64) -> Result<()> {
        let (entries, checkpoints) = self.listing().await?;
        let Some(keep) = checkpoints.iter().rev().find(|c| **c < version).copied() else {
            return Ok(());
        };
        let mut doomed: Vec<(u64, Path)> = entries
            .into_iter()
            .filter(|v| *v <= keep)
            .map(|v| (v, self.entry_path(v)))
            .chain(
                checkpoints
                    .into_iter()
                    .filter(|c| *c < keep)
                    .map(|c| (c, self.checkpoint_path(c))),
            )
            .collect();
        doomed.sort_by_key(|(v, _)| *v);
        doomed.truncate(MAX_PRUNED_OBJECTS);
        // Oldest first in chunks of 16, as replay reads: a chunk ends before the next one starts.
        // Every chunk is tried: one object that cannot be deleted must not keep the rest (later
        // prunes would stop at it again). A gap below the newest checkpoint is what a prune that
        // stopped part way already leaves: readers start at a checkpoint ([`Self::snapshot_at`]).
        let mut first_error = None;
        for chunk in doomed.chunks(16) {
            let deletes: Vec<_> = chunk
                .iter()
                .map(|(_, path)| self.io.delete(&self.store, path))
                .collect();
            for result in futures::future::join_all(deletes).await {
                if let Err(e) = result {
                    first_error.get_or_insert(e);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// The files visible at exactly `version`, not at a later one: what a catalog entry that pins the version it
    /// describes reads (design P3-lakehouse §2.1a), so a commit written after the catalog entry was is not seen
    /// through it. A path read of the directory, with no catalog, uses [`snapshot`](Self::snapshot) and reads the
    /// newest version.
    ///
    /// # Errors
    /// `KRISHIV_COMMIT_LOG_CORRUPT` when the log does not reach `version` (a version that was never written, or one
    /// a gap hides), or for a gap or an unreadable entry; storage failures.
    pub async fn snapshot_at(&self, version: u64) -> Result<Snapshot> {
        let failed = match self.snapshot_to(version).await {
            Ok(snap) if snap.version == Some(version) => return Ok(snap),
            Ok(_) => None,
            // A gap below the oldest checkpoint is what a prune that stopped part way leaves.
            Err(e) if e.error_class() == ErrorClass::KrishivCommitLogCorrupt => Some(e),
            Err(e) => return Err(e),
        };
        // A log was pruned once it has two checkpoints (the second one's commit prunes); the oldest
        // version a prune keeps is the second-newest checkpoint (an older checkpoint or entry is one
        // a prune that stopped or failed part way left, and no reader replays it).
        let (_, checkpoints) = self.listing().await?;
        let oldest = checkpoints.iter().rev().nth(1);
        Err(match oldest.copied() {
            Some(oldest) if version < oldest => self.corrupt(&format!(
                "version {version} was pruned: the log keeps versions from {oldest}"
            )),
            _ => {
                failed.unwrap_or_else(|| self.corrupt(&format!("version {version} does not exist")))
            }
        })
    }

    /// Entry versions (ascending) and the newest checkpoint.
    async fn versions(&self) -> Result<(Vec<u64>, Option<u64>)> {
        let (entries, checkpoints) = self.listing().await?;
        Ok((entries, checkpoints.last().copied()))
    }

    /// Entry versions and checkpoint versions, both ascending.
    async fn listing(&self) -> Result<(Vec<u64>, Vec<u64>)> {
        let mut entries = Vec::new();
        let mut checkpoints = Vec::new();
        for meta in self.io.list(&self.store, &self.dir()).await? {
            let Some(name) = meta.location.filename() else {
                continue;
            };
            if let Some(v) = name.strip_suffix(".checkpoint.json") {
                if let Ok(v) = v.parse::<u64>() {
                    checkpoints.push(v);
                }
            } else if let Some(v) = name
                .strip_suffix(".json")
                .and_then(|v| v.parse::<u64>().ok())
            {
                entries.push(v);
            }
        }
        entries.sort_unstable();
        checkpoints.sort_unstable();
        Ok((entries, checkpoints))
    }

    async fn read_entry(&self, version: u64) -> Result<(LogEntry, Bytes)> {
        let bytes = self
            .io
            .get_object(&self.store, &self.entry_path(version))
            .await?
            .ok_or_else(|| self.corrupt(&format!("version {version} vanished")))?;
        let entry =
            decode_entry(&bytes).map_err(|e| self.corrupt(&format!("version {version}: {e}")))?;
        Ok((entry, bytes))
    }

    fn parse_checkpoint(&self, bytes: &[u8], version: u64) -> Result<Snapshot> {
        let v: Value = serde_json::from_slice(bytes)
            .map_err(|e| self.corrupt(&format!("checkpoint {version}: {e}")))?;
        // N reads N-1 (ADR 0026): a checkpoint from a newer writer is refused, as an entry is.
        if let Some(format) = v["format"].as_u64()
            && format > FORMAT
        {
            return Err(self.corrupt(&format!(
                "checkpoint {version}: format {format} is newer than this reader's {FORMAT}"
            )));
        }
        let files = v["files"]
            .as_array()
            .ok_or_else(|| self.corrupt("a checkpoint without files"))?;
        let mut snap = Snapshot {
            version: Some(version),
            files: BTreeMap::new(),
            idempotency_keys: BTreeMap::new(),
        };
        // Optional: a checkpoint of a writer before E34 has none.
        if let Some(keys) = v["idempotency_keys"].as_array() {
            for k in keys {
                let pair = k
                    .as_array()
                    .and_then(|p| Some((p.first()?.as_str()?, p.get(1)?.as_u64()?)));
                let (key, at) = pair.ok_or_else(|| {
                    self.corrupt(&format!("checkpoint {version}: bad idempotency key"))
                })?;
                snap.idempotency_keys.insert(key.to_owned(), at);
            }
        }
        for f in files {
            let f = decode_file(f)
                .ok_or_else(|| self.corrupt(&format!("checkpoint {version}: bad file entry")))?;
            snap.files.insert(f.path.clone(), f);
        }
        Ok(snap)
    }

    /// Commits `entry` on top of the log version `base` (the version the
    /// writer read before it wrote; `None` for an empty log). Returns the
    /// version taken.
    ///
    /// An append that loses a race lists the log once and retries on the version after the newest. An overwrite
    /// conflicts with any commit after `base`. A commit whose response was
    /// lost is recognised by its bytes (see `IoContext::put_if_absent`).
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` for an overwrite that lost a race, or an
    /// append that lost `MAX_RACES` times; storage failures.
    pub async fn commit(&self, base: Option<u64>, entry: &LogEntry) -> Result<u64> {
        match self.commit_inner(base, entry, false).await? {
            Keyed::Committed(v) | Keyed::Replayed(v) => Ok(v),
        }
    }

    /// [`Self::commit`]; with `recheck_key` an append that loses a slot looks for its idempotency
    /// key in the log before it takes the next one (a concurrent retry of the same statement may
    /// have committed it).
    async fn commit_inner(
        &self,
        base: Option<u64>,
        entry: &LogEntry,
        recheck_key: bool,
    ) -> Result<Keyed> {
        let bytes = Bytes::from(encode_entry(entry));
        let first = base.map_or(0, |b| b + 1);
        let mut version = first;
        for _ in 0..=MAX_RACES {
            let put = self
                .io
                .put_if_absent(&self.store, &self.entry_path(version), bytes.clone())
                .await?;
            match self.live_put(put, version, entry, true).await? {
                PutIfAbsent::Created => {
                    if (version + 1).is_multiple_of(CHECKPOINT_EVERY) {
                        // A failed checkpoint only costs a longer replay.
                        match self.write_checkpoint(version).await {
                            // A failed prune only leaves old objects for the next checkpoint's.
                            Ok(()) => {
                                if let Err(e) = self.prune(version).await {
                                    tracing::warn!(%e, version, "commit log prune failed");
                                }
                            }
                            Err(e) => {
                                tracing::warn!(%e, version, "commit log checkpoint failed");
                            }
                        }
                    }
                    return Ok(Keyed::Committed(version));
                }
                PutIfAbsent::Unsupported => {
                    return Err(crate::error::unsupported(format!(
                        "the commit log on a store without put-if-absent ({})",
                        self.display
                    )));
                }
                PutIfAbsent::Exists => {
                    if entry.mode == CommitMode::Overwrite {
                        return Err(self.conflict(version));
                    }
                    let newest = if let Some(key) =
                        entry.idempotency_key.as_deref().filter(|_| recheck_key)
                    {
                        // The key and the next slot come from one snapshot: a commit of the same
                        // key after it takes that slot, so this append loses again and looks again.
                        let snap = self.snapshot_if_exists().await?;
                        if let Some(found) = self.key_in(snap.as_ref(), key, entry, first).await? {
                            return Ok(found);
                        }
                        snap.and_then(|s| s.version)
                    } else {
                        // One listing finds the newest version, instead of one
                        // put_if_absent per commit that overtook this append.
                        let (entries, checkpoint) = self.versions().await?;
                        entries.last().copied().max(checkpoint)
                    };
                    version = newest.map_or(version, |n| n + 1).max(version + 1);
                }
            }
        }
        Err(self.conflict(version))
    }

    /// `put` (of `entry` into the slot `version`), with a slot that was pruned taken as
    /// [`PutIfAbsent::Exists`]: a writer whose base is older than the pruned range finds its slot
    /// empty again, and an entry there is one no reader replays (they start from a newer
    /// checkpoint). The entry just written is deleted and the commit goes on as if the slot were
    /// taken (an overwrite conflicts, an append takes the version after the newest).
    ///
    /// A slot can also look pruned because others committed more than two checkpoints after this
    /// put before its listing ran: the entry was replayed into those checkpoints and is this
    /// commit's own. It is told apart by the oldest checkpoint at or after `version` that reads:
    /// the entry is its own when that checkpoint has the entry's idempotency key at `version`, or
    /// (without a key) when the entry adds files and the checkpoint has every one of them. Such a
    /// put is [`PutIfAbsent::Created`]. An own entry is taken as stale only when it has no key and
    /// a later overwrite before that checkpoint removed a file it added (or it adds none): an
    /// append then commits again on the newest version (the append ordered after that overwrite)
    /// when every file it adds is still there, else conflicts (the overwrite deleted them after its
    /// commit), and an overwrite conflicts (its result was replaced anyway); neither loses a
    /// committed file or names a deleted one. `recommits` is false for a caller that does not commit
    /// again on a taken slot ([`Self::initialize`]): no file is checked.
    ///
    /// # Errors
    /// Storage failures. A listing that fails twice after the put is an error although the entry
    /// may be committed: the caller deletes nothing on an error, and a keyed commit finds its own
    /// entry when it looks for its key again ([`Self::commit_keyed`]).
    async fn live_put(
        &self,
        put: PutIfAbsent,
        version: u64,
        entry: &LogEntry,
        recommits: bool,
    ) -> Result<PutIfAbsent> {
        if put != PutIfAbsent::Created {
            return Ok(put);
        }
        let Some(checkpoints) = self.pruned_slot_checkpoints(version).await? else {
            return Ok(put);
        };
        if self.replayed_into(&checkpoints, version, entry).await? {
            tracing::debug!(
                version,
                "commit log slot looked pruned, but the entry is in a later checkpoint"
            );
            return Ok(PutIfAbsent::Created);
        }
        tracing::debug!(
            version,
            "commit log slot was pruned; committing on the newest version"
        );
        self.io
            .delete(&self.store, &self.entry_path(version))
            .await?;
        // A logged overwrite deletes the objects it replaced after its commit: an own append it
        // replaced must not name them again on the newest version.
        if recommits
            && entry.mode == CommitMode::Append
            && self.any_file_missing(&entry.add).await?
        {
            return Err(self.conflict(version));
        }
        Ok(PutIfAbsent::Exists)
    }

    /// Whether an object of `add` (paths relative to the root) is gone. Bounded concurrent HEADs;
    /// a failed request is its own error.
    async fn any_file_missing(&self, add: &[AddedFile]) -> Result<bool> {
        for chunk in add.chunks(32) {
            let mut heads = Vec::with_capacity(chunk.len());
            for f in chunk {
                let path = Path::parse(format!("{}/{}", self.root, f.path)).map_err(|e| {
                    crate::error::unsupported(format!("committed file names ({e})"))
                })?;
                heads.push(Box::pin(
                    async move { self.io.head(&self.store, &path).await },
                ));
            }
            for head in futures::future::join_all(heads).await {
                if head?.is_none() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Whether `entry`, put at `version`, is in the oldest of `checkpoints` (all at or after
    /// `version`, ascending) that still reads: see [`Self::live_put`]. `false` when none reads.
    async fn replayed_into(
        &self,
        checkpoints: &[u64],
        version: u64,
        entry: &LogEntry,
    ) -> Result<bool> {
        for c in checkpoints {
            // A checkpoint pruned since the listing is gone; a newer one keeps the keys too.
            let Some(bytes) = self
                .io
                .get_object(&self.store, &self.checkpoint_path(*c))
                .await?
            else {
                continue;
            };
            let snap = self.parse_checkpoint(&bytes, *c)?;
            return Ok(match &entry.idempotency_key {
                Some(key) => snap.idempotency_keys.get(key) == Some(&version),
                None => {
                    !entry.add.is_empty()
                        && entry.add.iter().all(|f| snap.files.contains_key(&f.path))
                }
            });
        }
        Ok(false)
    }

    /// [`Self::commit`] for an entry that may carry an idempotency key: when the log already has a
    /// commit with the key (before the first try, and again after every lost race), nothing is
    /// written and the version that has it is returned. An entry without a key commits as usual.
    ///
    /// A key found after a failed put whose entry is this attempt's own (the store took it, the
    /// answer was lost) is [`Keyed::Committed`], not a replay: its files are the log's.
    ///
    /// # Errors
    /// As [`Self::commit`].
    pub async fn commit_keyed(&self, base: Option<u64>, entry: &LogEntry) -> Result<Keyed> {
        let Some(key) = &entry.idempotency_key else {
            return self.commit_inner(base, entry, false).await;
        };
        let snap = self.snapshot_if_exists().await?;
        // Before this attempt wrote anything every entry is older than it.
        if let Some(found) = self.key_in(snap.as_ref(), key, entry, u64::MAX).await? {
            return Ok(found);
        }
        match self.commit_inner(base, entry, true).await {
            Ok(k) => Ok(k),
            // An overwrite that lost a race may have lost it to the same statement, and a put that
            // failed may have landed: look again before reporting the error.
            Err(e) => {
                let snap = self.snapshot_if_exists().await?;
                let first = base.map_or(0, |b| b + 1);
                match self.key_in(snap.as_ref(), key, entry, first).await? {
                    Some(found) => Ok(found),
                    None => Err(e),
                }
            }
        }
    }

    /// The version of `snap` that carries `key`: [`Keyed::Committed`] when that entry is `entry`'s
    /// own (the same query and write ids), else [`Keyed::Replayed`] (an earlier commit of the key).
    /// `first` is the first version this attempt could have taken (`u64::MAX` before it wrote).
    async fn key_in(
        &self,
        snap: Option<&Snapshot>,
        key: &str,
        entry: &LogEntry,
        first: u64,
    ) -> Result<Option<Keyed>> {
        let Some(v) = snap.and_then(|s| s.idempotency_keys.get(key).copied()) else {
            return Ok(None);
        };
        // An entry that is gone was pruned (its key lives on in a checkpoint). One older than this
        // attempt is not its own; one at or after `first` may be (pruned after more than
        // CHECKPOINT_EVERY later commits), and is taken as its own: a replay would have the caller
        // delete files the log names, while a foreign commit taken as own only leaves this
        // attempt's files unlogged.
        let own = match self.io.get_object(&self.store, &self.entry_path(v)).await? {
            Some(bytes) => decode_entry(&bytes)
                .is_ok_and(|e| e.write_id == entry.write_id && e.query_id == entry.query_id),
            None => v >= first,
        };
        Ok(Some(if own {
            Keyed::Committed(v)
        } else {
            Keyed::Replayed(v)
        }))
    }

    /// The log version of the commit that carries `key`, if any.
    ///
    /// # Errors
    /// As [`Self::snapshot_if_exists`].
    pub async fn key_version(&self, key: &str) -> Result<Option<u64>> {
        Ok(self
            .snapshot_if_exists()
            .await?
            .and_then(|s| s.idempotency_keys.get(key).copied()))
    }

    /// Creates version 0 with `entry` and nothing else: `true` if this call created it, `false` if another
    /// writer already had. Unlike [`Self::commit`] it never retries on a later version, so a writer that
    /// lost the race can drop the files it listed and read the winner's snapshot instead.
    ///
    /// # Errors
    /// Storage failures; `KRISHIV_UNSUPPORTED_FEATURE` on a store without put-if-absent.
    pub async fn initialize(&self, entry: &LogEntry) -> Result<bool> {
        let put = self
            .io
            .put_if_absent(
                &self.store,
                &self.entry_path(0),
                Bytes::from(encode_entry(entry)),
            )
            .await?;
        // A version 0 that was pruned is taken: the log is not empty.
        match self.live_put(put, 0, entry, false).await? {
            PutIfAbsent::Created => Ok(true),
            PutIfAbsent::Exists => Ok(false),
            PutIfAbsent::Unsupported => Err(crate::error::unsupported(format!(
                "the commit log on a store without put-if-absent ({})",
                self.display
            ))),
        }
    }

    fn conflict(&self, version: u64) -> KrishivError {
        krishiv_common::error::KrishivConcurrentCommit {
            root: self.display.clone(),
            version: version.to_string(),
        }
        .into()
    }

    /// Writes the checkpoint of `version`: a snapshot replayed to there.
    ///
    /// # Errors
    /// `KRISHIV_COMMIT_LOG_CORRUPT` when the log no longer reaches `version` (a writer that stalled
    /// past two later checkpoints finds it pruned): no checkpoint is written, since an empty
    /// replay would claim the version had no files.
    async fn write_checkpoint(&self, version: u64) -> Result<()> {
        let snap = self.snapshot_to(version).await?;
        if snap.version != Some(version) {
            return Err(self.corrupt(&format!(
                "version {version} was pruned before its checkpoint was written"
            )));
        }
        let files: Vec<Value> = snap.files.values().map(encode_file).collect();
        let keys: Vec<Value> = snap
            .idempotency_keys
            .iter()
            .map(|(k, v)| json!([k, v]))
            .collect();
        let mut doc = json!({ "format": FORMAT, "version": version, "files": files });
        if !keys.is_empty() {
            doc["idempotency_keys"] = Value::Array(keys);
        }
        let bytes = serde_json::to_vec(&doc).map_err(|e| internal(e.to_string()))?;
        // Exists: another writer made the same checkpoint.
        self.io
            .put_if_absent(
                &self.store,
                &self.checkpoint_path(version),
                Bytes::from(bytes),
            )
            .await?;
        Ok(())
    }

    /// The snapshot as of `version` (not later).
    async fn snapshot_to(&self, version: u64) -> Result<Snapshot> {
        // The newest checkpoint not past `version`: a later one would be discarded and leave a log whose old
        // entries were pruned unreadable at an older version.
        let (entries, checkpoints) = self.listing().await?;
        let checkpoint = checkpoints.into_iter().rfind(|c| *c <= version);
        self.replay(entries, checkpoint, version).await
    }

    /// Replays the listed `entries` (after `checkpoint`) up to `version`; the entries are read
    /// concurrently and applied in order.
    async fn replay(
        &self,
        entries: Vec<u64>,
        checkpoint: Option<u64>,
        version: u64,
    ) -> Result<Snapshot> {
        let mut snap = Snapshot::default();
        let mut next = 0;
        if let Some(c) = checkpoint.filter(|c| *c <= version) {
            let bytes = self
                .io
                .get_object(&self.store, &self.checkpoint_path(c))
                .await?
                .ok_or_else(|| self.corrupt("a checkpoint vanished"))?;
            snap = self.parse_checkpoint(&bytes, c)?;
            next = c + 1;
        }
        let start = next;
        let wanted: Vec<u64> = entries
            .into_iter()
            .filter(|v| *v >= start && *v <= version)
            .collect();
        // A gap is a corrupt log whatever the reads would return.
        for (i, v) in wanted.iter().enumerate() {
            if *v != next + i as u64 {
                return Err(self.corrupt(&format!("version {} is missing", next + i as u64)));
            }
        }
        // At most 16 reads at once, and each chunk is applied in version order before the next is
        // read: a failed checkpoint leaves the whole log since the last one to replay, and its
        // entries (with their JSON bytes) must not all be held at once.
        for chunk in wanted.chunks(16) {
            let read =
                futures::future::try_join_all(chunk.iter().map(|v| self.read_entry(*v))).await?;
            for (v, (entry, _)) in chunk.iter().zip(read) {
                apply(&mut snap, &entry, *v);
                snap.version = Some(*v);
            }
        }
        Ok(snap)
    }
}

fn apply(snap: &mut Snapshot, entry: &LogEntry, version: u64) {
    if let Some(k) = &entry.idempotency_key {
        snap.idempotency_keys.entry(k.clone()).or_insert(version);
    }
    for r in &entry.remove {
        snap.files.remove(r);
    }
    for f in &entry.add {
        snap.files.insert(f.path.clone(), f.clone());
    }
}

fn encode_file(f: &AddedFile) -> Value {
    let partition: Vec<Value> = f.partition.iter().map(|(k, v)| json!([k, v])).collect();
    json!({ "path": f.path, "size": f.size, "rows": f.rows, "partition": partition })
}

fn decode_file(v: &Value) -> Option<AddedFile> {
    let partition = v["partition"]
        .as_array()?
        .iter()
        .map(|p| {
            let p = p.as_array()?;
            Some((
                p.first()?.as_str()?.to_owned(),
                p.get(1)?.as_str().map(str::to_owned),
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(AddedFile {
        path: v["path"].as_str()?.to_owned(),
        size: v["size"].as_u64()?,
        rows: v["rows"].as_u64()?,
        partition,
    })
}

fn encode_entry(e: &LogEntry) -> Vec<u8> {
    let mode = match e.mode {
        CommitMode::Append => "append",
        CommitMode::Overwrite => "overwrite",
    };
    let doc = json!({
        "format": FORMAT,
        "commit_key": { "query_id": e.query_id, "write_id": e.write_id },
        "job_uuid": e.job_uuid,
        "mode": mode,
        "add": e.add.iter().map(encode_file).collect::<Vec<_>>(),
        "remove": e.remove,
    });
    let mut doc = doc;
    if let Some(k) = &e.idempotency_key {
        doc["idempotency_key"] = Value::String(k.clone());
    }
    // A `Value` of strings and numbers always serializes.
    serde_json::to_vec(&doc).unwrap_or_default()
}

fn decode_entry(bytes: &[u8]) -> std::result::Result<LogEntry, String> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let format = v["format"].as_u64().ok_or("no format")?;
    // N reads N-1 (ADR 0026): an entry from a newer writer is refused.
    if format > FORMAT {
        return Err(format!(
            "entry format {format} is newer than this reader's {FORMAT}"
        ));
    }
    let key = &v["commit_key"];
    let mode = match v["mode"].as_str() {
        Some("append") => CommitMode::Append,
        Some("overwrite") => CommitMode::Overwrite,
        _ => return Err("bad mode".to_owned()),
    };
    let add = v["add"]
        .as_array()
        .ok_or("no add")?
        .iter()
        .map(|f| decode_file(f).ok_or_else(|| "bad file entry".to_owned()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let remove = v["remove"]
        .as_array()
        .ok_or("no remove")?
        .iter()
        .map(|r| {
            r.as_str()
                .map(str::to_owned)
                .ok_or_else(|| "bad remove".to_owned())
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let idempotency_key = match &v["idempotency_key"] {
        Value::Null => None,
        Value::String(k) => Some(k.clone()),
        _ => return Err("bad idempotency_key".to_owned()),
    };
    Ok(LogEntry {
        query_id: key["query_id"].as_str().ok_or("no query_id")?.to_owned(),
        write_id: key["write_id"].as_str().ok_or("no write_id")?.to_owned(),
        job_uuid: v["job_uuid"].as_str().ok_or("no job_uuid")?.to_owned(),
        mode,
        add,
        remove,
        idempotency_key,
    })
}

#[cfg(test)]
mod tests;
