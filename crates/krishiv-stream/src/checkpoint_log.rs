// SPDX-License-Identifier: Apache-2.0
//! The typed layer over a [`CheckpointRoot`] (design D7): the log's entries (`log/<n>.json`),
//! the hints to its newest checkpoint and the three generation files, each created once by one
//! generation's writer, listed and read back for a start (S0 §5.4), and the files a start plans
//! its replay on. After S2 merges, S2's record and cut codec moves in here and the root becomes the
//! object-store implementation of its `CheckpointStore`; this layer's API stays.
//!
//! A read keeps two failures apart: the store's error (the start fails, nothing is decided) and a
//! file that does not decode (a [`CheckpointFileError`], which recovery weighs: a damaged
//! checkpoint may be fallen back from, an intact newer one may not).

use std::collections::BTreeSet;

use futures::StreamExt as _;
use krishiv_common::error::{InternalError, KrishivError, StreamingCheckpointMissingMetadataFile};
use krishiv_types::stream::{EpochId, EpochRecord, SourceSplit};

use crate::checkpoint_file::{CheckpointFileError, WriterId, concurrent_update};
use crate::checkpoint_root::{CheckpointRoot, FoundFile};
use crate::coordinator::retention::Inherited;
use crate::generation::{self, GenerationEnd, GenerationFiles, GenerationRestore, GenerationStart};
use crate::log_entry::{
    EntryBody, EntryHeader, EntryKind, LOG_DIR, decode_entry, encode_entry, entry_path, entry_slot,
};
use crate::log_view::LogView;
use crate::manifest::Manifest;
use crate::marker::{decode_marker, encode_marker, marker_path};
use crate::metadata::{CheckpointMetadata, METADATA_PATH, decode_metadata, encode_metadata};
use crate::record::{EpochCut, RecordHeader, cut_path, decode_record, record_path};
use crate::recovery::{ReplayFiles, StoredRecord};

/// The directory of the hints: empty files, named by the slot of a durable checkpoint.
pub(crate) const HINT_DIR: &str = "log-hints";

/// How many slots [`CheckpointLog::whole`] asks for at once.
const ASKED_AT_ONCE: usize = 64;

pub(crate) fn hint_path(slot: u64) -> String {
    format!("{HINT_DIR}/{slot:020}")
}

pub(crate) fn hint_slot(name: &str) -> Option<u64> {
    (name.len() == 20 && name.bytes().all(|b| b.is_ascii_digit()))
        .then(|| name.parse().ok())
        .flatten()
}

/// What stands above a start in the log ([`CheckpointLog::above`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Above {
    /// A `start`, `fence` or `sealed` entry with an equal or higher token: it replaced the start.
    Replaced {
        /// Its slot.
        slot: u64,
        /// Its token.
        token: Option<u64>,
    },
    /// Only entries that do not replace the start; it reads the log again and starts above them.
    Other {
        /// The highest one's slot.
        slot: u64,
    },
}

fn stored_record(epoch: EpochId, bytes: &[u8]) -> Result<StoredRecord, CheckpointFileError> {
    Ok(StoredRecord {
        header: RecordHeader::decode(epoch, bytes)?,
        record: decode_record(epoch, bytes)?.body,
    })
}

/// How many times a caller lists `log/` while a live run adds entries: [`CheckpointLog::slots`] until two
/// lists agree.
pub(crate) const MAX_LISTS: u32 = 32;

/// The error of a caller that a live run keeps from reading the log or from taking a slot, the last
/// time at `slot`.
pub(crate) fn outrun(slot: Option<u64>) -> KrishivError {
    let message = "another run of this query is alive and writes checkpoints faster than they can \
                   be read and synced here, so this run gave up. Stop that run (a lower commit rate \
                   also helps) and start again";
    let file = slot.map_or_else(|| LOG_DIR.to_owned(), entry_path);
    let cause = InternalError {
        message: message.to_owned(),
    };
    concurrent_update(&file).with_cause(cause.into())
}

/// Which of its three files a generation has under a name in `generations/`.
enum GenerationFile {
    Start,
    Restore,
    End,
}

/// The generation and the file that `name` in `generations/` stands for; `None` for a name that is not
/// ours, as a copy someone left there (`7.bak`).
fn generation_file(name: &str) -> Option<(u32, GenerationFile)> {
    let (g, file) = match name.split_once('.') {
        None => (name, GenerationFile::Start),
        Some((g, "restore")) => (g, GenerationFile::Restore),
        Some((g, "end")) => (g, GenerationFile::End),
        Some(_) => return None,
    };
    Some((g.parse().ok()?, file))
}

/// A checkpoint root as one generation sees it: every file it creates carries `writer`.
#[derive(Debug, Clone)]
pub struct CheckpointLog {
    root: CheckpointRoot,
    writer: WriterId,
}

impl CheckpointLog {
    /// The log of `root`, written by the generation whose id is `writer`.
    #[must_use]
    pub fn new(root: CheckpointRoot, writer: WriterId) -> Self {
        Self { root, writer }
    }

    /// The writing generation's id.
    #[must_use]
    pub fn writer(&self) -> WriterId {
        self.writer
    }

    /// Creates the log entry `slot`: `false` when another writer's entry is there. An entry with
    /// identical bytes is this writer's own create.
    ///
    /// # Errors
    /// The store's error; an entry that does not encode.
    pub async fn create_entry(
        &self,
        slot: u64,
        header: &EntryHeader,
        body: &EntryBody,
    ) -> Result<bool, KrishivError> {
        let bytes = encode_entry(header, body, self.writer)?;
        self.root.create_if_free(&entry_path(slot), bytes).await
    }

    /// Makes the entry `slot`, which was found, outlive a power failure.
    ///
    /// # Errors
    /// As [`CheckpointRoot::sync_found`].
    pub async fn sync_entry(&self, slot: u64) -> Result<(), KrishivError> {
        self.root.sync_found(&entry_path(slot)).await
    }

    /// Whether the files found under the root need a sync ([`CheckpointRoot::needs_syncs`]).
    #[must_use]
    pub fn needs_syncs(&self) -> bool {
        self.root.needs_syncs()
    }

    /// The files under the root now ([`CheckpointRoot::found`]).
    ///
    /// # Errors
    /// The store's error.
    pub async fn found(&self) -> Result<Vec<FoundFile>, KrishivError> {
        self.root.found().await
    }

    /// Those a start's entry rests on ([`CheckpointRoot::found_for_entry`]).
    ///
    /// # Errors
    /// The store's error.
    pub async fn found_for_entry(&self) -> Result<Vec<FoundFile>, KrishivError> {
        self.root.found_for_entry().await
    }

    /// Makes durable what a start `found` under the root ([`CheckpointRoot::sync_all_found`]):
    /// `synced` when every run that wrote there is known to have synced its files. `true` when the
    /// caller has to read everything again.
    ///
    /// # Errors
    /// The store's error.
    pub async fn sync_all_found(
        &self,
        found: Vec<FoundFile>,
        synced: bool,
    ) -> Result<bool, KrishivError> {
        self.root.sync_all_found(found, !synced).await
    }

    /// Makes those of the `found` files durable that came since ([`CheckpointRoot::sync_added`]):
    /// `true` when there were any.
    ///
    /// # Errors
    /// The store's error.
    pub async fn sync_added(&self, found: &[FoundFile]) -> Result<bool, KrishivError> {
        self.root.sync_added(found).await
    }

    /// The entries' slots from `from` on (`None`: all of them), ascending. Other names in `log/`
    /// are ignored. Listed until two lists agree on the newest one: a local directory's listing
    /// is not one moment's.
    ///
    /// # Errors
    /// The store's error; [`outrun`] when a live run has added an entry between any two of
    /// [`MAX_LISTS`] lists, since a list that is not settled may miss one.
    pub async fn slots(&self, from: Option<u64>) -> Result<Vec<u64>, KrishivError> {
        let mut last = self.list_slots(from).await?;
        for _ in 1..MAX_LISTS {
            let again = self.list_slots(from).await?;
            if again.last() == last.last() {
                return Ok(again);
            }
            last = again;
        }
        Err(outrun(last.last().copied()))
    }

    async fn list_slots(&self, from: Option<u64>) -> Result<Vec<u64>, KrishivError> {
        let names = match from.and_then(|slot| slot.checked_sub(1)) {
            None => self.root.list(LOG_DIR).await?,
            Some(before) => {
                let path = entry_path(before);
                let name = path.rsplit('/').next().unwrap_or_default();
                self.root.list_after(LOG_DIR, name).await?
            }
        };
        let mut slots: Vec<u64> = names.iter().filter_map(|name| entry_slot(name)).collect();
        slots.sort_unstable();
        Ok(slots)
    }

    /// The highest hint: the slot of a durable checkpoint, from which a start lists `log/`.
    ///
    /// # Errors
    /// The store's error.
    pub async fn hint(&self) -> Result<Option<u64>, KrishivError> {
        Ok(self.hints().await?.into_iter().max())
    }

    async fn hints(&self) -> Result<Vec<u64>, KrishivError> {
        Ok(self
            .root
            .list(HINT_DIR)
            .await?
            .iter()
            .filter_map(|name| hint_slot(name))
            .collect())
    }

    /// Creates the hint of the durable checkpoint in entry `slot`. A hint only shortens a start's
    /// listing, so a caller may ignore the error.
    ///
    /// # Errors
    /// The store's error.
    pub async fn create_hint(&self, slot: u64) -> Result<(), KrishivError> {
        self.root.create(&hint_path(slot), Vec::new()).await
    }

    /// Deletes the hints below `below`.
    ///
    /// # Errors
    /// The store's error.
    pub async fn clear_hints(&self, below: u64) -> Result<(), KrishivError> {
        for slot in self.hints().await? {
            if slot < below {
                self.root.delete(&hint_path(slot)).await?;
            }
        }
        Ok(())
    }

    /// Reads the next entry of `view`, newest first: `false` when none is left.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when a listed entry is gone (a running query's retention
    /// deleted it); the store's error.
    pub async fn read_next(&self, view: &mut LogView) -> Result<bool, KrishivError> {
        let Some(slot) = view.next_unread() else {
            return Ok(false);
        };
        let path = entry_path(slot);
        let Some(bytes) = self.root.get(&path).await? else {
            return Err(concurrent_update(&path));
        };
        view.push(&bytes);
        Ok(true)
    }

    /// The whole log, every entry read, for a run whose own start is in slot `start`: the listing may
    /// miss any entry, also that one and the checkpoint before it.
    ///
    /// The slots the listing does not show are asked for by name, from the newest down until an entry
    /// says that no checkpoint from the release limit on is below it. An empty slot says nothing: a
    /// checkpoint, a start or a fence may be lost where a checkpoint below it is not. The limit is the
    /// epoch of a checkpoint that is kept, so the walk ends there, above everything that was removed.
    /// Only when that checkpoint is lost does it go on to an older start.
    ///
    /// # Errors
    /// As [`read_next`](Self::read_next).
    pub async fn whole(&self, start: u64) -> Result<LogView, KrishivError> {
        let mut slots = self.slots(None).await?;
        slots.push(start);
        let mut view = LogView::new(slots, None);
        while self.read_next(&mut view).await? {}
        let mut kept_from = Inherited::of(&view).kept_from.0;
        let mut below = (0..=view.head_slot().unwrap_or(start)).rev();
        loop {
            let mut asked = Vec::new();
            let mut more = false;
            for slot in below.by_ref() {
                if view.lists(slot) {
                    if (view.header(slot)).is_some_and(|h| h.is_last_from(kept_from)) {
                        break;
                    }
                } else {
                    asked.push(slot);
                    if asked.len() == ASKED_AT_ONCE {
                        more = true;
                        break;
                    }
                }
            }
            let entries = asked.iter().map(|slot| {
                let path = entry_path(*slot);
                async move { self.root.get(&path).await }
            });
            let entries = futures::future::try_join_all(entries).await?;
            for (slot, bytes) in asked.into_iter().zip(entries) {
                let Some(bytes) = bytes else { continue };
                view.push_unlisted(slot, &bytes);
                kept_from = Inherited::of(&view).kept_from.0;
                if (view.header(slot)).is_some_and(|h| h.is_last_from(kept_from)) {
                    return Ok(view);
                }
            }
            if !more {
                return Ok(view);
            }
        }
    }

    /// Whether an entry is in `slot`, asked by its name: a listing can miss one.
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_entry(&self, slot: u64) -> Result<bool, KrishivError> {
        Ok(self.root.get(&entry_path(slot)).await?.is_some())
    }

    /// What the entries above `slot` say about the start at `slot` with `token`: replaced by the
    /// newest `start`, `fence` or `sealed` entry with an equal or higher token, or only other
    /// entries (checkpoints, lower tokens, unreadable headers) there.
    ///
    /// # Errors
    /// When the store fails.
    pub async fn above(
        &self,
        slot: u64,
        token: Option<u64>,
    ) -> Result<Option<Above>, KrishivError> {
        let mut other = None;
        for s in self
            .slots(Some(slot))
            .await?
            .into_iter()
            .rev()
            .filter(|s| *s > slot)
        {
            let entry = self
                .root
                .get(&entry_path(s))
                .await?
                .map(|b| decode_entry(&b));
            if let Some(Ok(e)) = entry
                && e.kind != EntryKind::Checkpoint
                && e.header.token >= token
            {
                return Ok(Some(Above::Replaced {
                    slot: s,
                    token: e.header.token,
                }));
            }
            other.get_or_insert(Above::Other { slot: s });
        }
        Ok(other)
    }

    /// The writers that have a `start` entry in this root. Those entries are never deleted and a
    /// copied root carries them, so these are the only writers whose staged files this root may
    /// delete. An entry that is gone or cannot be read adds none: its files are then left alone.
    ///
    /// # Errors
    /// When the store fails.
    pub async fn start_writers(&self) -> Result<BTreeSet<WriterId>, KrishivError> {
        let slots = self.slots(None).await?;
        let mut entries = futures::stream::iter(slots)
            .map(|slot| async move { self.root.get(&entry_path(slot)).await })
            .buffer_unordered(16);
        let mut writers = BTreeSet::new();
        while let Some(bytes) = entries.next().await {
            if let Some(Ok(entry)) = bytes?.map(|b| decode_entry(&b))
                && entry.kind == EntryKind::Start
            {
                writers.insert(entry.writer);
            }
        }
        Ok(writers)
    }

    /// The log as a start sees it: listed from the highest hint and read down to the newest
    /// checkpoint, or from the first entry when the hint does not lead to a readable one.
    ///
    /// # Errors
    /// As [`read_next`](Self::read_next).
    pub async fn view(&self) -> Result<LogView, KrishivError> {
        let hint = self.hint().await?;
        let mut view = LogView::new(self.slots(hint).await?, hint);
        self.read_to_checkpoint(&mut view).await?;
        if view.needs_whole_log() && !self.extend(&mut view).await? {
            view = LogView::new(self.slots(None).await?, None);
        }
        self.read_to_checkpoint(&mut view).await?;
        Ok(view)
    }

    /// Lists the whole log for `view` and keeps what was read; `false` when the log has a newer
    /// entry by now, so what `view` says is out of date.
    ///
    /// # Errors
    /// The store's error.
    pub async fn extend(&self, view: &mut LogView) -> Result<bool, KrishivError> {
        Ok(view.extend(self.slots(None).await?))
    }

    async fn read_to_checkpoint(&self, view: &mut LogView) -> Result<(), KrishivError> {
        while view.candidates().next().is_none() && self.read_next(view).await? {}
        Ok(())
    }

    /// Reads the epoch record of `epoch`: `None` when absent, the decode error when it does not
    /// read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn record(
        &self,
        epoch: EpochId,
    ) -> Result<Option<Result<StoredRecord, CheckpointFileError>>, KrishivError> {
        let bytes = self.root.get(&record_path(epoch)).await?;
        Ok(bytes.map(|bytes| stored_record(epoch, &bytes)))
    }

    /// What a start from `restored` plans its replay on: the records, cuts and commit markers
    /// above it. `required` is the newest checkpoint's epoch after a fall-back to an older one.
    /// Records and cuts of starts below `rollback_slot` do not count: they are left out (also when
    /// only their body is damaged), as are their epochs' commit markers, and only their names keep
    /// their epochs taken.
    ///
    /// # Errors
    /// The store's error.
    pub async fn replay_files(
        &self,
        restored: Option<&Manifest>,
        required: Option<EpochId>,
        rollback_slot: Option<u64>,
    ) -> Result<ReplayFiles, KrishivError> {
        let from = restored.map(|m| m.epoch);
        let above = |epoch: EpochId| from.is_none_or(|from| epoch > from);
        let rolled_back = |start_slot: Result<u64, CheckpointFileError>| {
            rollback_slot.is_some_and(|slot| start_slot.is_ok_and(|start| start < slot))
        };
        let mut files = ReplayFiles {
            restored: from,
            required,
            ..ReplayFiles::default()
        };
        if let Some(m) = restored {
            files.positioned.extend(m.source_offsets.keys().cloned());
            for (source, splits) in &m.ended_splits {
                files
                    .positioned
                    .extend(splits.iter().map(|split| SourceSplit {
                        source: *source,
                        split: split.clone(),
                    }));
            }
        }
        let mut undone = BTreeSet::new();
        for name in self.root.list("epochs").await? {
            let Some(stem) = name.strip_suffix(".json") else {
                continue;
            };
            let (number, is_cut) = match stem.strip_suffix(".cut") {
                Some(number) => (number, true),
                None => (stem, false),
            };
            let Ok(epoch) = number.parse().map(EpochId) else {
                continue;
            };
            files.newest_name = files.newest_name.max(Some(epoch));
            if !above(epoch) {
                continue;
            }
            // A file gone since the listing is left out: the plan refuses it if it is needed.
            if is_cut {
                if let Some(bytes) = self.root.get(&cut_path(epoch)).await? {
                    if rolled_back(EpochCut::decode_start_slot(&bytes)) {
                        undone.insert(epoch);
                    } else {
                        let cut = EpochCut::decode(epoch, &bytes).map(|cut| cut.body);
                        files.cuts.insert(epoch, cut);
                    }
                }
            } else if let Some(bytes) = self.root.get(&record_path(epoch)).await? {
                if rolled_back(RecordHeader::decode(epoch, &bytes).map(|h| h.start_slot)) {
                    undone.insert(epoch);
                } else {
                    files.records.insert(epoch, stored_record(epoch, &bytes));
                }
            }
        }
        files.markers = self
            .commit_epochs()
            .await?
            .into_iter()
            .map(EpochId)
            .filter(|epoch| above(*epoch) && !undone.contains(epoch))
            .collect();
        Ok(files)
    }

    /// Creates `generations/<g>` (S0 §5.4 step 2).
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another start took generation `g`; the store's error.
    pub async fn create_start(&self, g: u32, start: &GenerationStart) -> Result<(), KrishivError> {
        let bytes = start.encode(self.writer)?;
        self.root.create(&GenerationStart::path(g), bytes).await
    }

    /// Creates `generations/<g>.restore` (step 3a's outcome).
    ///
    /// # Errors
    /// As [`create_start`](Self::create_start).
    pub async fn create_restore(
        &self,
        g: u32,
        restore: &GenerationRestore,
    ) -> Result<(), KrishivError> {
        let bytes = restore.encode(self.writer)?;
        self.root.create(&GenerationRestore::path(g), bytes).await
    }

    /// Creates `generations/<g>.end`.
    ///
    /// # Errors
    /// As [`create_start`](Self::create_start).
    pub async fn create_end(&self, g: u32, end: &GenerationEnd) -> Result<(), KrishivError> {
        let bytes = end.encode(self.writer)?;
        self.root.create(&GenerationEnd::path(g), bytes).await
    }

    /// The generations above `after` (all of them for `None`), ascending, with `generations/<g>`
    /// decoded and whether its `.restore` and `.end` exist; for a generation listed with an `.end`
    /// and no `.restore`, the `.restore` is read once after the listing, since a listing need not
    /// be in key order (a generation that wrote both during it). Records at or below `after` are not
    /// read, so an old damaged one does not stop a start. A `.restore` or `.end` without its
    /// `generations/<g>` (always created first) reads as a damaged record.
    ///
    /// # Errors
    /// The store's error.
    pub async fn generations(
        &self,
        after: Option<u32>,
    ) -> Result<Vec<GenerationFiles>, KrishivError> {
        let mut seen = std::collections::BTreeMap::<u32, (bool, bool, bool)>::new();
        for name in self.root.list("generations").await? {
            let Some((g, which)) = generation_file(&name) else {
                continue;
            };
            if after.is_some_and(|a| g <= a) {
                continue;
            }
            let e = seen.entry(g).or_default();
            match which {
                GenerationFile::Start => e.0 = true,
                GenerationFile::Restore => e.1 = true,
                GenerationFile::End => e.2 = true,
            }
        }
        let mut out = Vec::with_capacity(seen.len());
        for (g, (has_start, mut restored, ended)) in seen {
            if ended && !restored {
                // The generation would be skipped as one that cloned nothing (D5 r5). A listing
                // is not ordered on every store (a local root), so `.restore` written before the
                // `.end` may be missed: look for it once more (Fable r1 P3 3).
                restored = self.root.get(&GenerationRestore::path(g)).await?.is_some();
            }
            let start = if has_start {
                match self.root.get(&GenerationStart::path(g)).await? {
                    Some(b) => GenerationStart::decode(&b),
                    None => Err(missing_start()),
                }
            } else {
                Err(missing_start())
            };
            let end = if ended {
                self.root
                    .get(&GenerationEnd::path(g))
                    .await?
                    .map(|b| GenerationEnd::decode(&b))
            } else {
                None
            };
            out.push(GenerationFiles {
                generation: g,
                start,
                restored,
                end,
            });
        }
        Ok(out)
    }

    /// [`CheckpointRoot::require_exclusive_create`] of the root.
    ///
    /// # Errors
    /// As there.
    pub async fn require_exclusive_create(&self) -> Result<(), KrishivError> {
        self.root.require_exclusive_create().await
    }

    /// The root's location in its store, for error messages.
    #[must_use]
    pub fn location(&self) -> String {
        self.root.location()
    }

    /// Whether the query's `metadata` file exists (S0 §5.4 step 1).
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_metadata(&self) -> Result<bool, KrishivError> {
        Ok(self.root.get(METADATA_PATH).await?.is_some())
    }

    /// The checkpoint's metadata; a new checkpoint gets `new`. Called before the first generation.
    ///
    /// # Errors
    /// `STREAMING_CHECKPOINT_MISSING_METADATA_FILE` when the file is missing from a checkpoint that
    /// holds epochs, `CONCURRENT_STREAM_LOG_UPDATE` when another start created it first, an
    /// unreadable file, or the store's error.
    pub async fn open_metadata(
        &self,
        new: CheckpointMetadata,
    ) -> Result<CheckpointMetadata, KrishivError> {
        if let Some(bytes) = self.root.get(METADATA_PATH).await? {
            return Ok(decode_metadata(&bytes)?.body);
        }
        self.check_no_epochs().await?;
        self.root
            .create(METADATA_PATH, encode_metadata(&new, self.writer)?)
            .await?;
        Ok(new)
    }

    /// Refuses a checkpoint that holds epochs, for a caller that found no `metadata` (S0 §5.4
    /// step 1).
    ///
    /// # Errors
    /// `STREAMING_CHECKPOINT_MISSING_METADATA_FILE`, or the store's error.
    pub(crate) async fn check_no_epochs(&self) -> Result<(), KrishivError> {
        if self.has_epoch_records().await? || !self.slots(None).await?.is_empty() {
            return Err(StreamingCheckpointMissingMetadataFile {
                checkpoint_location: self.location(),
            }
            .into());
        }
        Ok(())
    }

    /// Whether `epochs/` holds any file (S0 §5.4 step 1).
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_epoch_records(&self) -> Result<bool, KrishivError> {
        Ok(!self.root.list("epochs").await?.is_empty())
    }

    /// The epochs that have a file in `epochs/`, a record or a continuous cut, ascending.
    ///
    /// # Errors
    /// The store's error.
    pub async fn record_epochs(&self) -> Result<Vec<u64>, KrishivError> {
        let mut epochs: Vec<u64> = self
            .root
            .list("epochs")
            .await?
            .iter()
            .filter_map(|name| name.split('.').next()?.parse().ok())
            .collect();
        epochs.sort_unstable();
        epochs.dedup();
        Ok(epochs)
    }

    /// The epochs that have a commit marker `commits/<c>` (S0 §5.4 step 3), ascending.
    ///
    /// # Errors
    /// The store's error.
    pub async fn commit_epochs(&self) -> Result<Vec<u64>, KrishivError> {
        let mut epochs: Vec<u64> = self
            .root
            .list("commits")
            .await?
            .iter()
            .filter_map(|name| name.strip_suffix(".json").unwrap_or(name).parse().ok())
            .collect();
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// Reads group `c`'s commit marker: `None` when absent, the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn marker(
        &self,
        c: EpochId,
    ) -> Result<Option<Result<EpochId, CheckpointFileError>>, KrishivError> {
        let bytes = self.root.get(&marker_path(c)).await?;
        Ok(bytes.map(|b| decode_marker(c, &b).map(|m| m.body)))
    }

    /// Creates group `c`'s commit marker (S0 §5.3 step 4), once every sink returned.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer created it; the store's error.
    pub async fn create_marker(&self, c: EpochId) -> Result<(), KrishivError> {
        let bytes = encode_marker(c, self.writer)?;
        self.root.create(&marker_path(c), bytes).await
    }

    /// Reads `generations/<g>.restore`: `None` when absent, the decode error when it does not
    /// read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn restore(
        &self,
        g: u32,
    ) -> Result<Option<Result<GenerationRestore, CheckpointFileError>>, KrishivError> {
        let bytes = self.root.get(&GenerationRestore::path(g)).await?;
        Ok(bytes.map(|b| GenerationRestore::decode(&b)))
    }

    /// The highest generation that has any of its three files, from the listing only. Other names in the
    /// directory do not count.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_generation(&self) -> Result<Option<u32>, KrishivError> {
        Ok(self
            .root
            .list("generations")
            .await?
            .iter()
            .filter_map(|name| Some(generation_file(name)?.0))
            .max())
    }

    /// The newest generation with a `generations/<g>.restore`, and that file; the decode error
    /// when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_restore(
        &self,
    ) -> Result<Option<(u32, Result<GenerationRestore, CheckpointFileError>)>, KrishivError> {
        let names = self.root.list("generations").await?;
        let Some(g) = names
            .iter()
            .filter_map(|n| n.strip_suffix(".restore")?.parse::<u32>().ok())
            .max()
        else {
            return Ok(None);
        };
        Ok(self
            .root
            .get(&GenerationRestore::path(g))
            .await?
            .map(|b| (g, GenerationRestore::decode(&b))))
    }

    /// The newest epoch record, and its epoch; the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_record(
        &self,
    ) -> Result<Option<(EpochId, Result<EpochRecord, CheckpointFileError>)>, KrishivError> {
        let names = self.root.list("epochs").await?;
        // `<e>.cut.json` does not parse as a number.
        let Some(epoch) = names
            .iter()
            .filter_map(|n| n.strip_suffix(".json")?.parse::<u64>().ok())
            .max()
            .map(EpochId)
        else {
            return Ok(None);
        };
        Ok(self
            .root
            .get(&record_path(epoch))
            .await?
            .map(|b| (epoch, decode_record(epoch, &b).map(|d| d.body))))
    }

    /// Reads `generations/<g>.end`: `None` when absent, the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn end(
        &self,
        g: u32,
    ) -> Result<Option<Result<GenerationEnd, CheckpointFileError>>, KrishivError> {
        Ok(self
            .root
            .get(&GenerationEnd::path(g))
            .await?
            .map(|b| GenerationEnd::decode(&b)))
    }

    /// The downgrade check (S0 §5.4 step 3, design D5) against the store: the generations above
    /// `after`, the generation of the newest readable manifest.
    ///
    /// # Errors
    /// As [`generation::check_downgrade`], and the store's error.
    pub async fn check_downgrade(
        &self,
        after: Option<u32>,
        reads: u16,
        stores: &[String],
    ) -> Result<(), KrishivError> {
        generation::check_downgrade(&self.generations(after).await?, after, reads, stores)
    }
}

fn missing_start() -> CheckpointFileError {
    CheckpointFileError::Header("the generation record is missing".to_owned())
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::CheckpointLog;
}

#[cfg(test)]
mod tests;
