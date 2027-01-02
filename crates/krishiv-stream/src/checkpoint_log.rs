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

use bytes::Bytes;
use futures::StreamExt as _;
use krishiv_common::error::{KrishivError, StreamingCheckpointMissingMetadataFile};
use krishiv_types::stream::{EpochId, EpochRecord, SourceSplit};

use crate::checkpoint_file::{CheckpointFileError, WriterId, concurrent_update};
use crate::checkpoint_root::CheckpointRoot;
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

/// How often [`CheckpointLog::slots`] lists the log at most.
const LISTINGS: usize = 16;

/// How many slots [`CheckpointLog::slots`] looks up by name at most; over a wider gap it lists again.
const LOOKED_UP: u64 = 64;

/// How many slots in a row [`CheckpointLog::above`] looks up by name when no listing shows an entry.
const NAMED: u64 = 8;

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

    /// The entries' slots from `from` on (`None`: all of them), ascending. Other names in `log/`
    /// are ignored. Every entry there was when this was called is in it, and no entry below its
    /// newest one is missing, except those that retention deleted since.
    ///
    /// A local directory's listing is not one moment's: it can show an entry and miss the one
    /// before it. So the log is listed twice. Of the second list, all entries up to the newest of
    /// the first are sure, since they were there before it began. An entry between that one and the
    /// second list's own newest is looked up by name when the list does not show it; when there are
    /// more than [`LOOKED_UP`] slots between the two, a further list takes the place of the second.
    /// Nothing that list shows is left out: a slot that retention freed can be taken again, so an older
    /// entry may be a new one with the newest checkpoint above it.
    ///
    /// The newest slot of the log never goes down, because retention deletes an entry only once a
    /// newer one is there. So a list that ends below a slot seen before missed the newest entry,
    /// and the log is listed again, [`LISTINGS`] times at most.
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when every list missed the newest entry or had too many new
    /// slots; the store's error.
    pub async fn slots(&self, from: Option<u64>) -> Result<Vec<u64>, KrishivError> {
        let Some(mut seen) = self.list_slots(from).await?.last().copied() else {
            return Ok(Vec::new());
        };
        for _ in 1..LISTINGS {
            let mut slots = self.list_slots(from).await?;
            let Some(newest) = slots.last().copied().filter(|newest| *newest >= seen) else {
                continue;
            };
            if newest - seen > LOOKED_UP {
                seen = newest;
                continue;
            }
            let listed = slots.len();
            for slot in seen.saturating_add(1)..newest {
                if slots[..listed].binary_search(&slot).is_err()
                    && self.root.get(&entry_path(slot)).await?.is_some()
                {
                    slots.push(slot);
                }
            }
            slots.sort_unstable();
            return Ok(slots);
        }
        Err(concurrent_update(&entry_path(seen)))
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

    /// Creates the hint of the durable checkpoint in entry `slot`. A caller may
    /// ignore the error, but then deletes no entry below `slot`: [`above`](Self::above) relies on it.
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

    /// What the entries above `slot` say about the start at `slot` with `token`: replaced by the
    /// newest `start`, `fence` or `sealed` entry with an equal or higher token, or only other
    /// entries (checkpoints, lower tokens, unreadable headers) there.
    ///
    /// Two listings, as in [`slots`](Self::slots), but an entry that either of them shows counts:
    /// retention may delete the newest entry of the first before the second, which then shows only
    /// entries that came after it. An entry that is gone again still stood above the start.
    ///
    /// A query that retains one checkpoint may replace it during each listing, so that none shows
    /// it. When both show nothing, the slots of the hints and those after each are looked up by name
    /// ([`above_by_name`](Self::above_by_name)).
    ///
    /// # Errors
    /// When the store fails.
    pub async fn above(
        &self,
        slot: u64,
        token: Option<u64>,
    ) -> Result<Option<Above>, KrishivError> {
        let mut slots: BTreeSet<u64> = self.list_slots(Some(slot)).await?.into_iter().collect();
        slots.extend(self.list_slots(Some(slot)).await?);
        let what = |slot: u64, bytes: Option<&Bytes>| match bytes.map(|b| decode_entry(b)) {
            Some(Ok(e)) if e.kind != EntryKind::Checkpoint && e.header.token >= token => {
                Above::Replaced {
                    slot,
                    token: e.header.token,
                }
            }
            _ => Above::Other { slot },
        };
        let mut other = None;
        for s in slots.into_iter().rev().filter(|s| *s > slot) {
            let entry = self.root.get(&entry_path(s)).await?;
            match what(s, entry.as_ref()) {
                replaced @ Above::Replaced { .. } => return Ok(Some(replaced)),
                found @ Above::Other { .. } => other.get_or_insert(found),
            };
        }
        if other.is_none() {
            let named = self.above_by_name(slot).await?;
            other = named.map(|(slot, bytes)| what(slot, bytes.as_ref()));
        }
        Ok(other)
    }

    /// An entry above `slot` that is found by name, and its bytes when it was read.
    ///
    /// Retention deletes an entry only once a hint to a newer one is there. So when `slot` was free because its
    /// entry was deleted, the running query has a hint above `slot` before this is called, and the entry of its
    /// newest hint is there until a still newer hint is. [`NAMED`] slots from every hint above `slot` on are
    /// looked up, as any hint can be without its entry: a copied root can have a higher one, and a clean-up that failed
    /// leaves lower ones. The lowest goes first: when the query moves on from it, the next slots are looked up later,
    /// or only the second listing of the hints shows where it is.
    ///
    /// The newest two hints are kept, so a listing misses them only when the query writes two checkpoints while it
    /// runs. A query stays unseen when it does so during the second listing and the look-ups missed it too: it did the
    /// same during the first listing, or was more than [`NAMED`] slots past its hints by then.
    ///
    /// Without a hint the slots right above `slot` are looked up, which also finds a
    /// query of an older version: it deletes entries without a hint. Where no query writes, all of them find nothing:
    /// that usual case costs two listings of the hints and [`NAMED`] reads, and up to as many for each further hint.
    async fn above_by_name(&self, slot: u64) -> Result<Option<(u64, Option<Bytes>)>, KrishivError> {
        let hints = self.hints_above(slot).await?;
        let first = hints.is_empty().then(|| slot.saturating_add(1));
        let named: BTreeSet<u64> = (hints.iter().copied().chain(first))
            .flat_map(|from| from..from.saturating_add(NAMED))
            .collect();
        for at in named {
            if let Some(bytes) = self.root.get(&entry_path(at)).await? {
                return Ok(Some((at, Some(bytes))));
            }
        }
        // The query may be further ahead than that.
        let now = self.hints_above(slot).await?;
        Ok(now.difference(&hints).last().map(|slot| (*slot, None)))
    }

    async fn hints_above(&self, slot: u64) -> Result<BTreeSet<u64>, KrishivError> {
        let hints = self.hints().await?;
        Ok(hints.into_iter().filter(|hint| *hint > slot).collect())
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
            let (g, which) = match name.split_once('.') {
                None => (name.as_str(), 0),
                Some((g, "restore")) => (g, 1),
                Some((g, "end")) => (g, 2),
                Some(_) => continue,
            };
            let Ok(g) = g.parse::<u32>() else { continue };
            if after.is_some_and(|a| g <= a) {
                continue;
            }
            let e = seen.entry(g).or_default();
            match which {
                0 => e.0 = true,
                1 => e.1 = true,
                _ => e.2 = true,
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

    /// The highest generation that has a record of any of its three files, from the listing only.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_generation(&self) -> Result<Option<u32>, KrishivError> {
        Ok(self
            .root
            .list("generations")
            .await?
            .iter()
            .filter_map(|name| {
                let g = name.split_once('.').map_or(name.as_str(), |(g, _)| g);
                g.parse::<u32>().ok()
            })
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
    ) -> Result<(), KrishivError> {
        generation::check_downgrade(&self.generations(after).await?, after, reads)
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
