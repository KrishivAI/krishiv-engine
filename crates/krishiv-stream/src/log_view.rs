// SPDX-License-Identifier: Apache-2.0
//! What a listing of `log/` says to a start: the head, the checkpoints it may restore, newest
//! first, and the numbers the next entry takes.
//!
//! No I/O here. The caller lists the directory, then reads the entry [`LogView::next_unread`]
//! names and hands its bytes to [`LogView::push`], for as long as it needs older ones: an entry
//! can be a large manifest, and a start mostly needs the head and the newest checkpoint.
//!
//! The maxima come from the head alone, because each entry carries them forward. So entries that
//! retention deleted, and a start that was never accepted, need no rule of their own.

use krishiv_types::stream::EpochId;

use krishiv_common::error::{InternalError, KrishivError, KrishivStreamWriterFencedSealed};

use crate::checkpoint_file::{CheckpointFileError, refused_file};
use crate::log_entry::{EntryBody, EntryHeader, EntryKind, LogEntry, decode_entry, entry_path};
use crate::manifest::Manifest;

/// Why a log takes no further entry of this build. The start that finds it writes nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogHeadError {
    /// The newest entry's header does not read: its maxima are unknown, so no fall-back is
    /// possible either.
    #[error("the newest log entry {path} cannot be read: {source}")]
    Unreadable {
        /// The file, under the checkpoint root.
        path: String,
        /// What is wrong with it.
        source: CheckpointFileError,
    },
    /// The newest entry is a seal: no start and no fence follows it.
    #[error("the log is sealed by its entry {slot}")]
    Sealed {
        /// The seal's number.
        slot: u64,
    },
    /// No number is left for an entry or a generation.
    #[error("the log after {path} has no number left")]
    Exhausted {
        /// The newest entry.
        path: String,
    },
}

impl From<LogHeadError> for KrishivError {
    fn from(e: LogHeadError) -> Self {
        let message = e.to_string();
        match e {
            LogHeadError::Unreadable { source, .. } => refused_file(message, Some(source)),
            LogHeadError::Sealed { slot } => KrishivStreamWriterFencedSealed {
                slot: slot.to_string(),
            }
            .into(),
            LogHeadError::Exhausted { .. } => InternalError { message }.into(),
        }
    }
}

/// An entry that is a checkpoint, or that may be one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Candidate<'a> {
    /// The entry's number.
    pub slot: u64,
    /// Its header; none when that cannot be used, and then its kind is unknown too.
    pub header: Option<&'a EntryHeader>,
    /// The manifest, or why it cannot be used. An error that is not
    /// [`CheckpointFileError::is_corrupt`] is an intact file: it is never skipped.
    pub manifest: Result<&'a Manifest, &'a CheckpointFileError>,
}

/// A listing of the log and the entries read from it so far.
#[derive(Debug, Clone)]
pub struct LogView {
    /// The entries listed, ascending.
    slots: Vec<u64>,
    /// The hint the listing began at; none for a listing of the whole log.
    from: Option<u64>,
    /// The newest entries, newest first.
    read: Vec<Result<LogEntry, CheckpointFileError>>,
}

impl LogView {
    /// The view of a listing in any order; `from` is the hint it began at, none for the whole
    /// log.
    #[must_use]
    pub fn new(mut slots: Vec<u64>, from: Option<u64>) -> Self {
        slots.sort_unstable();
        slots.dedup();
        Self {
            slots,
            from,
            read: Vec::new(),
        }
    }

    /// The newest entry's number; none for an empty log.
    #[must_use]
    pub fn head_slot(&self) -> Option<u64> {
        self.slots.last().copied()
    }

    /// The newest entry not read yet.
    #[must_use]
    pub fn next_unread(&self) -> Option<u64> {
        self.slots.iter().rev().nth(self.read.len()).copied()
    }

    /// Takes the bytes of the entry [`Self::next_unread`] names; ignored when there is none.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.next_unread().is_some() {
            self.read.push(decode_entry(bytes));
        }
    }

    /// Whether the listing shows the entry in `slot`.
    #[must_use]
    pub fn lists(&self, slot: u64) -> bool {
        self.slots.binary_search(&slot).is_ok()
    }

    /// The header of the entry in `slot`; `None` when it was not read or its header cannot be used.
    #[must_use]
    pub fn header(&self, slot: u64) -> Option<&EntryHeader> {
        let at = self.slots.binary_search(&slot).ok()?;
        let entry = self.read.get(self.slots.len() - 1 - at)?;
        entry.as_ref().ok().map(|e| &e.header)
    }

    /// Takes the bytes of the entry in `slot`, which the listing missed. Ignored when the listing
    /// shows it, or an entry above it was not read yet.
    pub fn push_unlisted(&mut self, slot: u64, bytes: &[u8]) {
        let at = self.slots.partition_point(|s| *s < slot);
        let above = self.slots.len() - at;
        if !self.lists(slot) && above <= self.read.len() {
            self.slots.insert(at, slot);
            self.read.insert(above, decode_entry(bytes));
        }
    }

    /// The newest entry, also a seal; `None` for an empty log and before the head was read.
    ///
    /// # Errors
    /// [`LogHeadError::Unreadable`].
    pub fn head_entry(&self) -> Result<Option<(u64, &LogEntry)>, LogHeadError> {
        let (Some(slot), Some(entry)) = (self.head_slot(), self.read.first()) else {
            return Ok(None);
        };
        match entry {
            Err(source) => Err(LogHeadError::Unreadable {
                path: entry_path(slot),
                source: source.clone(),
            }),
            Ok(e) => Ok(Some((slot, e))),
        }
    }

    /// The header the next entry follows; `None` for an empty log and before the head was read.
    ///
    /// # Errors
    /// [`LogHeadError`] when nothing may be written after it.
    pub fn head(&self) -> Result<Option<&EntryHeader>, LogHeadError> {
        match self.head_entry()? {
            Some((slot, e)) if e.kind == EntryKind::Sealed => Err(LogHeadError::Sealed { slot }),
            head => Ok(head.map(|(_, e)| &e.header)),
        }
    }

    /// The number and the generation of the start that follows the head.
    ///
    /// # Errors
    /// As [`Self::head`], and [`LogHeadError::Exhausted`].
    pub fn next_start(&self) -> Result<(u64, u32), LogHeadError> {
        let head = self.head()?;
        let Some(slot) = self.head_slot() else {
            return Ok((0, 0));
        };
        let generation = match head.and_then(|h| h.max_generation) {
            None => Some(0),
            Some(g) => g.checked_add(1),
        };
        slot.checked_add(1)
            .zip(generation)
            .ok_or_else(|| LogHeadError::Exhausted {
                path: entry_path(slot),
            })
    }

    /// `B_max`: the highest epoch that had a checkpoint, readable or not.
    ///
    /// # Errors
    /// As [`Self::head`].
    pub fn highest_epoch(&self) -> Result<Option<EpochId>, LogHeadError> {
        Ok(self
            .head()?
            .and_then(|h| h.max_epoch.max(h.rebuilt_epoch))
            .map(EpochId))
    }

    /// Whether an entry above `slot`, among those read so far, is a fence with `token`.
    #[must_use]
    pub fn fenced_above(&self, slot: u64, token: u64) -> bool {
        self.slots
            .iter()
            .rev()
            .zip(&self.read)
            .take_while(|(s, _)| **s > slot)
            .filter_map(|(_, e)| e.as_ref().ok())
            .any(|e| e.kind == EntryKind::Fence && e.header.token == Some(token))
    }

    /// The entries read so far, newest first.
    pub fn entries(&self) -> impl Iterator<Item = (u64, Result<&LogEntry, &CheckpointFileError>)> {
        self.slots
            .iter()
            .rev()
            .zip(&self.read)
            .map(|(&slot, entry)| (slot, entry.as_ref()))
    }

    /// The checkpoints among the entries read so far, newest first, with the entries whose header
    /// cannot be used, since each may be one.
    pub fn candidates(&self) -> impl Iterator<Item = Candidate<'_>> {
        self.slots
            .iter()
            .rev()
            .zip(&self.read)
            .filter_map(|(&slot, entry)| {
                let (header, manifest) = match entry {
                    Err(e) => (None, Err(e)),
                    Ok(e) if e.kind != EntryKind::Checkpoint => return None,
                    Ok(e) => match &e.body {
                        Ok(EntryBody::Checkpoint(m)) => (Some(&e.header), Ok(&**m)),
                        // The codec gives a checkpoint no other body.
                        Ok(_) => return None,
                        Err(why) => (Some(&e.header), Err(why)),
                    },
                };
                Some(Candidate {
                    slot,
                    header,
                    manifest,
                })
            })
    }

    /// Whether the entries read so far cannot be judged without a listing of the whole log: this
    /// one began at a hint and does not hold the hint's entry, its newest checkpoint does not
    /// read, or it holds none although the log had one.
    ///
    /// The caller also lists the whole log before it passes over a checkpoint that reads and
    /// fails a later check.
    #[must_use]
    pub fn needs_whole_log(&self) -> bool {
        let Some(from) = self.from else {
            return false;
        };
        if self.slots.first() != Some(&from) {
            return true;
        }
        match self.candidates().next() {
            Some(newest) => newest.manifest.is_err(),
            None => {
                self.next_unread().is_none()
                    && self
                        .read
                        .first()
                        .is_some_and(|e| e.as_ref().is_ok_and(|e| e.header.max_epoch.is_some()))
            }
        }
    }

    /// Replaces a listing that began at a hint by one of the whole log and keeps what was read:
    /// an entry never changes. `false`, with nothing changed, when the head is another one: the
    /// caller starts over with a new view.
    #[must_use]
    pub fn extend(&mut self, whole: Vec<u64>) -> bool {
        let whole = Self::new(whole, None);
        if whole.head_slot() != self.head_slot() {
            return false;
        }
        // Whatever this view listed stays, so the entries read keep their places.
        let mut slots = whole.slots;
        slots.extend_from_slice(&self.slots);
        let first = self.slots.first().copied();
        slots.retain(|s| first.is_none_or(|f| *s < f) || self.slots.binary_search(s).is_ok());
        slots.sort_unstable();
        slots.dedup();
        self.slots = slots;
        self.from = None;
        true
    }

    /// Whether a checkpoint lies between the one in entry `restored` and the newest the log had
    /// (S0 §5.4 step 3a, condition iv-a). Every entry above `restored` must have been read.
    ///
    /// An entry whose header cannot be used counts as a checkpoint. One such entry is taken for
    /// the newest checkpoint itself when no readable header is that one's: entries above a
    /// restorable checkpoint are never deleted, so it must be among them.
    ///
    /// # Errors
    /// As [`Self::head`].
    pub fn checkpoint_between(&self, restored: u64) -> Result<bool, LogHeadError> {
        let head = self.head()?;
        let newest = head.and_then(|h| h.max_epoch);
        // An epoch bound rebuilt by a fence belongs to no entry.
        let rebuilt = head.is_some_and(|h| h.rebuilt_epoch > h.max_epoch);
        let (mut others, mut unknown, mut found) = (0_usize, 0_usize, false);
        for c in self.candidates().take_while(|c| c.slot > restored) {
            match c.header {
                None => unknown += 1,
                Some(h) if h.epoch == newest && !rebuilt => found = true,
                Some(_) => others += 1,
            }
        }
        if !found && !rebuilt {
            unknown = unknown.saturating_sub(1);
        }
        Ok(others + unknown > 0)
    }
}

#[cfg(test)]
mod tests;
