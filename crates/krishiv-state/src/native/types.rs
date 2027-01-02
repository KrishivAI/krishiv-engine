// SPDX-License-Identifier: Apache-2.0
//! The border inside the shared store: what the commit side (handles, seal, manifest, release) and the file side
//! (data files, reads, merges) pass to each other. The file side never writes a manifest, never deletes an object
//! and never decides what is live. These are in-memory types; `manifest.rs` and `file/` own the stored bytes.

use std::collections::HashSet;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_types::stream::EpochId;

use super::files::StoreError;
use crate::key::{KEY_HEAD_BYTES, StateSlot, key_group_of, slot_of};

/// The longest key bound a manifest keeps, in bytes, key group and slot included.
pub const MAX_BOUND_BYTES: usize = 64;

/// The part that `commit_epoch` hands over: after every spill of its epoch.
pub const LAST_PART: u32 = u32::MAX;

/// The age of rows and cuts: the epoch, and inside it the number of the spill. A row is hidden by a newer row of its
/// key and by a cut with a **greater** stamp. A cut leaves rows of its own stamp alone: the handle that recorded it
/// has already dropped the rows of its buffer that came before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp {
    /// The epoch the writes became part of.
    pub epoch: EpochId,
    /// The spill inside the epoch, [`LAST_PART`] for what `commit_epoch` hands over.
    pub part: u32,
}

/// The stamp of a cut. Until an epoch is sealed nobody knows its number, so a cut stored in a data file may take
/// the epoch from the file's manifest entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CutStamp {
    /// This part of the epoch of the file that holds the cut.
    OfFile {
        /// The spill inside that epoch.
        part: u32,
    },
    /// This stamp, wherever the cut is stored.
    Fixed(Stamp),
}

impl CutStamp {
    /// The stamp of a cut read from a file whose entry has the epoch `file`.
    #[must_use]
    pub fn resolve(self, file: EpochId) -> Stamp {
        match self {
            Self::OfFile { part } => Stamp { epoch: file, part },
            Self::Fixed(at) => at,
        }
    }
}

/// A range delete: it hides every older row of `slot` in the key groups `groups` whose user key is in
/// `[from, to)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cut {
    /// The one slot it is about.
    pub slot: StateSlot,
    /// The key groups it is about.
    pub groups: Range<u32>,
    /// First user key it hides; empty from the start of the slot.
    pub from: Bytes,
    /// First user key it leaves; `None` to the end of the slot.
    pub to: Option<Bytes>,
    /// Its age.
    pub at: CutStamp,
}

impl Cut {
    /// This cut with the stamp it has in a file of the epoch `epoch`.
    #[must_use]
    pub fn fixed(&self, epoch: EpochId) -> Self {
        let at = CutStamp::Fixed(self.at.resolve(epoch));
        Self { at, ..self.clone() }
    }

    /// Whether the full key `key` lies in the cut. Whether the cut is newer than a row is the caller's question.
    #[must_use]
    pub fn covers(&self, key: &[u8]) -> bool {
        let (Some(group), Some(slot), Some(user)) =
            (key_group_of(key), slot_of(key), key.get(KEY_HEAD_BYTES..))
        else {
            return false;
        };
        slot == self.slot
            && self.groups.contains(&u32::from(group.get()))
            && user >= &self.from[..]
            && self.to.as_ref().is_none_or(|to| user < &to[..])
    }
}

/// One row to store: the full key, and its value or `None` for a delete mark.
pub type Row = (Bytes, Option<Bytes>);

/// Writes of one part of one epoch, which nobody changes any more.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Fragment {
    /// Rows in key order, each key once.
    pub rows: Vec<Row>,
    /// Range deletes, by slot, first key group and `from`.
    pub cuts: Vec<Cut>,
}

/// The upper bound of a file's keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyEnd {
    /// The last key, or its first [`MAX_BOUND_BYTES`] bytes.
    pub bytes: Bytes,
    /// Whether `bytes` was shortened and so stands for every key that starts with it.
    pub open: bool,
}

impl KeyEnd {
    /// Whether `key` lies behind the bound.
    #[must_use]
    pub fn is_before(&self, key: &[u8]) -> bool {
        key > &self.bytes[..] && !(self.open && key.starts_with(&self.bytes))
    }
}

/// The smallest and largest user key of a file in the slots `from..=to` (one slot, or neighbours that share a bound
/// in a file with more than 64).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotBounds {
    /// First slot.
    pub from: StateSlot,
    /// Last slot.
    pub to: StateSlot,
    /// First eight bytes of the smallest user key, filled up with `0x00`.
    pub min: [u8; 8],
    /// First eight bytes of the largest user key, filled up with `0xFF`.
    pub max: [u8; 8],
}

impl SlotBounds {
    /// The smallest user key cannot be below this: `min` without the zeros at its end, which a short key does not have.
    fn floor(&self) -> &[u8] {
        let end = self.min.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
        self.min.get(..end).unwrap_or_default()
    }

    /// Whether `cut` hides every user key in the bounds, if it is newer. Key groups are the caller's question.
    #[must_use]
    pub fn all_hidden_by(&self, cut: &Cut) -> bool {
        self.from == cut.slot
            && self.to == cut.slot
            && cut.from[..] <= *self.floor()
            && (cut.to.as_ref()).is_none_or(|to| to[..to.len().min(8)] > self.max[..])
    }

    /// Whether `cut` may hide a user key in the bounds, if it is newer. Key groups are the caller's question.
    #[must_use]
    pub fn may_overlap(&self, cut: &Cut) -> bool {
        (self.from..=self.to).contains(&cut.slot)
            && cut.from[..cut.from.len().min(8)] <= self.max[..]
            && (cut.to.as_ref()).is_none_or(|to| to[..] > *self.floor())
    }
}

/// Which rows of a file count. The others do not exist for any reader, merge or overlap check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Valid {
    /// All: a file this process wrote.
    All,
    /// Those of the listed slots in their key groups. Slots and groups ascend, ranges are neither empty nor touching.
    Slots(ValidSlots),
}

/// The key groups of each slot, for [`Valid::Slots`].
pub type ValidSlots = Arc<[(StateSlot, Vec<Range<u32>>)]>;

impl Valid {
    /// Whether rows of `slot` in key group `group` count.
    #[must_use]
    pub fn contains(&self, group: u32, slot: StateSlot) -> bool {
        match self {
            Self::All => true,
            Self::Slots(slots) => slots
                .binary_search_by_key(&slot, |(s, _)| *s)
                .ok()
                .and_then(|i| slots.get(i))
                .is_some_and(|(_, groups)| groups.iter().any(|g| g.contains(&group))),
        }
    }
}

/// What a manifest knows about one data file. Bounds may be too wide, never too narrow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Name relative to the checkpoint root.
    pub name: Arc<str>,
    /// Size in bytes.
    pub size: u64,
    /// Checksum of the footer.
    pub footer_crc: u32,
    /// Age of its rows. The seal sets the epoch; the file's own bytes do not hold it.
    pub at: Stamp,
    /// Level of the merge that wrote it, 0 for a commit or a spill.
    pub level: u8,
    /// At or before the first key: the key or its first [`MAX_BOUND_BYTES`] bytes. Empty without rows.
    pub first: Bytes,
    /// At or behind the last key. Empty and not open without rows.
    pub last: KeyEnd,
    /// Rows, delete marks included.
    pub rows: u64,
    /// Cuts in its cut block. The entry does not say what they cover, so only a merge may take a file that has some
    /// out of a version, never the check whether its rows are hidden.
    pub cuts: u32,
    /// Bounds of the user keys per slot, in slot order.
    pub slots: Arc<[SlotBounds]>,
    /// Format version of the file.
    pub version: u16,
    /// Features a reader of the file must know.
    pub features: u32,
    /// Its largest block in memory, in bytes.
    pub largest_block: u32,
    /// Which of its rows count.
    pub valid: Valid,
    /// It holds no row that a cut up to this epoch hides, so it needs none of those any more: the epoch of the version
    /// that the merge which wrote it was picked from. It covers every cut of that version, also those in the cut blocks
    /// of files the merge did not read. A merge that only moves the file keeps it. `None` for a commit or a spill, which
    /// is not epoch 0: a spill of the first epoch may have rows that the same epoch cuts later.
    pub cuts_applied: Option<EpochId>,
    /// The charged size of its cut block, as the file's writer counts it to decide which small cut files to join: what the
    /// cuts take in memory, not in the file. 0 without cuts.
    pub cut_bytes: u64,
}

impl FileEntry {
    /// Whether the bounds and the valid part leave room for the full key `key`.
    #[must_use]
    pub fn may_hold(&self, key: &[u8]) -> bool {
        self.rows > 0
            && key >= &self.first[..]
            && !self.last.is_before(key)
            && key_group_of(key)
                .zip(slot_of(key))
                .is_some_and(|(g, s)| self.valid.contains(u32::from(g.get()), s))
    }
}

/// The files and cuts that make up the state at one point. Immutable; a reader keeps it while it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    /// The epoch it is the state of.
    pub epoch: EpochId,
    /// The files, newest [`FileEntry::at`] first. Rows of files with equal stamps never share a key.
    pub files: Vec<Arc<FileEntry>>,
    /// The cuts outside the files, all of them [`CutStamp::Fixed`].
    pub cuts: Arc<[Cut]>,
}

/// Gives the next free data file name; no name comes twice.
pub type NextName = Arc<dyn Fn() -> Arc<str> + Send + Sync>;

/// A merge of data files, picked from a [`Version`].
#[derive(Debug, Clone)]
pub struct MergeJob {
    /// The input files, newest first.
    pub inputs: Vec<Arc<FileEntry>>,
    /// The cuts of the version that overlap an input.
    pub cuts: Arc<[Cut]>,
    /// The epoch of the version it was picked from: every cut up to it is applied in what the merge rewrites.
    pub epoch: EpochId,
    /// Level of the output.
    pub level: u8,
    /// The files outside the inputs that are older than the newest input and overlap one. A delete mark goes only if
    /// none of them may hold its key.
    pub older: Vec<Arc<FileEntry>>,
    /// The files outside the inputs whose cut block may hide rows of an input.
    pub cut_files: Vec<Arc<FileEntry>>,
}

/// The file side as the commit side sees it. The results never hold a hidden row: cuts, delete marks and valid
/// parts are applied. The commit side lays the fragments that are in no file yet over them.
pub trait DataFiles: Send + Sync + fmt::Debug {
    /// Stores one part, already merged over the handles, in as many files as its size asks for, and resolves when
    /// they are durable. The entries get the stamp `at`, which the seal may still change, level 0 and [`Valid::All`],
    /// or the slots of its rows if windows and other rows get files of their own. `part.cuts` are only those that go into a cut block, the manifest's stay with the caller. A part
    /// without rows gives a cut file.
    fn write<'a>(
        &'a self,
        at: Stamp,
        part: Fragment,
        names: NextName,
    ) -> BoxFuture<'a, Result<Vec<FileEntry>, StoreError>>;

    /// The values of the full keys `keys` (sorted) in `version`, one for each key.
    fn get<'a>(
        &'a self,
        version: &'a Version,
        keys: &'a [&'a [u8]],
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>, StoreError>>;

    /// The rows of `version` with a full key in `range`, in key order. The range stays in one slot of one key group.
    fn scan(
        &self,
        version: Arc<Version>,
        range: Range<Bytes>,
    ) -> BoxStream<'_, Result<(Bytes, Bytes), StoreError>>;

    /// The merge `version` needs most, if any, without a file named in `busy` (inputs of running merges).
    fn pick(&self, version: &Version, busy: &HashSet<Arc<str>>) -> Option<MergeJob>;

    /// Whether the next seal must wait until merges have made `version` smaller. If so and no merge runs,
    /// [`pick`](Self::pick) has one.
    fn behind(&self, version: &Version) -> bool;

    /// Runs `job`. The entries have the stamp of the newest input **with rows**. Their valid part is what
    /// counts in any input, slot by slot, and [`Valid::All`] only if an input has that or none has rows. Cuts of the
    /// inputs that are still needed are written as [`CutStamp::Fixed`] with their own age. The inputs stay: the next
    /// seal takes them out of the version, and release deletes them. Without memory for the merge the inputs
    /// themselves come back a level higher, under their names, which release must then keep.
    fn merge(
        &self,
        job: MergeJob,
        names: NextName,
    ) -> BoxFuture<'_, Result<Vec<FileEntry>, StoreError>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::encode_key;
    use crate::snapshot::KeyGroup;

    fn key(group: u32, slot: u16, user: &[u8]) -> Bytes {
        encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), user)
    }

    #[test]
    fn a_cut_covers_its_own_slot_groups_and_half_open_range() {
        let mut cut = Cut {
            slot: StateSlot(3),
            groups: 4..6,
            from: Bytes::from_static(b"b"),
            to: Some(Bytes::from_static(b"d")),
            at: CutStamp::OfFile { part: LAST_PART },
        };
        assert!(cut.covers(&key(4, 3, b"b")) && cut.covers(&key(5, 3, b"czz")));
        for out in [
            key(4, 3, b"a"),
            key(4, 3, b"d"),
            key(6, 3, b"b"),
            key(4, 2, b"b"),
        ] {
            assert!(!cut.covers(&out));
        }
        assert!(!cut.covers(b"\0"));
        cut.to = None;
        assert!(cut.covers(&key(4, 3, b"\xff\xff")) && !cut.covers(&key(4, 4, b"b")));
    }

    /// Compares both answers with the keys themselves, over all pairs of keys and all cuts between short bounds.
    #[test]
    fn slot_bounds_never_claim_too_much_of_a_cut() {
        let keys: Vec<&[u8]> = vec![
            b"",
            b"\0",
            b"a",
            b"a\0",
            b"a\0\0\0\0\0\0\0",
            b"a\0\0\0\0\0\0\0\x01",
            b"a\xff\xff\xff\xff\xff\xff\xff",
            b"a\xff\xff\xff\xff\xff\xff\xff\xff",
            b"b",
            b"b\0",
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
        ];
        let filled = |key: &[u8], with: u8| {
            let mut out = [with; 8];
            out.iter_mut().zip(key).for_each(|(o, k)| *o = *k);
            out
        };
        let slot = StateSlot(3);
        let (mut hidden, mut apart) = (0, 0);
        for (i, min) in keys.iter().enumerate() {
            for max in &keys[i..] {
                let bounds = SlotBounds {
                    from: slot,
                    to: slot,
                    min: filled(min, 0),
                    max: filled(max, 0xff),
                };
                for from in &keys {
                    for to in keys.iter().map(Some).chain([None]) {
                        let cut = Cut {
                            slot,
                            groups: 0..1,
                            from: Bytes::from_static(from),
                            to: to.map(|t| Bytes::from_static(t)),
                            at: CutStamp::OfFile { part: 0 },
                        };
                        let covers = |k: &[u8]| cut.covers(&key(0, 3, k));
                        if bounds.all_hidden_by(&cut) {
                            hidden += 1;
                            assert!(covers(min) && covers(max), "{bounds:?} {cut:?}");
                        }
                        if !bounds.may_overlap(&cut) {
                            apart += 1;
                            assert!(!covers(min) && !covers(max), "{bounds:?} {cut:?}");
                        }
                        let other = Cut {
                            slot: StateSlot(4),
                            ..cut
                        };
                        assert!(!bounds.all_hidden_by(&other) && !bounds.may_overlap(&other));
                    }
                }
            }
        }
        assert!(hidden > 50 && apart > 50, "{hidden} {apart}");
    }

    #[test]
    fn a_shortened_last_key_bounds_every_key_that_starts_with_it() {
        let mut end = KeyEnd {
            bytes: Bytes::from_static(b"ab"),
            open: true,
        };
        assert!(!end.is_before(b"ab") && !end.is_before(b"abz") && end.is_before(b"ac"));
        end.open = false;
        assert!(!end.is_before(b"ab") && end.is_before(b"abz"));
    }

    #[test]
    fn a_valid_part_holds_only_its_slots_and_groups() {
        let valid = Valid::Slots(Arc::from([
            (StateSlot(1), vec![0..2, 8..9]),
            (StateSlot(5), vec![3..4, 6..7]),
        ]));
        assert!(valid.contains(1, StateSlot(1)) && valid.contains(8, StateSlot(1)));
        assert!(!valid.contains(2, StateSlot(1)) && !valid.contains(1, StateSlot(5)));
        assert!(!valid.contains(3, StateSlot(4)) && Valid::All.contains(9, StateSlot(9)));
    }

    #[test]
    fn stamps_order_by_epoch_then_part_and_a_file_gives_its_epoch() {
        let at = |e, part| Stamp {
            epoch: EpochId(e),
            part,
        };
        assert!(at(1, LAST_PART) < at(2, 0) && at(2, 0) < at(2, LAST_PART));
        assert_eq!(CutStamp::OfFile { part: 7 }.resolve(EpochId(4)), at(4, 7));
        assert_eq!(CutStamp::Fixed(at(2, 1)).resolve(EpochId(4)), at(2, 1));
    }
}
