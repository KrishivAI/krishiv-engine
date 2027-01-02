// SPDX-License-Identifier: Apache-2.0
//! The snapshot of one state handle at a checkpoint (S0 §4, §5.2): what the manifest stores and the
//! only thing a restore needs.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::{EpochId, QueryId};

use crate::verify::VerifyDepth;

/// One of the [`KEY_GROUPS`] key groups (`key_group(H_kg(keys))`, S0 §4). The first two bytes of
/// every state key, big-endian.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyGroup(u16);

impl KeyGroup {
    /// The key group `g`, or `None` when `g >= KEY_GROUPS`.
    #[must_use]
    pub fn new(g: u32) -> Option<Self> {
        if g < KEY_GROUPS {
            u16::try_from(g).ok().map(Self)
        } else {
            None
        }
    }

    /// The key group's number.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }

    /// The key-group range `[start, end)` as numbers, or `None` when either end is above
    /// [`KEY_GROUPS`] or the range is reversed. `end` may equal `KEY_GROUPS` (one past the last
    /// group, not itself a [`KeyGroup`]), so ranges are kept as `u32`.
    #[must_use]
    pub fn range(start: u32, end: u32) -> Option<Range<u32>> {
        (start <= end && end <= KEY_GROUPS).then_some(start..end)
    }
}

impl fmt::Display for KeyGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A stateful operator's stable plan id (S0 §4): a plan change that renumbers stateful operators
/// is refused at restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StateOperatorId(pub u32);

impl fmt::Display for StateOperatorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Where the states of one operator live: (query id, operator id) (S0 §4). Its state names share
/// one instance per key-group range; [`crate::StateSlot`] tells their keys apart.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StateNamespace {
    /// The query.
    pub query: QueryId,
    /// The stateful operator.
    pub operator: StateOperatorId,
}

/// The snapshot of one state handle at a checkpoint (S0 §4, §5.2): namespace, key-group range,
/// backend, format version, opaque handle bytes and their checksum. Two snapshots are equal when all but
/// [`Self::stored_bytes`] is, so one from a backend equals the same one read back from a manifest.
#[derive(Debug, Clone)]
pub struct StateSnapshot {
    /// The operator.
    pub namespace: StateNamespace,
    /// The key groups `[start, end)` the handle owns; `end <= KEY_GROUPS`.
    pub groups: Range<u32>,
    /// The epoch whose commit wrote it. A handle without changes reports its last snapshot again, so
    /// this may be below the epoch of the checkpoint that names it, never above.
    pub epoch: EpochId,
    /// The backend that wrote it (`memory`, `slatedb`).
    pub backend: Arc<str>,
    /// The backend's handle format version.
    pub format_version: u16,
    /// The backend's handle bytes (opaque to everything else).
    pub handle: Arc<[u8]>,
    /// CRC32C of `epoch`, `backend`, `format_version` and `handle` ([`StateSnapshot::digest`]), so a
    /// flipped version reads as damage, never as a newer format (S6/S7 design D5).
    pub checksum: u32,
    /// About how many bytes of storage the handle's state takes, for reports only: `None` from a backend
    /// that does not know it and for a snapshot read back from a manifest, which does not store it. Not
    /// under the checksum.
    pub stored_bytes: Option<u64>,
}

impl PartialEq for StateSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.identity() == other.identity()
    }
}

impl Eq for StateSnapshot {}

impl Hash for StateSnapshot {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl StateSnapshot {
    /// What makes it this snapshot. A new field has to be named here: in the tuple, or as left out.
    fn identity(&self) -> impl Eq + Hash + '_ {
        let Self {
            namespace,
            groups,
            epoch,
            backend,
            format_version,
            handle,
            checksum,
            stored_bytes: _,
        } = self;
        (
            namespace,
            groups,
            epoch,
            backend,
            format_version,
            handle,
            checksum,
        )
    }

    /// A snapshot whose checksum is computed from `epoch`, `backend`, `format_version` and `handle`.
    #[must_use]
    pub fn new(
        namespace: StateNamespace,
        groups: Range<u32>,
        epoch: EpochId,
        backend: &str,
        format_version: u16,
        handle: &[u8],
    ) -> Self {
        Self {
            namespace,
            groups,
            epoch,
            backend: Arc::from(backend),
            format_version,
            handle: Arc::from(handle),
            checksum: Self::digest(epoch, backend, format_version, handle),
            stored_bytes: None,
        }
    }

    /// The snapshot with [`Self::stored_bytes`] set.
    #[must_use]
    pub fn with_stored_bytes(mut self, bytes: u64) -> Self {
        self.stored_bytes = Some(bytes);
        self
    }

    /// CRC32C of `epoch` (little-endian), `backend`, a zero byte, `format_version` (little-endian) and
    /// `handle`.
    #[must_use]
    pub fn digest(epoch: EpochId, backend: &str, format_version: u16, handle: &[u8]) -> u32 {
        let mut bytes = Vec::with_capacity(backend.len() + 11 + handle.len());
        bytes.extend_from_slice(&epoch.0.to_le_bytes());
        bytes.extend_from_slice(backend.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&format_version.to_le_bytes());
        bytes.extend_from_slice(handle);
        krishiv_common::checksum::crc32c(&bytes)
    }

    /// Whether `checksum` matches `epoch`, `backend`, `format_version` and `handle`. Check it before
    /// the version: only a snapshot whose checksum holds has a version worth reading.
    #[must_use]
    pub fn checksum_ok(&self) -> bool {
        Self::digest(self.epoch, &self.backend, self.format_version, &self.handle) == self.checksum
    }
}

/// What [`StateBackend::open`](crate::StateBackend::open) restores: the snapshots one checkpoint names
/// for an operator.
#[derive(Debug, Clone, Copy)]
pub struct Restore<'a> {
    /// The epoch of the checkpoint. The restored state is read and continued at this epoch, also where
    /// a snapshot is older.
    pub epoch: EpochId,
    /// The snapshots, each at or below `epoch`; none for a state the checkpoint does not have.
    pub snapshots: &'a [StateSnapshot],
    /// Whether the run that wrote the snapshots proved that it ended with exactly this state
    /// ([`StateHandle::close`](crate::StateHandle::close)) and no other run has started since. Only then may a
    /// backend go on in the instance that wrote them instead of a copy; it never has to. `None`: always a copy.
    pub in_place: Option<InPlace>,
}

/// How a backend may go on in the instance that wrote a snapshot ([`Restore::in_place`]).
#[derive(Debug, Clone, Copy)]
pub struct InPlace {
    /// How deep to check the files the instance reads beyond those of the checkpoint: a compaction after the last
    /// commit makes such files, and the check of the checkpoint does not see them. `None`: not at all, so a copy
    /// is made where there are any. That is for a start that checks the files of the checkpoint in full only later.
    pub verify: Option<VerifyDepth>,
    /// The ancestry limit a copy must keep, where the backend makes one after all; 0 is no limit. The caller checked
    /// its limit for a start without a copy.
    pub max_ancestors: u32,
}

#[cfg(any(test, feature = "test-store"))]
impl<'a> Restore<'a> {
    /// The restore of a checkpoint at the newest epoch of `snapshots`; `None` without one.
    #[must_use]
    pub fn for_tests(snapshots: &'a [StateSnapshot]) -> Option<Self> {
        let epoch = snapshots.iter().map(|s| s.epoch).max()?;
        Some(Self {
            epoch,
            snapshots,
            in_place: None,
        })
    }

    /// [`for_tests`](Self::for_tests) after a run that ended cleanly.
    #[must_use]
    pub fn in_place_for_tests(snapshots: &'a [StateSnapshot]) -> Option<Self> {
        Self::for_tests(snapshots).map(|r| Self {
            in_place: Some(InPlace {
                verify: Some(VerifyDepth::Structure),
                max_ancestors: 0,
            }),
            ..r
        })
    }
}

/// The part of `groups` that `owned` holds (empty when they do not meet).
#[cfg(any(feature = "slatedb", test))]
pub(crate) fn overlap(groups: &Range<u32>, owned: &Range<u32>) -> Range<u32> {
    let start = groups.start.max(owned.start);
    start..groups.end.min(owned.end).max(start)
}

/// Checks the sources of a restore at `epoch`, each the epoch of a snapshot and the key groups it owns:
/// no snapshot above `epoch`, disjoint key groups, and no key group of `groups` missing. No source at
/// all is fine (a new state). An error is the reason as text.
pub(crate) fn check_sources(
    groups: &Range<u32>,
    epoch: EpochId,
    sources: &[(EpochId, Range<u32>)],
) -> Result<(), String> {
    if sources.is_empty() {
        return Ok(());
    }
    if let Some((newer, _)) = sources.iter().find(|(e, _)| *e > epoch) {
        return Err(format!(
            "a snapshot of epoch {}, newer than the checkpoint's epoch {}",
            newer.0, epoch.0
        ));
    }
    let mut owned: Vec<&Range<u32>> = sources
        .iter()
        .map(|(_, r)| r)
        .filter(|r| !r.is_empty())
        .collect();
    owned.sort_by_key(|r| r.start);
    for (a, b) in owned.iter().zip(owned.iter().skip(1)) {
        if b.start < a.end {
            return Err(format!("two snapshots own key groups {a:?} and {b:?}"));
        }
    }
    let mut next = groups.start;
    for r in owned {
        if r.start <= next {
            next = next.max(r.end);
        }
    }
    if next < groups.end {
        return Err(format!(
            "key group {next} of {groups:?} is in none of the snapshots"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher as _;

    use super::*;

    #[test]
    fn the_size_for_reports_does_not_tell_snapshots_apart() {
        let namespace = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(0),
        };
        let read_back = StateSnapshot::new(namespace, 0..8, EpochId(3), "slatedb", 1, b"h");
        let live = read_back.clone().with_stored_bytes(7);
        assert_eq!(live, read_back);
        let hasher = std::hash::RandomState::new();
        assert_eq!(hasher.hash_one(&live), hasher.hash_one(&read_back));
        let mut later = read_back.clone();
        later.epoch = EpochId(4);
        assert_ne!(later, read_back);
    }

    #[test]
    fn restore_sources() {
        let at = |e: u64, r: Range<u32>| (EpochId(e), r);
        let ok =
            |groups: Range<u32>, s: &[(EpochId, Range<u32>)]| check_sources(&groups, EpochId(3), s);
        assert_eq!(ok(0..8, &[]), Ok(()));
        // Any order; a source outside the range and an empty one are fine.
        let s = [at(3, 8..16), at(3, 0..4), at(3, 4..8), at(3, 5..5)];
        assert_eq!(ok(2..7, &s), Ok(()));
        assert_eq!(ok(0..16, &s), Ok(()));
        assert_eq!(ok(5..5, &s), Ok(()));
        // An idle range reports an older snapshot again.
        assert_eq!(ok(0..8, &[at(1, 0..4), at(3, 4..8)]), Ok(()));
        assert!(ok(0..17, &s).is_err(), "missing at the end");
        assert!(ok(0..8, &[at(3, 1..8)]).is_err(), "missing at the start");
        assert!(ok(0..8, &[at(3, 0..3), at(3, 4..8)]).is_err(), "a hole");
        assert!(ok(0..8, &[at(3, 0..5), at(3, 4..8)]).is_err(), "overlap");
        assert!(
            ok(0..2, &[at(3, 0..5), at(3, 4..8)]).is_err(),
            "overlap outside"
        );
        assert!(
            ok(0..8, &[at(3, 0..4), at(4, 4..8)]).is_err(),
            "newer than the checkpoint"
        );
        assert_eq!(overlap(&(2..7), &(4..9)), 4..7);
        assert!(overlap(&(2..7), &(8..9)).is_empty());
        assert!(overlap(&(8..9), &(2..7)).is_empty());
    }

    #[test]
    fn key_group_bounds() {
        assert_eq!(KeyGroup::new(0).map(KeyGroup::get), Some(0));
        assert_eq!(KeyGroup::new(KEY_GROUPS - 1).map(KeyGroup::get), Some(4095));
        assert_eq!(KeyGroup::new(KEY_GROUPS), None);
        assert_eq!(KeyGroup::range(0, KEY_GROUPS), Some(0..KEY_GROUPS));
        assert_eq!(KeyGroup::range(3, 2), None);
        assert_eq!(KeyGroup::range(0, KEY_GROUPS + 1), None);
    }

    #[test]
    fn snapshot_checksum() {
        let ns = StateNamespace {
            query: QueryId(7),
            operator: StateOperatorId(2),
        };
        let mut s = StateSnapshot::new(ns, 0..2048, EpochId(4), "memory", 1, b"handle");
        assert!(s.checksum_ok());
        s.epoch = EpochId(5);
        assert!(!s.checksum_ok(), "the epoch is under the checksum");
        s.epoch = EpochId(4);
        s.handle = Arc::from(&b"handlf"[..]);
        assert!(!s.checksum_ok());
    }
}
