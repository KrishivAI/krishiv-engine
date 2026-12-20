// SPDX-License-Identifier: Apache-2.0
//! The snapshot of one state handle at a checkpoint (S0 §4, §5.2): what the manifest stores and the
//! only thing a restore needs.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::QueryId;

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

/// Where one state lives: (query id, operator id, state name) (S0 §4).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StateNamespace {
    /// The query.
    pub query: QueryId,
    /// The stateful operator.
    pub operator: StateOperatorId,
    /// The operator's name for this state (an operator may keep several).
    pub name: Arc<str>,
}

/// The snapshot of one state handle at a checkpoint (S0 §4, §5.2): namespace, key-group range,
/// backend, format version, opaque handle bytes and their checksum.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StateSnapshot {
    /// The state.
    pub namespace: StateNamespace,
    /// The key groups `[start, end)` the handle owns; `end <= KEY_GROUPS`.
    pub groups: Range<u32>,
    /// The backend that wrote it (`memory`, `slatedb`).
    pub backend: Arc<str>,
    /// The backend's handle format version.
    pub format_version: u16,
    /// The backend's handle bytes (opaque to everything else).
    pub handle: Arc<[u8]>,
    /// CRC32C of `backend`, `format_version` and `handle` ([`StateSnapshot::digest`]), so a
    /// flipped version reads as damage, never as a newer format (S6/S7 design D5).
    pub checksum: u32,
}

impl StateSnapshot {
    /// A snapshot whose checksum is computed from `backend`, `format_version` and `handle`.
    #[must_use]
    pub fn new(
        namespace: StateNamespace,
        groups: Range<u32>,
        backend: &str,
        format_version: u16,
        handle: &[u8],
    ) -> Self {
        Self {
            namespace,
            groups,
            backend: Arc::from(backend),
            format_version,
            handle: Arc::from(handle),
            checksum: Self::digest(backend, format_version, handle),
        }
    }

    /// CRC32C of `backend`, a zero byte, `format_version` (little-endian) and `handle`.
    #[must_use]
    pub fn digest(backend: &str, format_version: u16, handle: &[u8]) -> u32 {
        let mut bytes = Vec::with_capacity(backend.len() + 3 + handle.len());
        bytes.extend_from_slice(backend.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&format_version.to_le_bytes());
        bytes.extend_from_slice(handle);
        krishiv_common::checksum::crc32c(&bytes)
    }

    /// Whether `checksum` matches `backend`, `format_version` and `handle`. Check it before
    /// the version: only a snapshot whose checksum holds has a version worth reading.
    #[must_use]
    pub fn checksum_ok(&self) -> bool {
        Self::digest(&self.backend, self.format_version, &self.handle) == self.checksum
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            name: Arc::from("agg"),
        };
        let mut s = StateSnapshot::new(ns, 0..2048, "memory", 1, b"handle");
        assert!(s.checksum_ok());
        s.handle = Arc::from(&b"handlf"[..]);
        assert!(!s.checksum_ok());
    }
}
