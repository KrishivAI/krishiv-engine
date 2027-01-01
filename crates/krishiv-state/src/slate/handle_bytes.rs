// SPDX-License-Identifier: Apache-2.0
//! The handle bytes of a SlateDB [`StateSnapshot`](crate::StateSnapshot), format 1: what a restore
//! needs to find the checkpoint. Big-endian:
//!
//! | bytes | field |
//! |---|---|
//! | 8 | epoch |
//! | 4 + 4 | key-group range `[start, end)` the instance owns |
//! | 16 | SlateDB checkpoint id (UUID) |
//! | 2 | ancestry depth: 0 when the instance reads no other instance's files, else one more than its deepest source's |
//! | 2 + n | instance path relative to the backend root, UTF-8 (`state/<op>/<start>-<end>/g<generation>-<uuid>`) |
//! | rest | the deleted ranges whose rows the checkpoint still holds (`pending.rs`): a restore hides them |
//!
//! The path is relative so a copied checkpoint root restores from its new place (relocation, T011).

use std::ops::Range;

use krishiv_types::stream::EpochId;
use uuid::Uuid;

use super::pending::Pending;

/// The format version this build writes. It covers these handle bytes and everything the instance holds: the
/// key layout, the values' encodings and SlateDB's own files.
///
/// Version 1 is first released with 0.4; no release before it has a state store. It may change until then, without a
/// reader for checkpoints of development builds.
pub const SLATEDB_FORMAT_VERSION: u16 = 1;

/// The oldest format version this build reads. A release reads what the one before it wrote (ADR 0026).
pub const MIN_SLATEDB_FORMAT_VERSION: u16 = 1;

/// Whether this build reads `version`. A version outside the range is the hard version error, never
/// damage: an older checkpoint would not help and would hide the cause.
pub(crate) fn reads_format(version: u16) -> bool {
    (MIN_SLATEDB_FORMAT_VERSION..=SLATEDB_FORMAT_VERSION).contains(&version)
}

/// A decoded SlateDB snapshot handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlateHandle {
    pub(crate) epoch: EpochId,
    pub(crate) groups: Range<u32>,
    pub(crate) checkpoint: Uuid,
    /// The longest chain of instances whose files this one still reads (design D3: the restart limit counts it).
    pub(crate) depth: u16,
    pub(crate) path: String,
    /// Deleted ranges whose rows the checkpoint still holds.
    pub(crate) pending: Pending,
}

impl SlateHandle {
    /// The handle bytes, or `None` when the path or a key of a pending range is longer than `u16::MAX` bytes.
    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        let path_len = u16::try_from(self.path.len()).ok()?;
        let mut h = Vec::with_capacity(36 + self.path.len());
        h.extend_from_slice(&self.epoch.0.to_be_bytes());
        h.extend_from_slice(&self.groups.start.to_be_bytes());
        h.extend_from_slice(&self.groups.end.to_be_bytes());
        h.extend_from_slice(self.checkpoint.as_bytes());
        h.extend_from_slice(&self.depth.to_be_bytes());
        h.extend_from_slice(&path_len.to_be_bytes());
        h.extend_from_slice(self.path.as_bytes());
        h.extend_from_slice(&self.pending.encode()?);
        Some(h)
    }

    /// The handle in `h`, or `None` when `h` is not a format-1 handle.
    pub(crate) fn decode(h: &[u8]) -> Option<Self> {
        let epoch = u64::from_be_bytes(h.get(..8)?.try_into().ok()?);
        let start = u32::from_be_bytes(h.get(8..12)?.try_into().ok()?);
        let end = u32::from_be_bytes(h.get(12..16)?.try_into().ok()?);
        let checkpoint = Uuid::from_bytes(h.get(16..32)?.try_into().ok()?);
        let depth = u16::from_be_bytes(h.get(32..34)?.try_into().ok()?);
        let path_len = usize::from(u16::from_be_bytes(h.get(34..36)?.try_into().ok()?));
        let path = std::str::from_utf8(h.get(36..36 + path_len)?).ok()?;
        let groups = start..end;
        let pending = Pending::decode(h.get(36 + path_len..)?, &groups)?;
        Some(Self {
            epoch: EpochId(epoch),
            groups,
            checkpoint,
            depth,
            path: path.to_owned(),
            pending,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handle_round_trips_and_rejects_damage() {
        let mut pending = Pending::default();
        pending.insert(vec![4, 1, 0, 7].into(), vec![4, 1, 0, 7, 9].into());
        let h = SlateHandle {
            epoch: EpochId(42),
            groups: 1024..1536,
            checkpoint: Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
            depth: 3,
            path: "state/3/1024-1536/5f0c".to_owned(),
            pending,
        };
        let bytes = h.encode().unwrap_or_default();
        assert_eq!(SlateHandle::decode(&bytes), Some(h));
        assert_eq!(SlateHandle::decode(&bytes[..bytes.len() - 1]), None);
        let mut longer = bytes;
        longer.push(0);
        assert_eq!(SlateHandle::decode(&longer), None);
        assert_eq!(SlateHandle::decode(&[]), None);
    }
}
