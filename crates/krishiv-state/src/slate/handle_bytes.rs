// SPDX-License-Identifier: Apache-2.0
//! The handle bytes of a SlateDB [`StateSnapshot`](crate::StateSnapshot), format 1: what a restore
//! needs to find the checkpoint. Big-endian:
//!
//! | bytes | field |
//! |---|---|
//! | 8 | epoch |
//! | 4 + 4 | key-group range `[start, end)` the instance owns |
//! | 16 | SlateDB checkpoint id (UUID) |
//! | 8 | number of the manifest that the checkpoint keeps |
//! | 8 + 4 | that manifest's length in bytes and its crc32c |
//! | 2 | ancestry depth: 0 when the instance reads no other instance's files, else one more than its deepest source's |
//! | 2 + n | instance path relative to the backend root, UTF-8 (`state/<op>/<start>-<end>/g<generation>-<uuid>`) |
//!
//! SlateDB finds a checkpoint through the instance's newest manifest and has no checksum over a manifest. With the
//! number, length and checksum here, a restore takes exactly the manifest that was committed, or none.
//!
//! The path is relative so a copied checkpoint root restores from its new place (relocation, T011).

use std::ops::Range;

use krishiv_types::stream::EpochId;
use uuid::Uuid;

use crate::confined::Note;

/// The format version this build writes. It covers these handle bytes and everything the instance holds: the
/// key layout, the values' encodings and SlateDB's own files.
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
    /// The number of the manifest that the checkpoint keeps.
    pub(crate) manifest: u64,
    /// That manifest's length and checksum.
    pub(crate) note: Note,
    /// The longest chain of instances whose files this one still reads (design D3: the restart limit counts it).
    pub(crate) depth: u16,
    pub(crate) path: String,
}

/// Bytes before the path.
const FIXED: usize = 56;

impl SlateHandle {
    /// The handle bytes, or `None` when the path is longer than `u16::MAX` bytes.
    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        let path_len = u16::try_from(self.path.len()).ok()?;
        let mut h = Vec::with_capacity(FIXED + self.path.len());
        h.extend_from_slice(&self.epoch.0.to_be_bytes());
        h.extend_from_slice(&self.groups.start.to_be_bytes());
        h.extend_from_slice(&self.groups.end.to_be_bytes());
        h.extend_from_slice(self.checkpoint.as_bytes());
        h.extend_from_slice(&self.manifest.to_be_bytes());
        h.extend_from_slice(&self.note.len.to_be_bytes());
        h.extend_from_slice(&self.note.crc.to_be_bytes());
        h.extend_from_slice(&self.depth.to_be_bytes());
        h.extend_from_slice(&path_len.to_be_bytes());
        h.extend_from_slice(self.path.as_bytes());
        Some(h)
    }

    /// The handle in `h`, or `None` when `h` is not a format-1 handle.
    pub(crate) fn decode(h: &[u8]) -> Option<Self> {
        let epoch = u64::from_be_bytes(h.get(..8)?.try_into().ok()?);
        let start = u32::from_be_bytes(h.get(8..12)?.try_into().ok()?);
        let end = u32::from_be_bytes(h.get(12..16)?.try_into().ok()?);
        let checkpoint = Uuid::from_bytes(h.get(16..32)?.try_into().ok()?);
        let manifest = u64::from_be_bytes(h.get(32..40)?.try_into().ok()?);
        let len = u64::from_be_bytes(h.get(40..48)?.try_into().ok()?);
        let crc = u32::from_be_bytes(h.get(48..52)?.try_into().ok()?);
        let depth = u16::from_be_bytes(h.get(52..54)?.try_into().ok()?);
        let path_len = usize::from(u16::from_be_bytes(h.get(54..FIXED)?.try_into().ok()?));
        let path = std::str::from_utf8(h.get(FIXED..FIXED + path_len)?).ok()?;
        (h.len() == FIXED + path_len).then(|| Self {
            epoch: EpochId(epoch),
            groups: start..end,
            checkpoint,
            manifest,
            note: Note { len, crc },
            depth,
            path: path.to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handle_round_trips_and_rejects_damage() {
        let h = SlateHandle {
            epoch: EpochId(42),
            groups: 1024..1536,
            checkpoint: Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
            manifest: 0x0102_0304_0506_0708,
            note: Note {
                len: 0x1112_1314_1516_1718,
                crc: 0x2122_2324,
            },
            depth: 3,
            path: "state/3/agg/1024-1536/5f0c".to_owned(),
        };
        let bytes = h.encode().unwrap_or_default();
        assert_eq!(
            bytes[32..52],
            [
                1, 2, 3, 4, 5, 6, 7, 8, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x21, 0x22,
                0x23, 0x24
            ]
        );
        assert_eq!(SlateHandle::decode(&bytes), Some(h));
        assert_eq!(SlateHandle::decode(&bytes[..bytes.len() - 1]), None);
        let mut longer = bytes;
        longer.push(0);
        assert_eq!(SlateHandle::decode(&longer), None);
        assert_eq!(SlateHandle::decode(&[]), None);
    }
}
