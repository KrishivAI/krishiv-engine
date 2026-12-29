// SPDX-License-Identifier: Apache-2.0
//! The source's offsets and read units, as the checkpoint keeps them (version 1).
//!
//! An offset is 41 bytes, integers big-endian: a flag (1 when the count is known), the id of the last entry read (`u64`
//! milliseconds, `u64` sequence), the count (`u64`, 0 when not known) and the baseline id. A unit is its start, then
//! its end when it has one.

use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;
use crate::reply::{EntryId, StreamInfo};

const VERSION: u16 = 1;
const LENGTH: usize = 41;

/// A place in a stream. Everything up to `id` was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Position {
    /// The last entry read; `0-0` before the first.
    pub(crate) id: EntryId,
    /// How many entries were ever added up to `id`, where that is known. It tells whether an entry was trimmed before
    /// it was read.
    pub(crate) count: Option<u64>,
    /// The greatest id that was already deleted when reading began: that deletion is no loss of this query.
    pub(crate) baseline: EntryId,
}

impl Position {
    /// The oldest entry the stream still has.
    pub(crate) fn earliest(info: &StreamInfo) -> Self {
        Self {
            id: EntryId::ZERO,
            count: info.removed(),
            baseline: info.max_deleted,
        }
    }

    /// After the newest entry.
    pub(crate) fn latest(info: &StreamInfo) -> Self {
        Self {
            id: info.last,
            count: info.added,
            baseline: info.max_deleted,
        }
    }

    /// After `id`, which only a user names: how many entries came before it isn't known.
    pub(crate) fn after(id: EntryId) -> Self {
        Self {
            id,
            count: None,
            // An entry deleted after `id` is lost whenever it was deleted.
            baseline: EntryId::ZERO,
        }
    }

    /// The first entry of a key that was made again since this position.
    pub(crate) fn restarted() -> Self {
        Self {
            id: EntryId::ZERO,
            count: None,
            baseline: EntryId::ZERO,
        }
    }

    pub(crate) fn encode(&self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.to_bytes())
    }

    fn to_bytes(self) -> [u8; LENGTH] {
        let mut bytes = [0; LENGTH];
        let numbers = [
            self.id.ms,
            self.id.seq,
            self.count.unwrap_or(0),
            self.baseline.ms,
            self.baseline.seq,
        ];
        let (flag, rest) = bytes.split_at_mut(1);
        flag.fill(u8::from(self.count.is_some()));
        for (to, number) in rest.as_chunks_mut::<8>().0.iter_mut().zip(numbers) {
            to.copy_from_slice(&number.to_be_bytes());
        }
        bytes
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bad = || internal("a Redis offset of the checkpoint cannot be read");
        let (flag, rest) = bytes.split_first().ok_or_else(bad)?;
        let (numbers, []) = rest.as_chunks::<8>() else {
            return Err(bad());
        };
        let [ms, seq, count, baseline_ms, baseline_seq] = numbers else {
            return Err(bad());
        };
        let count = match (flag, u64::from_be_bytes(*count)) {
            (0, 0) => None,
            (1, count) => Some(count),
            _ => return Err(bad()),
        };
        Ok(Self {
            id: EntryId {
                ms: u64::from_be_bytes(*ms),
                seq: u64::from_be_bytes(*seq),
            },
            count,
            baseline: EntryId {
                ms: u64::from_be_bytes(*baseline_ms),
                seq: u64::from_be_bytes(*baseline_seq),
            },
        })
    }
}

/// The unit that reads the entries after `from` up to and with `to`, or none when there are none. An end before the
/// start, by its id or by the number of entries added, means that the key was deleted and made again: what the new
/// key has is read from its beginning.
pub(crate) fn unit(
    split: SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<ReadUnit>> {
    let mut start = Position::decode(from)?;
    let end = to.map(Position::decode).transpose()?;
    if let Some(end) = end {
        let fewer = matches!((end.count, start.count), (Some(e), Some(s)) if e < s);
        if end.id < start.id || fewer {
            start = Position::restarted();
        }
        // Also after a restart: a key that is gone, or empty, has nothing to read.
        if end.id == start.id {
            return Ok(None);
        }
    }
    let mut descriptor = start.to_bytes().to_vec();
    if let Some(end) = end {
        descriptor.extend_from_slice(&end.to_bytes());
    }
    Ok(Some(ReadUnit {
        split,
        index: 0,
        version: VERSION,
        descriptor: Arc::from(descriptor),
    }))
}

/// The start and the end of `unit`.
pub(crate) fn decode_unit(unit: &ReadUnit) -> Result<(Position, Option<Position>)> {
    check_version(unit.version)?;
    let (from, to) = unit
        .descriptor
        .split_at_checked(LENGTH)
        .ok_or_else(|| internal("a Redis read unit cannot be read"))?;
    let to = (!to.is_empty())
        .then(|| Position::from_bytes(to))
        .transpose()?;
    Ok((Position::from_bytes(from)?, to))
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        Ok(())
    } else {
        Err(internal(&format!(
            "the checkpoint has version {version} of the Redis offsets, this build reads version {VERSION}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: u64, seq: u64, count: Option<u64>) -> Position {
        Position {
            id: EntryId { ms, seq },
            count,
            baseline: EntryId { ms: 3, seq: 4 },
        }
    }

    #[test]
    fn offsets_survive_the_checkpoint() {
        for p in [
            at(0, 0, Some(0)),
            at(0, 0, None),
            at(u64::MAX, u64::MAX, Some(u64::MAX)),
        ] {
            assert_eq!(Position::decode(&p.encode()).unwrap(), p);
        }
    }

    #[test]
    fn the_layout_of_version_1_does_not_change() {
        let offset = at(258, 2, Some(7)).encode();
        assert_eq!(offset.version, 1);
        assert_eq!(
            *offset.bytes,
            *b"\x01\0\0\0\0\0\0\x01\x02\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\0\x07\0\0\0\0\0\0\0\x03\0\0\0\0\0\0\0\x04"
        );
    }

    #[test]
    fn other_versions_and_damaged_offsets_are_refused() {
        let good = at(1, 1, None).to_bytes();
        let newer = Position::decode(&SourceOffset::new(2, &good)).unwrap_err();
        assert!(newer.to_string().contains("version 2"), "{newer}");
        let mut flag = good;
        flag[0] = 2;
        let mut count = good;
        count[24] = 1; // a count although the flag says that there is none
        for bytes in [
            &b""[..],
            &good[..40],
            &[&good[..], b"\0"].concat(),
            &flag,
            &count,
        ] {
            assert!(
                Position::decode(&SourceOffset::new(1, bytes)).is_err(),
                "{bytes:?}"
            );
        }
    }

    #[test]
    fn a_unit_keeps_its_bounds() {
        let from = at(5, 0, Some(2));
        for to in [Some(at(9, 1, Some(6))), None] {
            let end = to.as_ref().map(Position::encode);
            let u = unit(SplitId::new("s"), &from.encode(), end.as_ref())
                .unwrap()
                .unwrap();
            assert_eq!(decode_unit(&u).unwrap(), (from, to));
        }
    }

    #[test]
    fn nothing_between_the_bounds_gives_no_unit() {
        let read = |from: Position, to: Position| {
            unit(SplitId::new("s"), &from.encode(), Some(&to.encode())).unwrap()
        };
        assert!(read(at(5, 1, None), at(5, 1, Some(4))).is_none());
        // The key is gone, or is empty after it was made again.
        assert!(read(at(5, 1, None), at(0, 0, Some(0))).is_none());
        // Made again, with entries: all of them are read.
        let u = read(at(5, 1, Some(9)), at(4, 0, Some(2))).unwrap();
        let (from, _) = decode_unit(&u).unwrap();
        assert_eq!(from, Position::restarted());
    }
}
