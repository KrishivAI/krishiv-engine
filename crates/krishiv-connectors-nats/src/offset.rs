// SPDX-License-Identifier: Apache-2.0
//! The source's offsets and read units, as the checkpoint keeps them (version 1).
//!
//! An offset is 16 bytes, integers big-endian: the sequence number to read next (`u64`) and the time the stream was
//! made (`i64`, nanoseconds since 1970), which tells a stream that was deleted and made again from the one that was
//! read. A unit is its start, then its end when it has one.

use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;

const VERSION: u16 = 1;
const LENGTH: usize = 16;

/// A place in a stream. Everything before `next` was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Position {
    /// The sequence number to read next; 0 is whatever the stream begins with, so nothing before it can be lost.
    pub(crate) next: u64,
    /// When the stream was made.
    pub(crate) created: i64,
}

impl Position {
    /// The beginning of the stream that was made at `created`.
    pub(crate) fn start_of(created: i64) -> Self {
        Self { next: 0, created }
    }

    pub(crate) fn encode(&self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.to_bytes())
    }

    fn to_bytes(self) -> [u8; LENGTH] {
        let mut bytes = [0; LENGTH];
        let (next, created) = bytes.split_at_mut(8);
        next.copy_from_slice(&self.next.to_be_bytes());
        created.copy_from_slice(&self.created.to_be_bytes());
        bytes
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let ([next, created], []) = bytes.as_chunks::<8>() else {
            return Err(internal("a NATS offset of the checkpoint cannot be read"));
        };
        Ok(Self {
            next: u64::from_be_bytes(*next),
            created: i64::from_be_bytes(*created),
        })
    }
}

/// The unit that reads from `from` up to and without `to`, or none when there is nothing between them. An end in
/// another stream than the start means that the stream was deleted and made again: the new one is read from its
/// beginning. So is a stream that ends before the start: the source plans that only past lost data
/// (`failOnDataLoss=false`).
pub(crate) fn unit(
    split: SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<ReadUnit>> {
    let mut start = Position::decode(from)?;
    let end = to.map(Position::decode).transpose()?;
    if let Some(end) = end {
        if end.created != start.created || end.next < start.next {
            start = Position::start_of(end.created);
        }
        if end.next <= start.next.max(1) {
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
        .ok_or_else(|| internal("a NATS read unit cannot be read"))?;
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
            "the checkpoint has version {version} of the NATS offsets, this build reads version {VERSION}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(next: u64, created: i64) -> Position {
        Position { next, created }
    }

    #[test]
    fn offsets_survive_the_checkpoint() {
        for p in [at(0, 0), at(1, -1), at(u64::MAX, i64::MAX)] {
            assert_eq!(Position::decode(&p.encode()).unwrap(), p);
        }
    }

    #[test]
    fn the_layout_of_version_1_does_not_change() {
        let offset = at(258, 7).encode();
        assert_eq!(offset.version, 1);
        assert_eq!(*offset.bytes, *b"\0\0\0\0\0\0\x01\x02\0\0\0\0\0\0\0\x07");
    }

    #[test]
    fn other_versions_and_damaged_offsets_are_refused() {
        let good = at(1, 1).to_bytes();
        let newer = Position::decode(&SourceOffset::new(2, &good)).unwrap_err();
        assert!(newer.to_string().contains("version 2"), "{newer}");
        for bytes in [&b""[..], &good[..15], &[&good[..], b"\0"].concat()] {
            assert!(
                Position::decode(&SourceOffset::new(1, bytes)).is_err(),
                "{bytes:?}"
            );
        }
    }

    #[test]
    fn a_unit_keeps_its_bounds() {
        let from = at(5, 2);
        for to in [Some(at(9, 2)), None] {
            let end = to.as_ref().map(Position::encode);
            let u = unit(SplitId::new("s"), &from.encode(), end.as_ref())
                .unwrap()
                .unwrap();
            assert_eq!(decode_unit(&u).unwrap(), (from, to));
        }
    }

    #[test]
    fn a_start_past_the_end_of_the_stream_reads_the_stream_from_its_beginning() {
        let (from, to) = (at(100, 2), at(6, 2));
        let u = unit(SplitId::new("s"), &from.encode(), Some(&to.encode()))
            .unwrap()
            .unwrap();
        assert_eq!(decode_unit(&u).unwrap(), (at(0, 2), Some(to)));
    }

    #[test]
    fn nothing_between_the_bounds_gives_no_unit() {
        let read = |from: Position, to: Position| {
            unit(SplitId::new("s"), &from.encode(), Some(&to.encode())).unwrap()
        };
        assert!(read(at(5, 1), at(5, 1)).is_none());
        // Nothing was ever written, before or after the stream was made again.
        assert!(read(at(0, 1), at(1, 1)).is_none());
        assert!(read(at(5, 1), at(1, 2)).is_none());
        // Made again, with messages: all of them are read.
        let u = read(at(5, 1), at(4, 2)).unwrap();
        assert_eq!(decode_unit(&u).unwrap(), (at(0, 2), Some(at(4, 2))));
    }
}
