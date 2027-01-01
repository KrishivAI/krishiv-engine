// SPDX-License-Identifier: Apache-2.0
//! The position of a query in one stream: the offset of the next message, as eight bytes in big endian. A checkpoint
//! can have sixteen more bytes, the [`Seen`] of the stream.

use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;

/// The version of the bytes below. A checkpoint with another version is refused.
const VERSION: u16 = 1;

/// The last chunk a query saw of a stream: the offset where it ends and when it was written. With it a restarted
/// query tells a stream that was created again from the one it read.
///
/// With the time [`NO_MESSAGE`] the stream had no message left and began at that offset, which it can never go back
/// from.
pub(crate) type Seen = (u64, i64);

/// The time of a [`Seen`] of a stream that only had chunks of the broker.
pub(crate) const NO_MESSAGE: i64 = -1;

/// The offset of the next message to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position(pub(crate) u64);

impl Position {
    pub(crate) fn encode(self) -> SourceOffset {
        self.encode_seen(None)
    }

    /// The bytes of a checkpoint.
    pub(crate) fn encode_seen(self, seen: Option<Seen>) -> SourceOffset {
        let mut bytes = self.0.to_be_bytes().to_vec();
        if let Some((end, time)) = seen {
            bytes.extend(end.to_be_bytes());
            bytes.extend(time.to_be_bytes());
        }
        SourceOffset::new(VERSION, &bytes)
    }

    #[cfg(test)]
    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        Ok(Self::decode_seen(offset)?.0)
    }

    /// The position of a checkpoint and what its query had seen.
    pub(crate) fn decode_seen(offset: &SourceOffset) -> Result<(Self, Option<Seen>)> {
        check_version(offset.version)?;
        let (position, rest) = offset.bytes.split_at(offset.bytes.len().min(8));
        let seen = match rest.split_first_chunk() {
            None if rest.is_empty() => None,
            Some((end, time)) => {
                let time = time.try_into().map_err(|_| length())?;
                Some((u64::from_be_bytes(*end), i64::from_be_bytes(time)))
            }
            None => return Err(length()),
        };
        Ok((Self::from_bytes(position)?, seen))
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.try_into().map_err(|_| length())?;
        Ok(Self(u64::from_be_bytes(bytes)))
    }
}

fn length() -> krishiv_common::error::KrishivError {
    internal("a RabbitMQ stream offset does not have 8 or 24 bytes")
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        return Ok(());
    }
    Err(internal(&format!(
        "a RabbitMQ stream offset has version {version}, this Krishiv reads version {VERSION}"
    )))
}

/// The read of `split` from `from` (included) to `to` (excluded), `None` when that is nothing. It carries what the
/// query had seen of the stream, so that a replay notices a stream that was created again.
pub(crate) fn unit(
    split: SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<ReadUnit>> {
    let (from, mut seen) = Position::decode_seen(from)?;
    let to = match to.map(Position::decode_seen).transpose()? {
        Some((to, newer)) => {
            seen = newer.or(seen);
            Some(to)
        }
        None => None,
    };
    if to.is_some_and(|to| to <= from) {
        return Ok(None);
    }
    let mut descriptor = from.0.to_be_bytes().to_vec();
    if let Some(to) = to {
        descriptor.extend(to.0.to_be_bytes());
    }
    if let Some((end, time)) = seen {
        descriptor.extend(end.to_be_bytes());
        descriptor.extend(time.to_be_bytes());
    }
    Ok(Some(ReadUnit {
        split,
        index: 0,
        version: VERSION,
        descriptor: Arc::from(descriptor),
    }))
}

/// The two ends of a [`unit`] and what its query had seen.
pub(crate) fn decode_unit(unit: &ReadUnit) -> Result<(Position, Option<Position>, Option<Seen>)> {
    check_version(unit.version)?;
    let (from, rest) = unit
        .descriptor
        .split_at_checked(8)
        .ok_or_else(|| internal("a RabbitMQ read has no start"))?;
    // The end takes eight bytes and what was seen sixteen, so the length tells which of the two are there.
    let (to, seen) = rest.split_at(rest.len() % 16);
    let to = (!to.is_empty()).then(|| Position::from_bytes(to));
    let seen = match seen.split_first_chunk() {
        Some((end, time)) => {
            let time = time.try_into().map_err(|_| length())?;
            Some((u64::from_be_bytes(*end), i64::from_be_bytes(time)))
        }
        None => None,
    };
    Ok((Position::from_bytes(from)?, to.transpose()?, seen))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_has_a_fixed_layout() {
        let offset = Position(258).encode();
        assert_eq!(offset.version, 1);
        assert_eq!(offset.bytes[..], [0, 0, 0, 0, 0, 0, 1, 2]);
        assert_eq!(Position::decode(&offset).unwrap(), Position(258));
        let seen = Position(258).encode_seen(Some((259, 3)));
        assert_eq!(seen.bytes.len(), 24);
        assert_eq!(
            seen.bytes[8..],
            [0, 0, 0, 0, 0, 0, 1, 3, 0, 0, 0, 0, 0, 0, 0, 3]
        );
        assert_eq!(
            Position::decode_seen(&seen).unwrap(),
            (Position(258), Some((259, 3)))
        );
    }

    #[test]
    fn other_versions_and_lengths_are_refused() {
        assert!(Position::decode(&SourceOffset::new(2, &[0; 8])).is_err());
        for length in [7, 9, 16, 23, 25] {
            assert!(Position::decode(&SourceOffset::new(1, &vec![0; length])).is_err());
        }
    }

    #[test]
    fn a_unit_keeps_both_ends_and_an_empty_one_is_none() {
        let split = || SplitId::new("orders");
        let (one, five) = (Position(1).encode(), Position(5).encode());
        let bounded = unit(split(), &one, Some(&five)).unwrap().unwrap();
        assert_eq!(
            decode_unit(&bounded).unwrap(),
            (Position(1), Some(Position(5)), None)
        );
        // The newer of what the two ends say was seen goes with the read.
        let seen = Position(5).encode_seen(Some((6, 7)));
        let old = Position(1).encode_seen(Some((2, 3)));
        for (to, end) in [(Some(&seen), Some(Position(5))), (None, None)] {
            let read = unit(split(), &old, to).unwrap().unwrap();
            let had = if to.is_some() { (6, 7) } else { (2, 3) };
            assert_eq!(decode_unit(&read).unwrap(), (Position(1), end, Some(had)));
        }
        let open = unit(split(), &one, None).unwrap().unwrap();
        assert_eq!(decode_unit(&open).unwrap(), (Position(1), None, None));
        assert!(unit(split(), &five, Some(&five)).unwrap().is_none());
        assert!(unit(split(), &five, Some(&one)).unwrap().is_none());
    }
}
