// SPDX-License-Identifier: Apache-2.0
//! The source's offsets and read units, as the checkpoint keeps them (version 1).
//!
//! An offset is a tag byte and its fields, integers big-endian: 0 the oldest record; 1 a time (`i64`, milliseconds
//! since 1970); 2 after a record (arrival time as `i64`, then the sequence number's digits); 3 at a user record of a
//! record (`u64`, then the digits); 4 the shard's end. A unit is the length of its start (`u16`), the start and the end.

use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::api::IteratorStart;
use crate::options::internal;
use crate::sequence::{Position, SequenceNumber};

const VERSION: u16 = 1;

/// A place in a shard. Everything before it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Offset {
    /// The oldest record the stream still has.
    Horizon,
    /// The first record that arrived at or after this time.
    Time(i64),
    /// After the whole of this record.
    After {
        /// The record.
        number: SequenceNumber,
        /// When it arrived; 0 when the service did not say.
        arrival_ms: i64,
    },
    /// At this user record, which is the first after a start and not part of a read that ends here. Only an option
    /// names one: a cut takes whole records.
    At(Position),
    /// The shard is closed and was read to its end.
    Ended,
}

impl Offset {
    pub(crate) fn encode(&self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.to_bytes())
    }

    fn to_bytes(&self) -> Vec<u8> {
        let with = |tag: u8, number: [u8; 8], text: &str| {
            let mut bytes = vec![tag];
            bytes.extend_from_slice(&number);
            bytes.extend_from_slice(text.as_bytes());
            bytes
        };
        match self {
            Self::Horizon => vec![0],
            Self::Time(ms) => with(1, ms.to_be_bytes(), ""),
            Self::After { number, arrival_ms } => {
                with(2, arrival_ms.to_be_bytes(), number.as_str())
            }
            Self::At(p) => with(
                3,
                p.sub_sequence_number.to_be_bytes(),
                p.sequence_number.as_str(),
            ),
            Self::Ended => vec![4],
        }
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bad = || internal("a Kinesis offset of the checkpoint cannot be read");
        let (tag, rest) = bytes.split_first().ok_or_else(bad)?;
        if let (0 | 4, []) = (tag, rest) {
            return Ok(if *tag == 0 {
                Self::Horizon
            } else {
                Self::Ended
            });
        }
        let (number, text) = rest.split_first_chunk::<8>().ok_or_else(bad)?;
        let sequence = || {
            std::str::from_utf8(text)
                .ok()
                .and_then(|t| SequenceNumber::parse(t).ok())
                .ok_or_else(bad)
        };
        match tag {
            1 if text.is_empty() => Ok(Self::Time(i64::from_be_bytes(*number))),
            2 => Ok(Self::After {
                number: sequence()?,
                arrival_ms: i64::from_be_bytes(*number),
            }),
            3 => Ok(Self::At(Position {
                sequence_number: sequence()?,
                sub_sequence_number: u64::from_be_bytes(*number),
            })),
            _ => Err(bad()),
        }
    }

    /// The iterator that starts here; none at the end of a shard.
    pub(crate) fn iterator(&self) -> Option<IteratorStart> {
        Some(match self {
            Self::Horizon => IteratorStart::TrimHorizon,
            Self::Time(ms) => IteratorStart::AtTimestamp(*ms),
            Self::After { number, .. } => IteratorStart::After(number.clone()),
            Self::At(p) => IteratorStart::At(p.sequence_number.clone()),
            Self::Ended => return None,
        })
    }

    /// The time before which everything was read, where the offset knows one.
    pub(crate) fn time_ms(&self) -> Option<i64> {
        match self {
            Self::Time(ms) => Some(*ms),
            Self::After { arrival_ms, .. } if *arrival_ms > 0 => Some(*arrival_ms),
            _ => None,
        }
    }

    /// Whether `number` lies after this place, as far as sequence numbers tell.
    pub(crate) fn is_before(&self, number: &SequenceNumber) -> bool {
        match self {
            Self::Horizon | Self::Time(_) => true,
            Self::After { number: read, .. } => number > read,
            Self::At(p) => *number >= p.sequence_number,
            Self::Ended => false,
        }
    }
}

/// The unit that reads `[from, to)`, or none when there is nothing between them. A cut ends at a time only when it
/// saw no record before that time.
pub(crate) fn unit(
    split: SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<ReadUnit>> {
    let start = Offset::decode(from)?;
    let empty = match to.map(Offset::decode).transpose()? {
        _ if start == Offset::Ended => true,
        Some(Offset::Horizon | Offset::Time(_)) => true,
        Some(Offset::After { number, .. }) => !start.is_before(&number),
        Some(Offset::At(end)) => match &start {
            Offset::After { number, .. } => *number >= end.sequence_number,
            Offset::At(start) => *start >= end,
            _ => false,
        },
        Some(Offset::Ended) | None => false,
    };
    if empty {
        return Ok(None);
    }
    let length = u16::try_from(from.bytes.len())
        .map_err(|_| internal("a Kinesis offset of the checkpoint is too long"))?;
    let mut descriptor = length.to_be_bytes().to_vec();
    descriptor.extend_from_slice(&from.bytes);
    if let Some(to) = to {
        descriptor.extend_from_slice(&to.bytes);
    }
    Ok(Some(ReadUnit {
        split,
        index: 0,
        version: VERSION,
        descriptor: Arc::from(descriptor),
    }))
}

/// The start and the end of `unit`.
pub(crate) fn decode_unit(unit: &ReadUnit) -> Result<(Offset, Option<Offset>)> {
    check_version(unit.version)?;
    let bad = || internal("a Kinesis read unit cannot be read");
    let (length, rest) = unit.descriptor.split_first_chunk::<2>().ok_or_else(bad)?;
    let (from, to) = rest
        .split_at_checked(usize::from(u16::from_be_bytes(*length)))
        .ok_or_else(bad)?;
    let to = (!to.is_empty())
        .then(|| Offset::from_bytes(to))
        .transpose()?;
    Ok((Offset::from_bytes(from)?, to))
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        Ok(())
    } else {
        Err(internal(&format!(
            "the checkpoint has version {version} of the Kinesis offsets, this build reads version {VERSION}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(text: &str) -> SequenceNumber {
        SequenceNumber::parse(text).unwrap()
    }

    fn after(text: &str) -> Offset {
        Offset::After {
            number: number(text),
            arrival_ms: 1_700_000_000_000,
        }
    }

    fn at(text: &str, sub: u64) -> Offset {
        Offset::At(Position {
            sequence_number: number(text),
            sub_sequence_number: sub,
        })
    }

    #[test]
    fn offsets_survive_the_checkpoint() {
        for o in [
            Offset::Horizon,
            Offset::Time(-1),
            after(&"9".repeat(129)),
            at("17", 3),
            Offset::Ended,
        ] {
            assert_eq!(Offset::decode(&o.encode()).unwrap(), o);
        }
    }

    #[test]
    fn the_layout_of_version_1_does_not_change() {
        assert_eq!(*Offset::Horizon.encode().bytes, [0]);
        assert_eq!(
            *Offset::Time(258).encode().bytes,
            [1, 0, 0, 0, 0, 0, 0, 1, 2]
        );
        let o = Offset::After {
            number: number("42"),
            arrival_ms: 7,
        };
        assert_eq!(*o.encode().bytes, *b"\x02\0\0\0\0\0\0\0\x0742");
        assert_eq!(*at("42", 7).encode().bytes, *b"\x03\0\0\0\0\0\0\0\x0742");
        assert_eq!(*Offset::Ended.encode().bytes, [4]);
        assert_eq!(Offset::Ended.encode().version, 1);
    }

    #[test]
    fn other_versions_and_damaged_offsets_are_refused() {
        let newer = SourceOffset::new(2, &[0]);
        assert!(
            Offset::decode(&newer)
                .unwrap_err()
                .to_string()
                .contains("version 2")
        );
        for bytes in [
            &b""[..],
            b"\x00\x00",
            b"\x04\x00",
            b"\x01\0\0",
            b"\x01\0\0\0\0\0\0\0\0\0",
            b"\x02\0\0\0\0\0\0\0\0",
            b"\x02\0\0\0\0\0\0\0\x0007",
            b"\x03\0\0\0\0\0\0\0\0x",
            b"\x05\0\0\0\0\0\0\0\0",
        ] {
            assert!(
                Offset::decode(&SourceOffset::new(1, bytes)).is_err(),
                "{bytes:?}"
            );
        }
    }

    #[test]
    fn a_unit_keeps_its_bounds() {
        let split = SplitId::new("shard");
        for to in [Some(after("20")), Some(Offset::Ended), None] {
            let end = to.as_ref().map(Offset::encode);
            let u = unit(split.clone(), &at("10", 2).encode(), end.as_ref())
                .unwrap()
                .unwrap();
            assert_eq!(decode_unit(&u).unwrap(), (at("10", 2), to));
        }
    }

    #[test]
    fn nothing_between_the_bounds_gives_no_unit() {
        let none = |from: Offset, to: Offset| {
            unit(SplitId::new("s"), &from.encode(), Some(&to.encode()))
                .unwrap()
                .is_none()
        };
        assert!(none(after("10"), after("10")));
        assert!(none(after("10"), after("9")));
        assert!(none(after("10"), Offset::Time(5)));
        assert!(none(Offset::Horizon, Offset::Horizon));
        assert!(none(Offset::Ended, Offset::Ended));
        assert!(none(at("10", 1), at("10", 1)));
        assert!(none(at("10", 2), at("10", 1)));
        assert!(none(after("10"), at("10", 1)));
        assert!(!none(at("10", 1), at("10", 2)));
        assert!(!none(after("9"), at("10", 0)));
        assert!(!none(Offset::Horizon, at("10", 0)));
        assert!(!none(at("10", 1), after("10")));
        assert!(!none(Offset::Horizon, after("0")));
        assert!(!none(after("10"), Offset::Ended));
        assert!(
            unit(SplitId::new("s"), &Offset::Ended.encode(), None)
                .unwrap()
                .is_none()
        );
    }
}
