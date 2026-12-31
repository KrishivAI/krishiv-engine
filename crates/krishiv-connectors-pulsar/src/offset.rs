// SPDX-License-Identifier: Apache-2.0
//! The checkpointed position in a topic, and the units of work between two of them.
//!
//! A position is the ledger, the entry and the place in the batch of the first message that was not read yet, each as
//! a big-endian number. `(0, 0, 0)` is the beginning of every topic.

use std::fmt;
use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;
use crate::proto::MessageIdData;

/// The version of the encoding below.
const VERSION: u16 = 1;
const LENGTH: usize = 20;

/// The first message at or after this place is the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(crate) struct Position {
    pub(crate) ledger: u64,
    pub(crate) entry: u64,
    pub(crate) batch: u32,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.ledger, self.entry, self.batch)
    }
}

impl Position {
    pub(crate) const BEGINNING: Self = Self {
        ledger: 0,
        entry: 0,
        batch: 0,
    };

    /// `ledger:entry` or `ledger:entry:batch`.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        let mut parts = text.split(':');
        let mut part = || parts.next().filter(|part| digits(part));
        let (ledger, entry, batch) = (part()?, part()?, part());
        let position = Self {
            ledger: ledger.parse().ok()?,
            entry: entry.parse().ok()?,
            batch: batch.map_or(Some(0), |batch| batch.parse().ok())?,
        };
        let parsed = 2 + usize::from(batch.is_some());
        (text.split(':').count() == parsed).then_some(position)
    }

    /// The place after the whole entry.
    pub(crate) fn after_entry(self) -> Self {
        Self {
            entry: self.entry.saturating_add(1),
            batch: 0,
            ..self
        }
    }

    /// The place after the topic's last message, as the broker names it.
    pub(crate) fn after_last(last: &MessageIdData) -> Self {
        // A topic without messages has the ledger or the entry -1.
        if last.ledger_id == u64::MAX {
            return Self::BEGINNING;
        }
        Self {
            ledger: last.ledger_id,
            entry: last.entry_id.wrapping_add(1),
            batch: 0,
        }
    }

    /// The last entry before this place in the same ledger. Its absence tells that the topic lost data; there is none
    /// at the start of a ledger.
    pub(crate) fn witness(self) -> Option<Self> {
        let entry = if self.batch > 0 {
            self.entry
        } else {
            self.entry.checked_sub(1)?
        };
        Some(Self {
            entry,
            batch: 0,
            ..self
        })
    }

    /// The id with which a reader begins here. Such a reader gets the named message too.
    pub(crate) fn start(self) -> MessageIdData {
        let earliest = self == Self::BEGINNING;
        MessageIdData {
            ledger_id: if earliest { u64::MAX } else { self.ledger },
            entry_id: if earliest { u64::MAX } else { self.entry },
            batch_index: (!earliest).then_some(0),
            ..MessageIdData::default()
        }
    }

    fn bytes(self) -> [u8; LENGTH] {
        let mut bytes = [0; LENGTH];
        let parts = [
            &self.ledger.to_be_bytes()[..],
            &self.entry.to_be_bytes()[..],
            &self.batch.to_be_bytes()[..],
        ];
        for (to, from) in bytes.iter_mut().zip(parts.into_iter().flatten()) {
            *to = *from;
        }
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (ledger, rest) = bytes.split_first_chunk()?;
        let (entry, rest) = rest.split_first_chunk()?;
        Some(Self {
            ledger: u64::from_be_bytes(*ledger),
            entry: u64::from_be_bytes(*entry),
            batch: u32::from_be_bytes(rest.try_into().ok()?),
        })
    }

    pub(crate) fn encode(self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.bytes())
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
            .ok_or_else(|| internal("a Pulsar offset of the checkpoint cannot be read"))
    }
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        return Ok(());
    }
    Err(internal(&format!(
        "the checkpoint has version {version} of the Pulsar offsets, this build reads version {VERSION}"
    )))
}

/// The unit that reads `split` from `from` up to `to`, or on and on. None when there is nothing between them.
pub(crate) fn unit(
    split: SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<ReadUnit>> {
    let from = Position::decode(from)?;
    let to = to.map(Position::decode).transpose()?;
    if to.is_some_and(|to| to <= from) {
        return Ok(None);
    }
    let mut descriptor = from.bytes().to_vec();
    descriptor.extend(to.iter().flat_map(|to| to.bytes()));
    Ok(Some(ReadUnit {
        split,
        index: 0,
        version: VERSION,
        descriptor: Arc::from(descriptor),
    }))
}

/// The bounds of a unit made by [`unit`].
pub(crate) fn decode_unit(unit: &ReadUnit) -> Result<(Position, Option<Position>)> {
    check_version(unit.version)?;
    let bounds = unit
        .descriptor
        .split_at_checked(LENGTH)
        .and_then(|(from, to)| {
            let to = match to {
                [] => None,
                to => Some(Position::from_bytes(to)?),
            };
            Some((Position::from_bytes(from)?, to))
        });
    bounds.ok_or_else(|| internal("a Pulsar unit of work cannot be read"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ledger: u64, entry: u64, batch: u32) -> Position {
        Position {
            ledger,
            entry,
            batch,
        }
    }

    #[test]
    fn an_offset_keeps_its_layout() {
        let offset = at(1, 2, 3).encode();
        assert_eq!(offset.version, 1);
        assert_eq!(
            &offset.bytes[..],
            [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3]
        );
        assert_eq!(Position::decode(&offset).unwrap(), at(1, 2, 3));
    }

    #[test]
    fn a_damaged_or_newer_offset_is_an_error() {
        let bytes = at(1, 2, 3).bytes();
        for damaged in [&bytes[..19], &[], &[&bytes[..], &[0]].concat()] {
            assert!(Position::decode(&SourceOffset::new(1, damaged)).is_err());
        }
        let error = Position::decode(&SourceOffset::new(2, &bytes)).unwrap_err();
        assert!(error.to_string().contains("version 2"), "{error}");
    }

    #[test]
    fn a_unit_carries_its_bounds() {
        let split = || SplitId::new("t");
        let (from, to) = (at(1, 2, 3), at(1, 9, 0));
        for end in [Some(to), None] {
            let unit = unit(split(), &from.encode(), end.map(Position::encode).as_ref());
            assert_eq!(decode_unit(&unit.unwrap().unwrap()).unwrap(), (from, end));
        }
        let none = unit(split(), &to.encode(), Some(&to.encode())).unwrap();
        assert!(none.is_none());
    }

    #[test]
    fn a_position_has_a_text() {
        assert_eq!(Position::parse("4:5"), Some(at(4, 5, 0)));
        assert_eq!(Position::parse("4:5:6"), Some(at(4, 5, 6)));
        for bad in [
            "", "4", "4:", "4:5:", "4:5:6:7", "+4:5", "-1:-1", "a:b", "4:5:x",
        ] {
            assert_eq!(Position::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn the_ends_of_a_topic() {
        let last = |ledger_id, entry_id| MessageIdData {
            ledger_id,
            entry_id,
            ..MessageIdData::default()
        };
        assert_eq!(
            Position::after_last(&last(u64::MAX, u64::MAX)),
            Position::BEGINNING
        );
        assert_eq!(Position::after_last(&last(7, u64::MAX)), at(7, 0, 0));
        assert_eq!(Position::after_last(&last(7, 3)), at(7, 4, 0));
        assert_eq!(Position::BEGINNING.start().ledger_id, u64::MAX);
        assert_eq!(at(7, 0, 0).start().ledger_id, 7);
        assert_eq!(at(7, 0, 0).witness(), None);
        assert_eq!(at(7, 1, 0).witness(), Some(at(7, 0, 0)));
        assert_eq!(at(7, 0, 2).witness(), Some(at(7, 0, 0)));
    }
}
