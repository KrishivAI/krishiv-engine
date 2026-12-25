// SPDX-License-Identifier: Apache-2.0
//! The checkpointed position in a bucket, and the units of work between two of them.
//!
//! A position is the id of the log and the offset of the first row that was not read yet, each as a big-endian
//! number. The id is that of the partition, or of the table when it has none; it tells a log from an earlier one of the
//! same name.

use std::fmt;
use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;

/// The version of the encoding below.
const VERSION: u16 = 1;
const LENGTH: usize = 16;

/// The row with this offset is the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) log: i64,
    pub(crate) offset: i64,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "offset {} of the log with the id {}",
            self.offset, self.log
        )
    }
}

impl Position {
    fn bytes(self) -> [u8; LENGTH] {
        ((u128::from(self.log.cast_unsigned()) << 64) | u128::from(self.offset.cast_unsigned()))
            .to_be_bytes()
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (log, rest) = bytes.split_first_chunk()?;
        let position = Self {
            log: i64::from_be_bytes(*log),
            offset: i64::from_be_bytes(rest.try_into().ok()?),
        };
        (position.offset >= 0).then_some(position)
    }

    pub(crate) fn encode(self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.bytes())
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
            .ok_or_else(|| internal("a Fluss offset of the checkpoint cannot be read"))
    }

    /// Whether nothing is left to read from here to `end`. Positions of two logs have no order.
    pub(crate) fn reached(self, end: Self) -> bool {
        self.log == end.log && self.offset >= end.offset
    }
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        return Ok(());
    }
    Err(internal(&format!(
        "the checkpoint has version {version} of the Fluss offsets, this build reads version {VERSION}"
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
    if to.is_some_and(|to| from.reached(to)) {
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
    bounds.ok_or_else(|| internal("a Fluss unit of work cannot be read"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(log: i64, offset: i64) -> Position {
        Position { log, offset }
    }

    #[test]
    fn an_offset_keeps_its_layout() {
        let offset = at(1, 2).encode();
        assert_eq!(offset.version, 1);
        assert_eq!(
            &offset.bytes[..],
            [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2]
        );
        assert_eq!(Position::decode(&offset).unwrap(), at(1, 2));
    }

    #[test]
    fn a_damaged_or_newer_offset_is_an_error() {
        let bytes = at(1, 2).bytes();
        let negative = at(1, -1).bytes();
        for damaged in [&bytes[..15], &[], &[&bytes[..], &[0]].concat(), &negative] {
            assert!(Position::decode(&SourceOffset::new(1, damaged)).is_err());
        }
        let error = Position::decode(&SourceOffset::new(2, &bytes)).unwrap_err();
        assert!(error.to_string().contains("version 2"), "{error}");
    }

    #[test]
    fn a_unit_carries_its_bounds() {
        let split = || SplitId::new("t");
        // The last end is in a log that took the place of the first one.
        for end in [Some(at(1, 9)), None, Some(at(2, 1))] {
            let unit = unit(
                split(),
                &at(1, 2).encode(),
                end.map(Position::encode).as_ref(),
            );
            assert_eq!(
                decode_unit(&unit.unwrap().unwrap()).unwrap(),
                (at(1, 2), end)
            );
        }
        for end in [2, 1] {
            let none = unit(split(), &at(1, 2).encode(), Some(&at(1, end).encode())).unwrap();
            assert!(none.is_none());
        }
    }
}
