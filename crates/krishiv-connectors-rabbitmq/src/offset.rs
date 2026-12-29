// SPDX-License-Identifier: Apache-2.0
//! The position of a query in one stream: the offset of the next message, as eight bytes in big endian.

use std::sync::Arc;

use krishiv_exec::Result;
use krishiv_stream::source::ReadUnit;
use krishiv_types::stream::{SourceOffset, SplitId};

use crate::options::internal;

/// The version of the bytes below. A checkpoint with another version is refused.
const VERSION: u16 = 1;

/// The offset of the next message to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position(pub(crate) u64);

impl Position {
    pub(crate) fn encode(self) -> SourceOffset {
        SourceOffset::new(VERSION, &self.0.to_be_bytes())
    }

    pub(crate) fn decode(offset: &SourceOffset) -> Result<Self> {
        check_version(offset.version)?;
        Self::from_bytes(&offset.bytes)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes
            .try_into()
            .map_err(|_| internal("a RabbitMQ stream offset does not have eight bytes"))?;
        Ok(Self(u64::from_be_bytes(bytes)))
    }
}

fn check_version(version: u16) -> Result<()> {
    if version == VERSION {
        return Ok(());
    }
    Err(internal(&format!(
        "a RabbitMQ stream offset has version {version}, this Krishiv reads version {VERSION}"
    )))
}

/// The read of `split` from `from` (included) to `to` (excluded), `None` when that is nothing.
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
    let mut descriptor = from.0.to_be_bytes().to_vec();
    if let Some(to) = to {
        descriptor.extend(to.0.to_be_bytes());
    }
    Ok(Some(ReadUnit {
        split,
        index: 0,
        version: VERSION,
        descriptor: Arc::from(descriptor),
    }))
}

/// The two ends of a [`unit`].
pub(crate) fn decode_unit(unit: &ReadUnit) -> Result<(Position, Option<Position>)> {
    check_version(unit.version)?;
    let (from, to) = unit
        .descriptor
        .split_at_checked(8)
        .ok_or_else(|| internal("a RabbitMQ read has no start"))?;
    let to = (!to.is_empty()).then(|| Position::from_bytes(to));
    Ok((Position::from_bytes(from)?, to.transpose()?))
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
    }

    #[test]
    fn other_versions_and_lengths_are_refused() {
        assert!(Position::decode(&SourceOffset::new(2, &[0; 8])).is_err());
        assert!(Position::decode(&SourceOffset::new(1, &[0; 7])).is_err());
    }

    #[test]
    fn a_unit_keeps_both_ends_and_an_empty_one_is_none() {
        let split = || SplitId::new("orders");
        let (one, five) = (Position(1).encode(), Position(5).encode());
        let bounded = unit(split(), &one, Some(&five)).unwrap().unwrap();
        assert_eq!(
            decode_unit(&bounded).unwrap(),
            (Position(1), Some(Position(5)))
        );
        let open = unit(split(), &one, None).unwrap().unwrap();
        assert_eq!(decode_unit(&open).unwrap(), (Position(1), None));
        assert!(unit(split(), &five, Some(&five)).unwrap().is_none());
        assert!(unit(split(), &five, Some(&one)).unwrap().is_none());
    }
}
