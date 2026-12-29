// SPDX-License-Identifier: Apache-2.0
//! Where a table's stream is: the LSN of the last commit that was read, and the history the database was on.

use std::fmt;

use krishiv_types::stream::SourceOffset;
use serde::{Deserialize, Serialize};

const VERSION: u16 = 1;
const LSN: usize = 10;
const FORK: usize = 16;

/// The log sequence number of a commit: ten bytes that compare as the commits do.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct CommitLsn(pub [u8; LSN]);

impl CommitLsn {
    /// Before every commit; also the server's answer for "none".
    pub const ZERO: Self = Self([0; LSN]);

    /// The LSN in a `binary(10)`; `None` when it has another length.
    #[must_use]
    pub fn read(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self)
    }

    /// Whether it is the server's answer for "none".
    #[must_use]
    pub fn is_zero(self) -> bool {
        self == Self::ZERO
    }

    /// The smallest LSN after this one.
    #[must_use]
    pub fn next(self) -> Self {
        let mut bytes = self.0;
        for byte in bytes.iter_mut().rev() {
            let (sum, carried) = byte.overflowing_add(1);
            *byte = sum;
            if !carried {
                return Self(bytes);
            }
        }
        self
    }

    /// The largest LSN before this one.
    #[must_use]
    pub fn prev(self) -> Self {
        let mut bytes = self.0;
        for byte in bytes.iter_mut().rev() {
            let (difference, borrowed) = byte.overflowing_sub(1);
            *byte = difference;
            if !borrowed {
                return Self(bytes);
            }
        }
        self
    }
}

impl fmt::Display for CommitLsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0x")?;
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02X}"))
    }
}

impl fmt::Debug for CommitLsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// The history a database is on. A restore starts a new one, and LSNs of two histories do not compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Fork(pub [u8; FORK]);

impl Fork {
    /// The login may not see it.
    pub const UNKNOWN: Self = Self([0; FORK]);

    /// Whether both are known and differ.
    #[must_use]
    pub fn differs(self, other: Self) -> bool {
        self != Self::UNKNOWN && other != Self::UNKNOWN && self != other
    }
}

/// Everything up to and including the commit `lsn` was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// The last commit that was read.
    pub lsn: CommitLsn,
    /// The history it is in.
    pub fork: Fork,
}

/// The offset in a checkpoint is not one of this source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the position in the checkpoint is not one of a SQL Server table")]
pub struct PositionError;

impl Position {
    /// As an offset of a checkpoint.
    #[must_use]
    pub fn encode(self) -> SourceOffset {
        let mut bytes = [0; LSN + FORK];
        let (lsn, fork) = bytes.split_at_mut(LSN);
        lsn.copy_from_slice(&self.lsn.0);
        fork.copy_from_slice(&self.fork.0);
        SourceOffset::new(VERSION, &bytes)
    }

    /// Read from an offset of a checkpoint.
    ///
    /// # Errors
    /// When it is of another version or length.
    pub fn decode(offset: &SourceOffset) -> Result<Self, PositionError> {
        let (lsn, fork) = offset
            .bytes
            .split_at_checked(LSN)
            .filter(|_| offset.version == VERSION)
            .ok_or(PositionError)?;
        Ok(Self {
            lsn: CommitLsn::read(lsn).ok_or(PositionError)?,
            fork: Fork(fork.try_into().map_err(|_| PositionError)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbours_carry_over_bytes_and_stop_at_the_ends() {
        let lsn = CommitLsn([0, 0, 0, 0x2a, 0, 0, 0, 0xff, 0xff, 0xff]);
        let next = CommitLsn([0, 0, 0, 0x2a, 0, 0, 1, 0, 0, 0]);
        assert_eq!(lsn.next(), next);
        assert_eq!(next.prev(), lsn);
        assert!(lsn < next);
        assert_eq!(CommitLsn::ZERO.prev(), CommitLsn::ZERO);
        assert_eq!(CommitLsn([0xff; 10]).next(), CommitLsn([0xff; 10]));
    }

    #[test]
    fn a_position_survives_the_checkpoint() {
        let position = Position {
            lsn: CommitLsn([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
            fork: Fork([7; 16]),
        };
        let offset = position.encode();
        assert_eq!(Position::decode(&offset), Ok(position));
        let newer = SourceOffset::new(2, &offset.bytes);
        assert_eq!(Position::decode(&newer), Err(PositionError));
        let short = SourceOffset::new(1, &offset.bytes[..25]);
        assert_eq!(Position::decode(&short), Err(PositionError));
        assert_eq!(position.lsn.to_string(), "0x0102030405060708090A");
    }

    #[test]
    fn an_unknown_history_differs_from_none() {
        assert!(Fork([1; 16]).differs(Fork([2; 16])));
        assert!(!Fork([1; 16]).differs(Fork::UNKNOWN));
        assert!(!Fork::UNKNOWN.differs(Fork([1; 16])));
    }
}
