// SPDX-License-Identifier: Apache-2.0
//! A place in the binary log as one 64-bit value, so that the spool and `commit_lsn` stay as they are.
//!
//! The sign bit is zero, then 23 bits of file number and 40 bits of offset. The values of two places compare as the
//! places do.

use std::fmt;

use crate::spool::Lsn;

/// Where the first event of a file starts: the file has a mark of four bytes before it.
pub const FILE_START: u64 = 4;
const OFFSET_BITS: u32 = 40;
/// The first offset that does not fit.
const OFFSETS: u64 = 1 << OFFSET_BITS;
/// The first file number that does not fit.
const FILES: u64 = 1 << 23;

/// A place in the log: the number at the end of the file's name, and the offset in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    file: u32,
    offset: u64,
}

/// A place that does not fit, or a file name without a number.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlaceError {
    /// The number or the offset is too large.
    #[error(
        "file number {file} and offset {offset} of the binary log are beyond what a position can hold"
    )]
    TooLarge {
        /// The file's number.
        file: u64,
        /// The offset in it.
        offset: u64,
    },
    /// The name does not end with `.` and a number.
    #[error("{0:?} is not the name of a binary log file")]
    Name(String),
}

impl Place {
    /// The place at `offset` of file number `file`.
    ///
    /// # Errors
    /// [`PlaceError::TooLarge`].
    pub fn new(file: u64, offset: u64) -> Result<Self, PlaceError> {
        let too_large = PlaceError::TooLarge { file, offset };
        if file >= FILES || offset >= OFFSETS {
            return Err(too_large);
        }
        let file = u32::try_from(file).map_err(|_| too_large)?;
        Ok(Self { file, offset })
    }

    /// The place a stored position stands for.
    ///
    /// # Errors
    /// [`PlaceError::TooLarge`] for a value with the sign bit set, which no place gives.
    pub fn of(position: Lsn) -> Result<Self, PlaceError> {
        Self::new(position.0 >> OFFSET_BITS, position.0 & (OFFSETS - 1))
    }

    /// The position to store.
    #[must_use]
    pub fn position(self) -> Lsn {
        Lsn((u64::from(self.file) << OFFSET_BITS) | self.offset)
    }

    /// The file's number.
    #[must_use]
    pub fn file(self) -> u32 {
        self.file
    }

    /// The offset in the file.
    #[must_use]
    pub fn offset(self) -> u64 {
        self.offset
    }

    /// The place `size` bytes on in the same file.
    ///
    /// # Errors
    /// [`PlaceError::TooLarge`].
    pub fn plus(self, size: u64) -> Result<Self, PlaceError> {
        Self::new(u64::from(self.file), self.offset.saturating_add(size))
    }

    /// Whether the server can be asked for the log from here. Its request has 32 bits for the offset.
    #[must_use]
    pub fn can_start(self) -> bool {
        u32::try_from(self.offset).is_ok()
    }
}

impl fmt::Display for Place {
    /// `file 12, offset 345`: names no server and no table, so it may stand in any message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "file {}, offset {}", self.file, self.offset)
    }
}

/// A stored position as [`Place`] shows it.
pub(crate) fn shown(position: Lsn) -> String {
    Place::of(position).map_or_else(|_| position.0.to_string(), |place| place.to_string())
}

/// The names of a server's log files: `binlog.000012` is file 12 of `binlog`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FileNames {
    base: String,
}

impl FileNames {
    /// The base of `name`, and the file's number.
    ///
    /// # Errors
    /// [`PlaceError::Name`], and [`PlaceError::TooLarge`] for a number that does not fit.
    pub fn split(name: &str) -> Result<(Self, u32), PlaceError> {
        let wrong = || PlaceError::Name(name.to_owned());
        let (base, number) = name.rsplit_once('.').ok_or_else(wrong)?;
        if base.is_empty() || number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
            return Err(wrong());
        }
        let number = number.parse().map_err(|_| wrong())?;
        let place = Place::new(number, 0)?;
        let base = base.to_owned();
        Ok((Self { base }, place.file))
    }

    /// The name of file `number`: at least six digits, as the server writes it.
    #[must_use]
    pub fn name(&self, number: u32) -> String {
        format!("{}.{number:06}", self.base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_survives_as_a_position_and_keeps_its_order() {
        let places = [
            (1, 4),
            (1, 5),
            (1, OFFSETS - 1),
            (2, 4),
            (FILES - 1, OFFSETS - 1),
        ];
        let places = places.map(|(file, offset)| Place::new(file, offset).unwrap());
        let positions = places.map(Place::position);
        assert!(positions.is_sorted() && places.is_sorted());
        assert_eq!(positions.map(|p| Place::of(p).unwrap()), places);
        assert!(
            i64::try_from(positions[4].0).is_ok(),
            "it has to fit commit_lsn"
        );
    }

    #[test]
    fn what_does_not_fit_is_an_error() {
        assert!(Place::new(FILES, 4).is_err());
        assert!(Place::new(1, OFFSETS).is_err());
        assert!(Place::of(Lsn(u64::MAX)).is_err());
        assert!(Place::new(1, OFFSETS - 1).unwrap().plus(1).is_err());
        assert!(Place::new(1, u64::from(u32::MAX)).unwrap().can_start());
        assert!(!Place::new(1, 1 << 32).unwrap().can_start());
    }

    #[test]
    fn file_names() {
        let (names, number) = FileNames::split("my.host-bin.000999").unwrap();
        assert_eq!(
            (number, names.name(1000).as_str()),
            (999, "my.host-bin.001000")
        );
        assert_eq!(
            FileNames::split("b.1234567").unwrap().0.name(1_234_567),
            "b.1234567"
        );
        for wrong in [
            "",
            "binlog",
            ".000001",
            "binlog.",
            "binlog.00x",
            "binlog.+1",
            "binlog.99999999999999999999",
        ] {
            assert!(
                matches!(FileNames::split(wrong), Err(PlaceError::Name(_))),
                "{wrong}"
            );
        }
        assert!(matches!(
            FileNames::split("b.99999999"),
            Err(PlaceError::TooLarge { .. })
        ));
    }
}
