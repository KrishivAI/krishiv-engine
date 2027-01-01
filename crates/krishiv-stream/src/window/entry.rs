// SPDX-License-Identifier: Apache-2.0
//! The entries of a stream window's state table.
//!
//! A row's key starts with its base: the partition's prefix, [`TAG_ROW`], the order key, and the row (`RowValue v1`).
//! Each part has its own end, so no base starts another, and a row's entries come together in a scan:
//! - base, [`KEY_ROW`]: how many copies of the row arrived ([`Entry`]);
//! - base, [`KEY_RESULT`], a copy's number in 8 bytes, big-endian: the values sent for that copy (`RowValue v1`), in a
//!   changelog only.
//!
//! A value starts with a zero byte (it has no expiry of its own), its schema id and its kind. The bytes are persisted: a
//! change needs a new state name.

use bytes::{BufMut, Bytes, BytesMut};
use krishiv_exec::Result;

use super::corrupt;
use crate::state_layout::StatePlace;

/// Follows the partition's prefix.
pub(super) const TAG_ROW: u8 = 0x01;
/// Ends the key of a row.
pub(super) const KEY_ROW: u8 = 0x00;
/// Follows the base in the key of a result.
const KEY_RESULT: u8 = 0x01;

const KIND_ROW: u8 = 0x00;
const KIND_RESULT: u8 = 0x01;

/// A row in state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Entry {
    /// The length of the partition's prefix in the key.
    pub(super) partition: u32,
    /// The length of the order key.
    pub(super) order: u32,
    /// How many copies arrived. 0 only until the next barrier, for a row that is gone.
    pub(super) copies: i64,
}

impl Entry {
    pub(super) fn encode(&self, place: StatePlace) -> Bytes {
        let mut out = place.start_value(17);
        out.put_u8(KIND_ROW);
        out.put_u32(self.partition);
        out.put_u32(self.order);
        out.put_i64(self.copies);
        out.freeze()
    }
}

/// A value of the table.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Stored<'a> {
    Row(Entry),
    /// The values sent for a copy of a row.
    Result(&'a [u8]),
}

impl<'a> Stored<'a> {
    pub(super) fn decode(place: StatePlace, value: &'a [u8]) -> Result<Self> {
        match place.read_value(value)? {
            [KIND_ROW, p0, p1, p2, p3, o0, o1, o2, o3, copies @ ..] => {
                let copies = <[u8; 8]>::try_from(copies)
                    .map_err(|_| corrupt("a row entry of a stream window has the wrong length"))?;
                Ok(Self::Row(Entry {
                    partition: u32::from_be_bytes([*p0, *p1, *p2, *p3]),
                    order: u32::from_be_bytes([*o0, *o1, *o2, *o3]),
                    copies: i64::from_be_bytes(copies),
                }))
            }
            [KIND_RESULT, result @ ..] => Ok(Self::Result(result)),
            _ => Err(corrupt("an entry of a stream window has an unknown form")),
        }
    }
}

/// The value that holds the encoded values `result`.
pub(super) fn encode_result(place: StatePlace, result: &[u8]) -> Bytes {
    let mut out = place.start_value(1 + result.len());
    out.put_u8(KIND_RESULT);
    out.put_slice(result);
    out.freeze()
}

/// The key of the values sent for copy `copy`, counted from 0, of the row at `base`.
pub(super) fn result_key(base: &[u8], copy: i64) -> Bytes {
    let mut out = BytesMut::with_capacity(base.len() + 9);
    out.put_slice(base);
    out.put_u8(KEY_RESULT);
    out.put_i64(copy);
    out.freeze()
}

/// The copy a result's key is for, if it is one of the row at `base`.
pub(super) fn result_copy(base: &[u8], key: &[u8]) -> Option<i64> {
    let copy = key.strip_prefix(base)?.strip_prefix(&[KEY_RESULT])?;
    let copy = i64::from_be_bytes(copy.try_into().ok()?);
    (copy >= 0).then_some(copy)
}

#[cfg(test)]
mod tests {
    use krishiv_state::{StateSlot, ValueSchemaId};

    use super::*;

    const PLACE: StatePlace = StatePlace {
        slot: StateSlot(6),
        value_schema: ValueSchemaId(0),
    };
    const ENTRY: Entry = Entry {
        partition: 5,
        order: 300,
        copies: 2,
    };

    #[test]
    fn values_read_back_as_they_were_written() {
        let row = ENTRY.encode(PLACE);
        assert_eq!(Stored::decode(PLACE, &row).unwrap(), Stored::Row(ENTRY));
        for result in [&b""[..], b"abc"] {
            let value = encode_result(PLACE, result);
            assert_eq!(
                Stored::decode(PLACE, &value).unwrap(),
                Stored::Result(result)
            );
        }
    }

    #[test]
    fn damaged_values_are_refused() {
        let row = ENTRY.encode(PLACE);
        for len in 0..row.len() {
            assert!(Stored::decode(PLACE, &row[..len]).is_err(), "{len} bytes");
        }
        let long = [&row[..], &[0]].concat();
        let error = Stored::decode(PLACE, &long).unwrap_err();
        assert!(text(&error).contains("wrong length"));
        for value in [&[0, 0, 0, 2][..], &[0, 0, 0]] {
            let error = Stored::decode(PLACE, value).unwrap_err();
            assert!(text(&error).contains("unknown form"));
        }
    }

    /// The error with its causes.
    fn text(error: &dyn std::error::Error) -> String {
        let causes = std::iter::successors(Some(error), |error| error.source());
        causes.map(|error| format!("{error}\n")).collect()
    }

    #[test]
    fn a_result_belongs_to_one_copy_of_one_row() {
        let key = result_key(b"row", 7);
        assert_eq!(result_copy(b"row", &key), Some(7));
        assert_eq!(result_copy(b"rox", &key), None);
        assert_eq!(result_copy(b"ro", &key), None);
        assert_eq!(result_copy(b"row", &key[..key.len() - 1]), None);
        assert_eq!(result_copy(b"row", &result_key(b"row", -1)), None);
        let row = [&b"row"[..], &[KEY_ROW]].concat();
        assert_eq!(result_copy(b"row", &row), None);
        // The row comes first, then its copies in order.
        assert!(row[..] < result_key(b"row", 0)[..]);
        assert!(result_key(b"row", 1) < result_key(b"row", 256));
    }
}
