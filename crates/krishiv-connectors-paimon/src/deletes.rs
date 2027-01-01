// SPDX-License-Identifier: Apache-2.0
//! The rows a deletion vector removes from a data file.
//!
//! An index file holds many vectors, each at its own offset:
//!
//! ```text
//! [length: i32 BE][magic][bitmap][CRC-32: i32 BE]
//! ```
//!
//! `length` counts the magic and the bitmap. Version 1 (magic big-endian) holds one 32-bit roaring
//! bitmap; version 2 (magic little-endian, the layout of Delta and Iceberg) holds a 64-bit one:
//! a count, then a key (the high half of the positions) and a 32-bit bitmap each. The length a
//! split gives for a vector is `length` for version 1, and the whole record for version 2.

use krishiv_common::error::KrishivError;
use roaring::RoaringBitmap;

use crate::error::internal;

const MAGIC_V1: u32 = 1_581_511_376;
const MAGIC_V2: u32 = 1_681_511_377;
/// What surrounds the counted part: the length before it and the checksum after it.
pub(crate) const FRAME: u64 = 8;

fn damaged(what: &str) -> KrishivError {
    internal(&format!("a Paimon deletion vector is damaged: {what}"))
}

/// Takes `N` bytes off the front of `bytes`.
fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], KrishivError> {
    let (head, rest) = bytes
        .split_first_chunk::<N>()
        .ok_or_else(|| damaged("it ends early"))?;
    *bytes = rest;
    Ok(*head)
}

/// The bitmaps of a deletion vector, each with the high half of its positions.
#[derive(Debug)]
pub(crate) struct Deletes(Vec<(u32, RoaringBitmap)>);

impl Deletes {
    /// Reads the vector at the start of `bytes`, whose split gives it `length` bytes.
    pub(crate) fn read(mut bytes: &[u8], length: u64) -> Result<Self, KrishivError> {
        let stored = u64::from(u32::from_be_bytes(take(&mut bytes)?));
        let magic: [u8; 4] = *bytes
            .first_chunk()
            .ok_or_else(|| damaged("it ends early"))?;
        let wide = match (u32::from_be_bytes(magic), u32::from_le_bytes(magic)) {
            (MAGIC_V1, _) => false,
            (_, MAGIC_V2) => true,
            _ => return Err(damaged("it does not start with a known version")),
        };
        if stored + if wide { FRAME } else { 0 } != length {
            return Err(damaged("its length is not the one the snapshot gives"));
        }
        let (counted, rest) = usize::try_from(stored)
            .ok()
            .and_then(|end| bytes.split_at_checked(end))
            .ok_or_else(|| damaged("it ends early"))?;
        // Over the magic and the bitmap: a flipped bit would delete other rows.
        let checksum = rest.first_chunk().ok_or_else(|| damaged("it ends early"))?;
        if u32::from_be_bytes(*checksum) != crc32fast::hash(counted) {
            return Err(damaged("its checksum does not match"));
        }
        let mut bitmap = counted.get(4..).ok_or_else(|| damaged("it ends early"))?;
        let read = |bytes: &mut &[u8]| {
            RoaringBitmap::deserialize_from(bytes).map_err(|e| damaged(&e.to_string()))
        };
        if !wide {
            return Ok(Self(vec![(0, read(&mut bitmap)?)]));
        }
        let count = u64::from_le_bytes(take(&mut bitmap)?);
        let mut parts: Vec<(u32, RoaringBitmap)> = Vec::new();
        for _ in 0..count {
            let key = u32::from_le_bytes(take(&mut bitmap)?);
            // A key given twice would lose the deletes of one of them.
            if parts.last().is_some_and(|(last, _)| *last >= key) {
                return Err(damaged("its keys are not in order"));
            }
            parts.push((key, read(&mut bitmap)?));
        }
        Ok(Self(parts))
    }

    /// How many rows are deleted.
    pub(crate) fn len(&self) -> u64 {
        self.0.iter().map(|(_, bitmap)| bitmap.len()).sum()
    }

    /// The deleted positions, ascending.
    pub(crate) fn positions(&self) -> impl Iterator<Item = u64> + '_ {
        self.0.iter().flat_map(|(high, bitmap)| {
            let high = u64::from(*high) << 32;
            bitmap.iter().map(move |low| high | u64::from(low))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bitmap(positions: &[u32]) -> Vec<u8> {
        let mut bytes = Vec::new();
        let bitmap: RoaringBitmap = positions.iter().copied().collect();
        bitmap.serialize_into(&mut bytes).unwrap();
        bytes
    }

    fn record(magic: [u8; 4], body: &[u8]) -> Vec<u8> {
        let length = u32::try_from(body.len() + 4).unwrap();
        let mut bytes = length.to_be_bytes().to_vec();
        bytes.extend(magic);
        bytes.extend(body);
        let checksum = crc32fast::hash(&bytes[4..]);
        bytes.extend(checksum.to_be_bytes());
        bytes
    }

    fn wide(parts: &[(u32, &[u32])]) -> Vec<u8> {
        let mut body = (parts.len() as u64).to_le_bytes().to_vec();
        for (key, positions) in parts {
            body.extend(key.to_le_bytes());
            body.extend(bitmap(positions));
        }
        record(MAGIC_V2.to_le_bytes(), &body)
    }

    #[test]
    fn version_1_counts_the_magic_and_the_bitmap() {
        let bytes = record(MAGIC_V1.to_be_bytes(), &bitmap(&[1, 7, 70_000]));
        let length = bytes.len() as u64 - FRAME;
        let deletes = Deletes::read(&bytes, length).unwrap();
        assert_eq!(deletes.len(), 3);
        assert_eq!(deletes.positions().collect::<Vec<_>>(), [1, 7, 70_000]);
        assert!(Deletes::read(&bytes, length + FRAME).is_err());
    }

    #[test]
    fn version_2_counts_the_whole_record() {
        let bytes = wide(&[(0, &[3]), (2, &[0, 5])]);
        let deletes = Deletes::read(&bytes, bytes.len() as u64).unwrap();
        let far = 2_u64 << 32;
        assert_eq!(deletes.positions().collect::<Vec<_>>(), [3, far, far + 5]);
        assert!(Deletes::read(&bytes, bytes.len() as u64 - FRAME).is_err());
    }

    #[test]
    fn damaged_vectors_are_refused() {
        let twice = wide(&[(1, &[3]), (1, &[4])]);
        assert!(Deletes::read(&twice, twice.len() as u64).is_err());
        let good = wide(&[(0, &[3])]);
        // One flipped bit of the last position, which the bitmap still decodes.
        let mut flipped = good.clone();
        let at = flipped.len() - 6;
        flipped[at] ^= 1;
        let error = Deletes::read(&flipped, good.len() as u64).unwrap_err();
        assert!(error.to_string().contains("checksum"), "{error}");
        for end in 0..good.len() {
            assert!(Deletes::read(&good[..end], good.len() as u64).is_err());
        }
        let unknown = record([9; 4], &bitmap(&[1]));
        assert!(Deletes::read(&unknown, unknown.len() as u64 - FRAME).is_err());
    }
}
