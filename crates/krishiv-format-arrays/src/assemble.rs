// SPDX-License-Identifier: Apache-2.0
//! Joins decoded chunks into one array.

use krishiv_io::FormatResult;

use crate::bounded::varint;
use crate::elements::Elements;
use crate::error::bad_chunk;
use crate::grid::advance;

/// Joins chunks into an array of `shape`; what no chunk covers is the fill
/// value.
#[derive(Debug)]
pub struct ArrayBuilder {
    shape: Vec<usize>,
    fill: Vec<u8>,
    out: Out,
}

#[derive(Debug)]
enum Out {
    Fixed {
        size: usize,
        bytes: Vec<u8>,
    },
    /// Per element where it is in `data`, [`FILL`] or [`EMPTY`]. Only the
    /// values are kept of a pasted part, each behind its length, which takes
    /// one byte for a value below 128 bytes. No slots
    /// before the first part; [`ArrayBuilder::finish`] turns them into the
    /// offsets of the array, so that there is one table and not two.
    Variable {
        count: usize,
        slots: Vec<usize>,
        data: Vec<u8>,
    },
}

/// The slot of an element that no part covers.
const FILL: usize = usize::MAX;
/// The slot of a value without bytes.
const EMPTY: usize = usize::MAX - 1;

impl ArrayBuilder {
    /// An array of `shape` full of `fill`, whose elements take `size` bytes
    /// each, or any number when `None`.
    ///
    /// # Errors
    /// The array does not fit in memory addresses, or `fill` is not one
    /// element.
    pub fn new(shape: Vec<usize>, size: Option<usize>, fill: Vec<u8>) -> FormatResult<Self> {
        let too_large = too_large_to_address;
        let count = element_count(&shape).ok_or_else(too_large)?;
        let out = match size {
            Some(size) => {
                if fill.len() != size {
                    return Err(bad_chunk("the fill value is not one element"));
                }
                let total = count.checked_mul(size).ok_or_else(too_large)?;
                let mut bytes = Vec::new();
                bytes.try_reserve_exact(total).map_err(|_| too_large())?;
                bytes.resize(total, 0);
                if fill.iter().any(|b| *b != 0) {
                    bytes
                        .chunks_exact_mut(size)
                        .for_each(|element| element.copy_from_slice(&fill));
                }
                Out::Fixed { size, bytes }
            }
            None => Out::Variable {
                count,
                slots: Vec::new(),
                data: Vec::new(),
            },
        };
        Ok(Self { shape, fill, out })
    }

    /// Puts `part`, of `part_shape`, at `origin`. What reaches past the array
    /// is dropped.
    ///
    /// # Errors
    /// The ranks differ, or `part` does not hold `part_shape` elements of
    /// this array's kind.
    pub fn paste(
        &mut self,
        origin: &[usize],
        part_shape: &[usize],
        part: &Elements,
    ) -> FormatResult<()> {
        let mismatch = || bad_chunk("a decoded Zarr chunk does not have the chunk's shape");
        let count = element_count(part_shape).ok_or_else(mismatch)?;
        if origin.len() != self.shape.len() || part_shape.len() != self.shape.len() {
            return Err(mismatch());
        }
        // The part of `part_shape` inside the array.
        let kept: Vec<usize> = (self.shape.iter().zip(origin).zip(part_shape))
            .map(|((n, start), len)| n.saturating_sub(*start).min(*len))
            .collect();
        let holds = match (&self.out, part) {
            (Out::Fixed { size, .. }, Elements::Fixed(b)) => {
                count.checked_mul(*size) == Some(b.len())
            }
            (Out::Variable { .. }, Elements::Variable { offsets, .. }) => {
                count.checked_add(1) == Some(offsets.len())
            }
            _ => false,
        };
        if !holds {
            return Err(mismatch());
        }
        if kept.contains(&0) {
            return Ok(());
        }
        if let Out::Variable { count, slots, .. } = &mut self.out
            && slots.is_empty()
        {
            // One more, for the end of the last value.
            (slots.try_reserve_exact(count.saturating_add(1)))
                .map_err(|_| too_large_to_address())?;
            slots.resize(*count, FILL);
        }
        // Whole runs along the last dimension.
        let (run, outer) = kept
            .split_last()
            .map_or((1, &[][..]), |(run, outer)| (*run, outer));
        let mut at = vec![0; outer.len()];
        loop {
            // `at` leaves the last dimension out: it stays at the start of the run.
            let from = offset(part_shape, at.iter().copied());
            let to = offset(
                &self.shape,
                (0..self.shape.len()).map(|d| {
                    let start = origin.get(d).copied().unwrap_or(0);
                    start + at.get(d).copied().unwrap_or(0)
                }),
            );
            match (&mut self.out, part) {
                (Out::Fixed { size, bytes }, Elements::Fixed(src)) => {
                    let len = run * *size;
                    let src = src.get(from * *size..from * *size + len);
                    let dst = bytes.get_mut(to * *size..to * *size + len);
                    let (Some(src), Some(dst)) = (src, dst) else {
                        return Err(mismatch());
                    };
                    dst.copy_from_slice(src);
                }
                (Out::Variable { slots, data, .. }, _) => {
                    let dst = slots.get_mut(to..to + run).ok_or_else(mismatch)?;
                    for (i, slot) in dst.iter_mut().enumerate() {
                        let value = part.value(from + i).ok_or_else(mismatch)?;
                        if value.is_empty() {
                            *slot = EMPTY;
                            continue;
                        }
                        *slot = data.len();
                        put_varint(data, value.len());
                        data.extend_from_slice(value);
                    }
                }
                _ => return Err(mismatch()),
            }
            if !advance(&mut at, outer) {
                break;
            }
        }
        Ok(())
    }

    /// The array.
    ///
    /// # Errors
    /// A value is out of range.
    pub fn finish(self) -> FormatResult<Elements> {
        let (count, mut offsets, data) = match self.out {
            Out::Fixed { bytes, .. } => return Ok(Elements::Fixed(bytes)),
            Out::Variable { count, slots, data } => (count, slots, data),
        };
        if offsets.is_empty() {
            // Without slots every element is the fill value.
            (offsets.try_reserve_exact(count.saturating_add(1)))
                .map_err(|_| too_large_to_address())?;
            offsets.resize(count, FILL);
        }
        let stored = |at: usize| {
            let mut rest = data.get(at..)?;
            let len = varint(&mut rest)?;
            rest.get(..len)
        };
        let value = |slot: usize| match slot {
            FILL => Ok(self.fill.as_slice()),
            EMPTY => Ok(&[][..]),
            at => stored(at).ok_or_else(|| bad_chunk("a variable-length value is out of range")),
        };
        // Room for just the values: they are here twice until the end.
        let mut total = 0_usize;
        for slot in &offsets {
            let len = value(*slot)?.len();
            total = total.checked_add(len).ok_or_else(too_large_to_address)?;
        }
        let mut bytes = Vec::new();
        (bytes.try_reserve_exact(total)).map_err(|_| too_large_to_address())?;
        for slot in &mut offsets {
            let value = value(*slot)?;
            *slot = bytes.len();
            bytes.extend_from_slice(value);
        }
        offsets.push(bytes.len());
        Ok(Elements::Variable { offsets, bytes })
    }
}

/// Appends `n` as [`varint`] reads it.
fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        let [low, ..] = n.to_le_bytes();
        out.push(low | 0x80);
        n >>= 7;
    }
    let [low, ..] = n.to_le_bytes();
    out.push(low);
}

fn too_large_to_address() -> krishiv_io::FormatError {
    bad_chunk("a Zarr region is too large to address")
}

/// Elements in an array of `shape`; `None` on overflow.
pub(crate) fn element_count(shape: &[usize]) -> Option<usize> {
    if shape.contains(&0) {
        return Some(0);
    }
    shape.iter().try_fold(1_usize, |n, len| n.checked_mul(*len))
}

/// The C-order place of `index` in an array of `shape`; missing trailing
/// indexes are 0. Cannot overflow for an index inside an addressable array.
fn offset(shape: &[usize], index: impl Iterator<Item = usize>) -> usize {
    let index = index.chain(std::iter::repeat(0));
    shape.iter().zip(index).fold(0, |n, (len, i)| n * len + i)
}

#[cfg(test)]
mod tests {
    use super::{ArrayBuilder, Out};
    use crate::elements::Elements;

    #[test]
    fn edge_chunks_are_cut_and_gaps_are_filled() {
        let mut b = ArrayBuilder::new(vec![3, 3], Some(1), vec![9]).unwrap();
        b.paste(&[0, 0], &[2, 2], &Elements::Fixed(vec![1, 2, 3, 4]))
            .unwrap();
        b.paste(&[2, 2], &[2, 2], &Elements::Fixed(vec![5, 6, 7, 8]))
            .unwrap();
        let want = vec![1, 2, 9, 3, 4, 9, 9, 9, 5];
        assert_eq!(b.finish().unwrap(), Elements::Fixed(want));
    }

    #[test]
    fn variable_values_and_no_dimensions() {
        let mut b = ArrayBuilder::new(vec![3], None, b"-".to_vec()).unwrap();
        let part = Elements::Variable {
            offsets: vec![0, 2, 2],
            bytes: b"ab".to_vec(),
        };
        b.paste(&[0], &[2], &part).unwrap();
        let want = Elements::Variable {
            offsets: vec![0, 2, 2, 3],
            bytes: b"ab-".to_vec(),
        };
        assert_eq!(b.finish().unwrap(), want);

        let b = ArrayBuilder::new(vec![2], None, b"-".to_vec()).unwrap();
        let want = Elements::Variable {
            offsets: vec![0, 1, 2],
            bytes: b"--".to_vec(),
        };
        assert_eq!(b.finish().unwrap(), want);

        let mut b = ArrayBuilder::new(vec![], Some(2), vec![0, 0]).unwrap();
        b.paste(&[], &[], &Elements::Fixed(vec![7, 8])).unwrap();
        assert_eq!(b.finish().unwrap(), Elements::Fixed(vec![7, 8]));
    }

    #[test]
    fn lengths_of_any_size_come_back() {
        for n in [0, 1, 127, 128, 300, 1 << 21, u32::MAX as usize, usize::MAX] {
            let mut out = Vec::new();
            super::put_varint(&mut out, n);
            let mut rest = &out[..];
            assert_eq!(super::varint(&mut rest), Some(n));
            assert!(rest.is_empty());
        }
        let long = vec![7; 300];
        let mut b = ArrayBuilder::new(vec![2], None, Vec::new()).unwrap();
        let part = Elements::Variable {
            offsets: vec![0, 300],
            bytes: long.clone(),
        };
        b.paste(&[1], &[1], &part).unwrap();
        let want = Elements::Variable {
            offsets: vec![0, 0, 300],
            bytes: long,
        };
        assert_eq!(b.finish().unwrap(), want);
    }

    /// The offsets are the only table: made with the first part, not again.
    #[test]
    fn one_table_holds_the_places_and_the_offsets() {
        let mut b = ArrayBuilder::new(vec![6], None, b"-".to_vec()).unwrap();
        let part = |offsets: [usize; 3], bytes: &[u8]| Elements::Variable {
            offsets: offsets.to_vec(),
            bytes: bytes.to_vec(),
        };
        b.paste(&[4], &[2], &part([0, 0, 3], b"xyz")).unwrap();
        b.paste(&[0], &[2], &part([0, 2, 2], b"ab")).unwrap();
        let Out::Variable { slots, .. } = &b.out else {
            panic!("not variable");
        };
        let (table, room) = (slots.as_ptr(), slots.capacity());
        let Elements::Variable { offsets, bytes } = b.finish().unwrap() else {
            panic!("not variable");
        };
        assert_eq!((offsets.as_ptr(), offsets.capacity()), (table, room));
        assert_eq!(offsets, [0, 2, 2, 3, 4, 4, 7]);
        assert_eq!(bytes, b"ab--xyz");
    }

    #[test]
    fn wrong_parts_are_errors() {
        let mut b = ArrayBuilder::new(vec![2], Some(1), vec![0]).unwrap();
        assert!(b.paste(&[0], &[2], &Elements::Fixed(vec![1])).is_err());
        assert!(
            b.paste(&[0, 0], &[1, 1], &Elements::Fixed(vec![1]))
                .is_err()
        );
        assert!(ArrayBuilder::new(vec![usize::MAX, 2], Some(1), vec![0]).is_err());
        assert!(ArrayBuilder::new(vec![2], Some(2), vec![0]).is_err());
    }
}
