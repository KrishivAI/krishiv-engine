// SPDX-License-Identifier: Apache-2.0
//! Decoded elements, and joining decoded chunks into one array.

use krishiv_io::FormatResult;

use crate::error::bad_chunk;
use crate::grid::advance;

/// Decoded elements in C order (the last dimension fastest).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Elements {
    /// Little-endian values of one size, back to back.
    Fixed(Vec<u8>),
    /// Values of any length.
    Variable {
        /// Where each value starts, then the end of the last one.
        offsets: Vec<usize>,
        /// The values back to back.
        bytes: Vec<u8>,
    },
}

impl Elements {
    /// The variable-length value `i`.
    fn value(&self, i: usize) -> Option<&[u8]> {
        match self {
            Self::Fixed(_) => None,
            Self::Variable { offsets, bytes } => {
                bytes.get(*offsets.get(i)?..*offsets.get(i.checked_add(1)?)?)
            }
        }
    }
}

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
    /// Per element the part it comes from and its place there.
    Variable {
        source: Vec<Option<(usize, usize)>>,
        parts: Vec<Elements>,
    },
}

impl ArrayBuilder {
    /// An array of `shape` full of `fill`, whose elements take `size` bytes
    /// each, or any number when `None`.
    ///
    /// # Errors
    /// The array does not fit in memory addresses, or `fill` is not one
    /// element.
    pub fn new(shape: Vec<usize>, size: Option<usize>, fill: Vec<u8>) -> FormatResult<Self> {
        let too_large = || bad_chunk("a Zarr region is too large to address");
        let count = element_count(&shape).ok_or_else(too_large)?;
        let out = match size {
            Some(size) => {
                if fill.len() != size {
                    return Err(bad_chunk("the fill value is not one element"));
                }
                let total = count.checked_mul(size).ok_or_else(too_large)?;
                let bytes = if fill.iter().all(|b| *b == 0) {
                    vec![0; total]
                } else {
                    fill.repeat(count)
                };
                Out::Fixed { size, bytes }
            }
            None => Out::Variable {
                source: vec![None; count],
                parts: Vec::new(),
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
        part: Elements,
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
        let holds = match (&self.out, &part) {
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
            match (&mut self.out, &part) {
                (Out::Fixed { size, bytes }, Elements::Fixed(src)) => {
                    let len = run * *size;
                    let src = src.get(from * *size..from * *size + len);
                    let dst = bytes.get_mut(to * *size..to * *size + len);
                    let (Some(src), Some(dst)) = (src, dst) else {
                        return Err(mismatch());
                    };
                    dst.copy_from_slice(src);
                }
                (Out::Variable { source, parts }, _) => {
                    let dst = source.get_mut(to..to + run).ok_or_else(mismatch)?;
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = Some((parts.len(), from + i));
                    }
                }
                _ => return Err(mismatch()),
            }
            if !advance(&mut at, outer) {
                break;
            }
        }
        if let Out::Variable { parts, .. } = &mut self.out {
            parts.push(part);
        }
        Ok(())
    }

    /// The array.
    ///
    /// # Errors
    /// The offsets of a pasted part are out of range.
    pub fn finish(self) -> FormatResult<Elements> {
        let (source, parts) = match self.out {
            Out::Fixed { bytes, .. } => return Ok(Elements::Fixed(bytes)),
            Out::Variable { source, parts } => (source, parts),
        };
        let mut offsets = Vec::with_capacity(source.len() + 1);
        let mut bytes = Vec::new();
        offsets.push(0);
        for slot in source {
            let value = match slot {
                None => self.fill.as_slice(),
                Some((part, i)) => (parts.get(part).and_then(|p| p.value(i)))
                    .ok_or_else(|| bad_chunk("a variable-length value is out of range"))?,
            };
            bytes.extend_from_slice(value);
            offsets.push(bytes.len());
        }
        Ok(Elements::Variable { offsets, bytes })
    }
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
    use super::{ArrayBuilder, Elements};

    #[test]
    fn edge_chunks_are_cut_and_gaps_are_filled() {
        let mut b = ArrayBuilder::new(vec![3, 3], Some(1), vec![9]).unwrap();
        b.paste(&[0, 0], &[2, 2], Elements::Fixed(vec![1, 2, 3, 4]))
            .unwrap();
        b.paste(&[2, 2], &[2, 2], Elements::Fixed(vec![5, 6, 7, 8]))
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
        b.paste(&[0], &[2], part).unwrap();
        let want = Elements::Variable {
            offsets: vec![0, 2, 2, 3],
            bytes: b"ab-".to_vec(),
        };
        assert_eq!(b.finish().unwrap(), want);

        let mut b = ArrayBuilder::new(vec![], Some(2), vec![0, 0]).unwrap();
        b.paste(&[], &[], Elements::Fixed(vec![7, 8])).unwrap();
        assert_eq!(b.finish().unwrap(), Elements::Fixed(vec![7, 8]));
    }

    #[test]
    fn wrong_parts_are_errors() {
        let mut b = ArrayBuilder::new(vec![2], Some(1), vec![0]).unwrap();
        assert!(b.paste(&[0], &[2], Elements::Fixed(vec![1])).is_err());
        assert!(b.paste(&[0, 0], &[1, 1], Elements::Fixed(vec![1])).is_err());
        assert!(ArrayBuilder::new(vec![usize::MAX, 2], Some(1), vec![0]).is_err());
        assert!(ArrayBuilder::new(vec![2], Some(2), vec![0]).is_err());
    }
}
