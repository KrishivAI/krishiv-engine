// SPDX-License-Identifier: Apache-2.0
//! The regular chunk grid and the keys its chunks are stored under.

use std::fmt::Write as _;

use krishiv_io::FormatResult;

use crate::error::bad_metadata;

/// Most dimensions an array may have (NumPy's own limit).
const MAX_DIMS: usize = 64;

/// How a chunk's grid position becomes its key below the array's path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkKeys {
    /// V3 `default`: `c/1/2`, and `c` for an array without dimensions.
    Default {
        /// Between the parts: `/` or `.`.
        separator: char,
    },
    /// V2: `1.2`, and `0` for an array without dimensions.
    V2 {
        /// Between the parts: `.` or `/`.
        separator: char,
    },
}

impl ChunkKeys {
    /// The key of the chunk at grid position `index`.
    #[must_use]
    pub fn key(&self, index: &[u64]) -> String {
        let (mut key, separator) = match self {
            Self::Default { separator } => ("c".to_owned(), *separator),
            Self::V2 { separator } => (String::new(), *separator),
        };
        for i in index {
            if !key.is_empty() {
                key.push(separator);
            }
            // Writing to a `String` cannot fail.
            let _ = write!(key, "{i}");
        }
        if key.is_empty() {
            key.push('0');
        }
        key
    }
}

/// A regular grid: every chunk has the same shape; chunks at the upper edge
/// are stored whole and reach past the array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkGrid {
    shape: Vec<u64>,
    chunk_shape: Vec<u64>,
}

impl ChunkGrid {
    /// The grid of an array of `shape` cut into chunks of `chunk_shape`.
    ///
    /// # Errors
    /// The ranks differ, there are more than 64 dimensions, or a chunk
    /// length is zero.
    pub fn new(shape: Vec<u64>, chunk_shape: Vec<u64>) -> FormatResult<Self> {
        if shape.len() != chunk_shape.len() || shape.len() > MAX_DIMS {
            return Err(bad_metadata(format!(
                "a Zarr array of {} dimensions has chunks of {}",
                shape.len(),
                chunk_shape.len()
            )));
        }
        if chunk_shape.contains(&0) {
            return Err(bad_metadata("a Zarr chunk length is 0"));
        }
        Ok(Self { shape, chunk_shape })
    }

    /// The array's shape.
    #[must_use]
    pub fn shape(&self) -> &[u64] {
        &self.shape
    }

    /// The shape of every stored chunk (a shard, when sharded).
    #[must_use]
    pub fn chunk_shape(&self) -> &[u64] {
        &self.chunk_shape
    }

    /// Chunks along each dimension.
    #[must_use]
    pub fn counts(&self) -> Vec<u64> {
        let pairs = self.shape.iter().zip(&self.chunk_shape);
        pairs.map(|(n, chunk)| n.div_ceil(*chunk)).collect()
    }

    /// The first element of the chunk at `index`; `None` outside the grid.
    #[must_use]
    pub fn origin(&self, index: &[u64]) -> Option<Vec<u64>> {
        if index.len() != self.shape.len() {
            return None;
        }
        let dims = index.iter().zip(self.shape.iter().zip(&self.chunk_shape));
        dims.map(|(i, (n, chunk))| i.checked_mul(*chunk).filter(|start| start < n))
            .collect()
    }
}

/// Moves `index` to the next position of a grid of `counts`, the last
/// dimension fastest. `false` after the last one.
pub(crate) fn advance<T: Copy + PartialOrd + From<u8> + std::ops::AddAssign>(
    index: &mut [T],
    counts: &[T],
) -> bool {
    for (i, n) in index.iter_mut().zip(counts).rev() {
        *i += T::from(1);
        if *i < *n {
            return true;
        }
        *i = T::from(0);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{ChunkGrid, ChunkKeys, advance};

    #[test]
    fn keys() {
        let v3 = ChunkKeys::Default { separator: '/' };
        let v2 = ChunkKeys::V2 { separator: '.' };
        assert_eq!(
            (v3.key(&[1, 23]), v3.key(&[])),
            ("c/1/23".into(), "c".into())
        );
        assert_eq!((v2.key(&[1, 23]), v2.key(&[])), ("1.23".into(), "0".into()));
    }

    #[test]
    fn grids() {
        let g = ChunkGrid::new(vec![5, 0, 4], vec![2, 3, 4]).unwrap();
        assert_eq!(g.counts(), [3, 0, 1]);
        assert_eq!(g.origin(&[2, 0, 0]), None);
        let g = ChunkGrid::new(vec![5, 4], vec![2, 4]).unwrap();
        assert_eq!(g.origin(&[2, 0]), Some(vec![4, 0]));
        assert_eq!(g.origin(&[3, 0]), None);
        assert_eq!(g.origin(&[u64::MAX, 0]), None);
        assert!(ChunkGrid::new(vec![5], vec![0]).is_err());
        assert!(ChunkGrid::new(vec![5], vec![]).is_err());
    }

    #[test]
    fn advance_visits_every_position_once() {
        let mut at = [0_u64, 0];
        let mut seen = vec![at];
        while advance(&mut at, &[2, 3]) {
            seen.push(at);
        }
        assert_eq!(seen, [[0, 0], [0, 1], [0, 2], [1, 0], [1, 1], [1, 2]]);
        assert!(!advance::<u64>(&mut [], &[]));
    }
}
