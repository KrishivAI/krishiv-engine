// SPDX-License-Identifier: Apache-2.0
//! The Apache DataSketches families behind Spark's `hll_*`, `theta_*`, `kll_*` and `tuple_*` functions
//! (P3-T086, design note section 3.3): argument checks, Spark's error classes, the per-type update
//! encoding and the byte mapping, over the `datasketches` crate. The scalar and aggregate bindings sit on top.

pub mod count_min;
pub mod hll;
pub mod kll;
pub mod theta;
pub mod tuple;

use std::cell::Cell;
use std::hash::{Hash, Hasher};

/// An integer that hashes as its little-endian bytes.
pub(crate) trait LeWord {
    /// Writes the little-endian bytes of `self` to `state`.
    fn write_le<H: Hasher>(self, state: &mut H);
}

impl LeWord for i32 {
    fn write_le<H: Hasher>(self, state: &mut H) {
        state.write(&self.to_le_bytes());
    }
}

impl LeWord for i64 {
    fn write_le<H: Hasher>(self, state: &mut H) {
        state.write(&self.to_le_bytes());
    }
}

/// The elements of an `ARRAY<INT>` or `ARRAY<BIGINT>` key hashed as one run of little-endian words with no length
/// prefix, the bytes Java's `update(int[])` and `update(long[])` hash. Each element goes to the streaming hasher in
/// turn, so no byte buffer of the array is built. The iterator is consumed by the first `hash`; a sketch update
/// hashes its key once.
pub(crate) struct LeWords<I>(Cell<Option<I>>);

impl<I> LeWords<I> {
    /// The words of `values`.
    pub(crate) fn new(values: I) -> Self {
        Self(Cell::new(Some(values)))
    }
}

impl<I: Iterator<Item = W>, W: LeWord> Hash for LeWords<I> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        if let Some(values) = self.0.take() {
            for v in values {
                v.write_le(state);
            }
        }
    }
}
