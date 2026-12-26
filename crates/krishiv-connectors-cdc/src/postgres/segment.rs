// SPDX-License-Identifier: Apache-2.0
//! The segments of a slot: [`crate::spool::segment`] with the rows of `pgoutput`.

use super::rows::{ChangeRows, TableSchema};
use crate::spool::segment as spool;
pub use crate::spool::segment::*;

/// Writes the segments of a slot.
pub type SegmentWriter = spool::SegmentWriter<ChangeRows>;
/// A finished file of a segment.
pub type Part = spool::Part<TableSchema>;
/// A finished segment.
pub type Segment = spool::Segment<TableSchema>;

#[cfg(test)]
#[path = "segment_tests.rs"]
mod tests;
