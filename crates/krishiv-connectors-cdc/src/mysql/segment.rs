// SPDX-License-Identifier: Apache-2.0
//! The segments of a binary log: [`crate::spool::segment`] with the rows of its events.

use super::rows::{ChangeRows, TableSchema};
use crate::spool::segment as spool;
pub use crate::spool::segment::*;

/// Writes the segments of a log.
pub type SegmentWriter = spool::SegmentWriter<ChangeRows>;
/// A finished file of a segment.
pub type Part = spool::Part<TableSchema>;
/// A finished segment.
pub type Segment = spool::Segment<TableSchema>;
