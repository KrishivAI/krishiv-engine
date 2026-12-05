// SPDX-License-Identifier: Apache-2.0
//! The key bounds a file scan proves for a sorted-runs aggregate above it.
//!
//! The planner hands a scan and the aggregate above it one [`SortedBounds`]
//! cell at instantiation (design note `P3-sortagg-morsel-runs.md` §1, §2).
//! The scan's global state fills it once, before any driver of its pipeline
//! is made: with its row groups' ranges of the key column when exact
//! statistics prove them disjoint but for shared ends
//! ([`krishiv_io::key_bounds`]), else with the reason it could not. A reader
//! treats an unfilled cell as no proof; a driver that reads it empty and
//! one that reads it filled may run side by side, each choice is safe alone.

use std::sync::{Arc, OnceLock};

use krishiv_io::ColumnPath;
use krishiv_io::key_bounds::{KeyBoundsRefusal, KeyRanges};

/// Why a scan proved no bounds (EXPLAIN ANALYZE prints it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BoundsRefusal {
    /// The statistics prove nothing ([`krishiv_io::key_bounds`]).
    Key(KeyBoundsRefusal),
    /// A file's footer is not in the metadata cache: the pass does no I/O.
    FooterNotCached,
    /// A file is not splittable or its format keeps no statistics per unit.
    NoUnitStatistics,
    /// A file's column is not of the type the scan decodes it to, so its
    /// statistics may be in another value domain than the keys.
    TypeDiffers,
    /// Table columns find file columns otherwise than by name (field ids,
    /// Delta column mapping): the statistics' names are not the table's.
    MappedColumns,
}

/// A scan's key ranges, filled once by the scan.
#[derive(Debug, Default)]
pub struct SortedBounds {
    cell: OnceLock<Result<KeyRanges, BoundsRefusal>>,
}

impl SortedBounds {
    /// An unfilled cell.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fills the cell; a cell already filled keeps its first value. A cell
    /// is made per instantiation and a source's global state once per
    /// instantiation, so one scan fills it once. Never share a cell across
    /// runs (a cached plan): another run's runtime partition filters may
    /// drop other files and prove other bounds.
    pub fn fill(&self, bounds: Result<KeyRanges, BoundsRefusal>) {
        let _ = self.cell.set(bounds);
    }

    /// The key ranges, when the scan filled the cell with a proof.
    #[must_use]
    pub fn bounds(&self) -> Option<&KeyRanges> {
        self.cell.get().and_then(|b| b.as_ref().ok())
    }

    /// Why the scan proved nothing; `None` while unfilled or when proved.
    #[must_use]
    pub fn refusal(&self) -> Option<BoundsRefusal> {
        self.cell.get().and_then(|b| b.as_ref().err().copied())
    }

    /// Whether the scan filled the cell.
    #[must_use]
    pub fn is_filled(&self) -> bool {
        self.cell.get().is_some()
    }
}

/// The key column whose bounds a scan proves and the cell it fills: a
/// [`ScanPushdowns`](super::ScanPushdowns) member, made at instantiation.
#[derive(Debug, Clone)]
pub struct SortedBoundsTarget {
    /// A top-level integer column of the table schema.
    pub column: ColumnPath,
    /// Shared with the aggregate that reads it.
    pub cell: Arc<SortedBounds>,
}

#[cfg(test)]
mod tests {
    use krishiv_io::key_bounds::key_bounds;
    use krishiv_io::{ColumnStatistics, FileStatistics, Precision, ScalarValue};

    use super::*;

    /// One unit over `[1, 9]`.
    fn ranges() -> KeyRanges {
        let column = ColumnPath::new("k");
        let mut c = ColumnStatistics::new(column.clone());
        c.min = Precision::Exact(ScalarValue::Int64(1));
        c.max = Precision::Exact(ScalarValue::Int64(9));
        let mut unit = FileStatistics::with_rows(Precision::Exact(9));
        unit.columns.push(c);
        key_bounds([&unit], &column).unwrap_or_else(|e| unreachable!("{e:?}"))
    }

    #[test]
    fn unfilled_cell_is_no_proof() {
        let cell = SortedBounds::new();
        assert!(!cell.is_filled());
        assert!(cell.bounds().is_none());
        assert!(cell.refusal().is_none());
    }

    #[test]
    fn first_fill_wins() {
        let cell = SortedBounds::new();
        cell.fill(Ok(ranges()));
        cell.fill(Err(BoundsRefusal::MappedColumns));
        assert_eq!(cell.bounds(), Some(&ranges()));
        assert!(cell.refusal().is_none());
    }

    #[test]
    fn refusal_is_kept() {
        let cell = SortedBounds::new();
        cell.fill(Err(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping)));
        assert!(cell.is_filled());
        assert!(cell.bounds().is_none());
        assert_eq!(
            cell.refusal(),
            Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
        );
    }
}
