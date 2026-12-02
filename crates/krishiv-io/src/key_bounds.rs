// SPDX-License-Identifier: Apache-2.0
//! Disjoint key ranges of a scan's units, proven from their statistics.
//!
//! [`key_bounds`] takes the statistics of every unit (row group) a scan
//! reads and one integer column. When every unit has exact `min`, `max` and
//! null count for it, and the ranges, ordered by `min`, touch at most at their
//! ends (`max_i <= min_{i+1}`), it returns the sorted, de-duplicated set `B`
//! of all endpoints. Then a key not in `B` lies strictly inside exactly one
//! unit's range, so all of its rows are in that unit, and that unit's `max`
//! is the key's successor in `B` (design note `P3-sortagg-morsel-runs.md`
//! §2). Anything else is [`KeyBoundsRefusal`], never a guess.

use crate::request::{ColumnPath, ScalarValue};
use crate::stats::FileStatistics;

/// Why [`key_bounds`] proves nothing (shown by EXPLAIN ANALYZE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyBoundsRefusal {
    /// No unit to read.
    NoUnits,
    /// A unit has no exact `min`/`max` or null count for the column.
    MissingStatistics,
    /// The column's bounds are not an integer type.
    NotInteger,
    /// Two units' ranges overlap past an endpoint.
    Overlapping,
}

/// The sorted endpoint set of `units`' ranges of `column`, when the ranges
/// are disjoint but for shared endpoints. Units holding only NULLs (no
/// bounds, every row NULL) are skipped: they hold no key.
///
/// # Errors
/// [`KeyBoundsRefusal`] when the proof does not hold.
pub fn key_bounds<'a>(
    units: impl IntoIterator<Item = &'a FileStatistics>,
    column: &ColumnPath,
) -> Result<Vec<i64>, KeyBoundsRefusal> {
    let mut ranges = Vec::new();
    let mut any = false;
    for unit in units {
        any = true;
        let stats = unit
            .column(column)
            .ok_or(KeyBoundsRefusal::MissingStatistics)?;
        let nulls = stats
            .null_count
            .exact()
            .ok_or(KeyBoundsRefusal::MissingStatistics)?;
        let (min, max) = match (stats.min.exact(), stats.max.exact()) {
            (Some(min), Some(max)) => (as_i64(min)?, as_i64(max)?),
            (None, None) if unit.rows.exact().is_some_and(|rows| rows == nulls) => continue,
            _ => return Err(KeyBoundsRefusal::MissingStatistics),
        };
        if min > max {
            return Err(KeyBoundsRefusal::MissingStatistics);
        }
        ranges.push((min, max));
    }
    if !any {
        return Err(KeyBoundsRefusal::NoUnits);
    }
    ranges.sort_unstable();
    if ranges.windows(2).any(|w| w[0].1 > w[1].0) {
        return Err(KeyBoundsRefusal::Overlapping);
    }
    let mut bounds: Vec<i64> = ranges.iter().flat_map(|&(lo, hi)| [lo, hi]).collect();
    bounds.dedup();
    Ok(bounds)
}

fn as_i64(v: &ScalarValue) -> Result<i64, KeyBoundsRefusal> {
    match *v {
        ScalarValue::Int8(x) => Ok(i64::from(x)),
        ScalarValue::Int16(x) => Ok(i64::from(x)),
        ScalarValue::Int32(x) => Ok(i64::from(x)),
        ScalarValue::Int64(x) => Ok(x),
        _ => Err(KeyBoundsRefusal::NotInteger),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{ColumnStatistics, Precision};

    fn path() -> ColumnPath {
        ColumnPath::new("k")
    }

    fn unit(min: Option<i64>, max: Option<i64>, nulls: u64, rows: u64) -> FileStatistics {
        let mut c = ColumnStatistics::new(path());
        c.null_count = Precision::Exact(nulls);
        c.min = min.map_or(Precision::Absent, |v| {
            Precision::Exact(ScalarValue::Int64(v))
        });
        c.max = max.map_or(Precision::Absent, |v| {
            Precision::Exact(ScalarValue::Int64(v))
        });
        let mut f = FileStatistics::with_rows(Precision::Exact(rows));
        f.columns.push(c);
        f
    }

    fn r(lo: i64, hi: i64) -> FileStatistics {
        unit(Some(lo), Some(hi), 0, 10)
    }

    #[test]
    fn touching_ranges_give_their_endpoints_in_any_order() {
        let units = [r(20, 30), r(1, 10), r(10, 20), r(31, 31)];
        assert_eq!(key_bounds(&units, &path()), Ok(vec![1, 10, 20, 30, 31]));
    }

    #[test]
    fn overlapping_ranges_prove_nothing() {
        let units = [r(1, 10), r(9, 20)];
        assert_eq!(
            key_bounds(&units, &path()),
            Err(KeyBoundsRefusal::Overlapping)
        );
        // A range inside another overlaps too.
        let units = [r(1, 10), r(3, 4)];
        assert_eq!(
            key_bounds(&units, &path()),
            Err(KeyBoundsRefusal::Overlapping)
        );
        // Two units of one value share it at both ends: still disjoint.
        let units = [r(5, 5), r(5, 5)];
        assert_eq!(key_bounds(&units, &path()), Ok(vec![5]));
    }

    #[test]
    fn missing_or_inexact_statistics_prove_nothing() {
        let mut inexact = r(1, 10);
        inexact.columns[0].max = Precision::Inexact(ScalarValue::Int64(10));
        assert_eq!(
            key_bounds(&[inexact], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        let mut no_nulls = r(1, 10);
        no_nulls.columns[0].null_count = Precision::Absent;
        assert_eq!(
            key_bounds(&[no_nulls], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        let other = FileStatistics::with_rows(Precision::Exact(1));
        assert_eq!(
            key_bounds(&[other], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        // No bounds but not every row NULL: unknown keys.
        assert_eq!(
            key_bounds(&[unit(None, None, 3, 10)], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        assert_eq!(
            key_bounds(&[unit(Some(1), None, 0, 10)], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        assert_eq!(
            key_bounds(&[r(9, 1)], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
    }

    #[test]
    fn all_null_units_are_skipped_and_no_units_refused() {
        let units = [r(1, 10), unit(None, None, 10, 10), r(10, 20)];
        assert_eq!(key_bounds(&units, &path()), Ok(vec![1, 10, 20]));
        assert_eq!(key_bounds(&[], &path()), Err(KeyBoundsRefusal::NoUnits));
    }

    #[test]
    fn narrow_integers_widen_and_other_types_are_refused() {
        let mut a = r(0, 0);
        a.columns[0].min = Precision::Exact(ScalarValue::Int32(-3));
        a.columns[0].max = Precision::Exact(ScalarValue::Int16(7));
        let mut b = r(0, 0);
        b.columns[0].min = Precision::Exact(ScalarValue::Int8(7));
        b.columns[0].max = Precision::Exact(ScalarValue::Int8(9));
        assert_eq!(key_bounds(&[a, b], &path()), Ok(vec![-3, 7, 9]));
        let mut s = r(0, 0);
        s.columns[0].min = Precision::Exact(ScalarValue::Boolean(false));
        assert_eq!(key_bounds(&[s], &path()), Err(KeyBoundsRefusal::NotInteger));
    }
}
