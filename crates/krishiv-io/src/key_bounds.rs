// SPDX-License-Identifier: Apache-2.0
//! Disjoint key ranges of a scan's units, proven from their statistics.
//!
//! [`key_bounds`] takes the statistics of every unit (row group) any reader
//! of a scan may read and one integer column. When every unit has exact
//! `min` and `max` for it and the ranges, ordered by `(min, max)`, touch at
//! most at their ends (`max_i <= min_{i+1}`), it returns them as
//! [`KeyRanges`]. Then a key strictly inside a range lies in that range
//! only, so all of its rows are in that unit (design note
//! `P3-sortagg-morsel-runs.md` §2). Anything else is [`KeyBoundsRefusal`],
//! never a guess.

use crate::request::{ColumnPath, ScalarValue};
use crate::stats::{ColumnStatistics, FileStatistics};

/// Why [`key_bounds`] proves nothing (shown by EXPLAIN ANALYZE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyBoundsRefusal {
    /// No unit to read.
    NoUnits,
    /// A unit has no exact `min`/`max` for the column (and is not all NULL).
    MissingStatistics,
    /// The column's bounds are not an integer type.
    NotInteger,
    /// Two units' ranges overlap past an endpoint.
    Overlapping,
}

/// Where a key lies among a scan's unit ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyPlace {
    /// Strictly inside one unit's range, which ends at `max`: no other unit
    /// holds the key.
    Interior {
        /// The unit's greatest key.
        max: i64,
    },
    /// At an end of a range: another unit may hold it too.
    Endpoint,
    /// In no range: true statistics never give such a key.
    Outside,
}

/// Unit key ranges in order, disjoint but for shared endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRanges(Box<[(i64, i64)]>);

impl KeyRanges {
    /// Where `key` lies. One binary search: callers ask once per run.
    #[must_use]
    pub fn place(&self, key: i64) -> KeyPlace {
        // The ranges are disjoint, so their maxima ascend too.
        let i = self.0.partition_point(|&(_, max)| max < key);
        match self.0.get(i) {
            Some(&(min, max)) if min < key && key < max => KeyPlace::Interior { max },
            Some(&(min, max)) if min == key || max == key => KeyPlace::Endpoint,
            _ => KeyPlace::Outside,
        }
    }

    /// The ranges, ascending.
    #[must_use]
    pub fn ranges(&self) -> &[(i64, i64)] {
        &self.0
    }
}

/// `units`' ranges of `column`, when they are disjoint but for shared
/// endpoints. Units holding only NULLs (no bounds, every row NULL) are
/// skipped: they hold no key.
///
/// # Errors
/// [`KeyBoundsRefusal`] when the proof does not hold.
pub fn key_bounds<'a>(
    units: impl IntoIterator<Item = &'a FileStatistics>,
    column: &ColumnPath,
) -> Result<KeyRanges, KeyBoundsRefusal> {
    let mut ranges = Vec::new();
    let mut any = false;
    for unit in units {
        any = true;
        let stats = unit
            .column(column)
            .ok_or(KeyBoundsRefusal::MissingStatistics)?;
        let (min, max) = match (stats.min.exact(), stats.max.exact()) {
            (Some(min), Some(max)) => (as_i64(min)?, as_i64(max)?),
            (None, None) if all_null(unit, stats) => continue,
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
    Ok(KeyRanges(ranges.into()))
}

fn all_null(unit: &FileStatistics, stats: &ColumnStatistics) -> bool {
    match (unit.rows.exact(), stats.null_count.exact()) {
        (Some(rows), Some(nulls)) => rows == nulls,
        _ => false,
    }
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
    use crate::stats::Precision;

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

    /// The proven ranges, or the refusal.
    fn ranges(units: &[FileStatistics]) -> Result<Vec<(i64, i64)>, KeyBoundsRefusal> {
        key_bounds(units, &path()).map(|r| r.ranges().to_vec())
    }

    #[test]
    fn touching_ranges_give_their_endpoints_in_any_order() {
        let units = [r(20, 30), r(1, 10), r(10, 20), r(31, 31)];
        assert_eq!(
            ranges(&units),
            Ok(vec![(1, 10), (10, 20), (20, 30), (31, 31)])
        );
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
        assert_eq!(ranges(&units), Ok(vec![(5, 5), (5, 5)]));
        // A one-key unit at another's start sorts before it.
        assert_eq!(ranges(&[r(5, 9), r(5, 5)]), Ok(vec![(5, 5), (5, 9)]));
    }

    #[test]
    fn missing_or_inexact_statistics_prove_nothing() {
        let mut inexact = r(1, 10);
        inexact.columns[0].max = Precision::Inexact(ScalarValue::Int64(10));
        assert_eq!(
            key_bounds(&[inexact], &path()),
            Err(KeyBoundsRefusal::MissingStatistics)
        );
        // The null count is not part of the proof.
        let mut no_nulls = r(1, 10);
        no_nulls.columns[0].null_count = Precision::Absent;
        assert_eq!(ranges(&[no_nulls]), Ok(vec![(1, 10)]));
        // Nor is a unit without bounds taken for all NULL without one.
        let mut unknown = unit(None, None, 0, 10);
        unknown.columns[0].null_count = Precision::Absent;
        assert_eq!(ranges(&[unknown]), Err(KeyBoundsRefusal::MissingStatistics));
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
        assert_eq!(ranges(&units), Ok(vec![(1, 10), (10, 20)]));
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
        assert_eq!(ranges(&[a, b]), Ok(vec![(-3, 7), (7, 9)]));
        let mut s = r(0, 0);
        s.columns[0].min = Precision::Exact(ScalarValue::Boolean(false));
        assert_eq!(key_bounds(&[s], &path()), Err(KeyBoundsRefusal::NotInteger));
    }

    #[test]
    fn a_key_is_inside_at_an_end_or_outside() {
        let units = [r(i64::MIN, 10), r(10, 20), r(30, 30), r(40, i64::MAX)];
        let b = key_bounds(&units, &path()).unwrap_or_else(|e| unreachable!("{e:?}"));
        for (key, want) in [
            (i64::MIN, KeyPlace::Endpoint),
            (i64::MIN + 1, KeyPlace::Interior { max: 10 }),
            (10, KeyPlace::Endpoint),
            (15, KeyPlace::Interior { max: 20 }),
            (20, KeyPlace::Endpoint),
            (25, KeyPlace::Outside),
            (30, KeyPlace::Endpoint),
            (39, KeyPlace::Outside),
            (i64::MAX - 1, KeyPlace::Interior { max: i64::MAX }),
            (i64::MAX, KeyPlace::Endpoint),
        ] {
            assert_eq!(b.place(key), want, "{key}");
        }
    }
}
