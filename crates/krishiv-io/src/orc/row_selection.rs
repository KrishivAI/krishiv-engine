// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./row_selection.rs), Apache-2.0; see NOTICE.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Row selection for ORC files
//!
//! This module provides [`RowSelection`] and [`RowSelector`] types for
//! efficiently skipping rows when scanning ORC files.

use arrow_array::BooleanArray;
use std::cmp::Ordering;
use std::ops::Range;

/// [`RowSelector`] represents a consecutive range of rows to either select or skip
/// when scanning an ORC file.
///
/// A [`RowSelector`] is a building block of [`RowSelection`].
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct RowSelector {
    /// The number of rows
    pub(crate) row_count: usize,

    /// If true, skip `row_count` rows; otherwise select them
    pub(crate) skip: bool,
}

impl RowSelector {
    /// Create a selector to select `row_count` rows
    pub(crate) fn select(row_count: usize) -> Self {
        Self {
            row_count,
            skip: false,
        }
    }

    /// Create a selector to skip `row_count` rows
    pub(crate) fn skip(row_count: usize) -> Self {
        Self {
            row_count,
            skip: true,
        }
    }
}

/// [`RowSelection`] allows selecting or skipping rows when scanning an ORC file.
///
/// This is applied prior to reading column data, and can therefore be used to
/// skip IO to fetch data into memory, improving query performance.
///
/// A typical use-case would be using ORC stripe statistics or file-level
/// indexes to filter out rows that don't satisfy a predicate.
///
/// # Example
///
/// ```text
/// use orc_rust::row_selection::{RowSelection, RowSelector};
///
/// // Create selectors: skip 100 rows, select 50, skip 200
/// let selectors = vec![
///     RowSelector::skip(100),
///     RowSelector::select(50),
///     RowSelector::skip(200),
/// ];
///
/// let selection: RowSelection = selectors.into();
///
/// // Query properties
/// assert_eq!(selection.row_count(), 350);
/// assert_eq!(selection.selects_any(), true);
/// ```
///
/// A [`RowSelection`] maintains the following invariants:
///
/// * It contains no [`RowSelector`] with 0 rows
/// * Consecutive [`RowSelector`]s alternate between skipping and selecting rows
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub(crate) struct RowSelection {
    selectors: Vec<RowSelector>,
}

impl RowSelection {
    /// Create a new empty [`RowSelection`]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Create a [`RowSelection`] from a slice of [`BooleanArray`]
    ///
    /// A null filter value does not select its row.
    pub(crate) fn from_filters(filters: &[BooleanArray]) -> Self {
        let mut next_offset = 0;
        let total_rows = filters.iter().map(arrow_array::BooleanArray::len).sum();

        let iter = filters.iter().flat_map(|filter| {
            let offset = next_offset;
            next_offset += filter.len();

            // Find consecutive ranges of true values
            let mut ranges = vec![];
            let mut start = None;
            for (idx, value) in filter.iter().enumerate() {
                match (value, start) {
                    (Some(true), None) => start = Some(idx),
                    (Some(false) | None, Some(s)) => {
                        ranges.push(s + offset..idx + offset);
                        start = None;
                    }
                    _ => {}
                }
            }
            if let Some(s) = start {
                ranges.push(s + offset..filter.len() + offset);
            }
            ranges
        });

        Self::from_consecutive_ranges(iter, total_rows)
    }

    /// Create a [`RowSelection`] from an iterator of consecutive ranges to keep
    ///
    /// # Arguments
    ///
    /// * `ranges` - Iterator of consecutive ranges (e.g., `10..20`, `30..40`)
    /// * `total_rows` - Total number of rows in the stripe/file
    ///
    /// # Example
    ///
    /// ```text
    /// use orc_rust::row_selection::RowSelection;
    ///
    /// // Select rows 10-19 and 30-39 out of 50 total rows
    /// let selection = RowSelection::from_consecutive_ranges(
    ///     vec![10..20, 30..40].into_iter(),
    ///     50
    /// );
    /// ```
    pub(crate) fn from_consecutive_ranges<I: Iterator<Item = Range<usize>>>(
        ranges: I,
        total_rows: usize,
    ) -> Self {
        let mut selectors: Vec<RowSelector> = Vec::with_capacity(ranges.size_hint().0);
        let mut last_end = 0;

        for range in ranges {
            // Krishiv: a range overlapping the previous one is clipped to its end (no panic).
            let start = range.start.max(last_end);
            let len = range.end.saturating_sub(start);
            if len == 0 {
                continue;
            }

            match start.cmp(&last_end) {
                Ordering::Equal => {
                    // Extend the last selector
                    match selectors.last_mut() {
                        Some(last) if !last.skip => {
                            last.row_count = last.row_count.saturating_add(len);
                        }
                        _ => selectors.push(RowSelector::select(len)),
                    }
                }
                Ordering::Greater => {
                    // Add a skip selector for the gap, then a select selector
                    selectors.push(RowSelector::skip(start - last_end));
                    selectors.push(RowSelector::select(len));
                }
                // `start >= last_end` after the clip.
                Ordering::Less => {}
            }
            last_end = range.end;
        }

        // Add final skip if we didn't cover all rows
        if last_end < total_rows {
            selectors.push(RowSelector::skip(total_rows - last_end));
        }

        Self { selectors }
    }

    /// Create a [`RowSelection`] that selects all `row_count` rows
    pub(crate) fn select_all(row_count: usize) -> Self {
        if row_count == 0 {
            return Self::default();
        }
        Self {
            selectors: vec![RowSelector::select(row_count)],
        }
    }

    /// Create a [`RowSelection`] that skips all `row_count` rows
    pub(crate) fn skip_all(row_count: usize) -> Self {
        if row_count == 0 {
            return Self::default();
        }
        Self {
            selectors: vec![RowSelector::skip(row_count)],
        }
    }

    /// Returns the total number of rows (selected + skipped)
    pub(crate) fn row_count(&self) -> usize {
        self.selectors.iter().map(|s| s.row_count).sum()
    }

    /// Returns the number of selected rows
    pub(crate) fn selected_row_count(&self) -> usize {
        self.selectors
            .iter()
            .filter(|s| !s.skip)
            .map(|s| s.row_count)
            .sum()
    }

    /// Returns the number of skipped rows
    pub(crate) fn skipped_row_count(&self) -> usize {
        self.selectors
            .iter()
            .filter(|s| s.skip)
            .map(|s| s.row_count)
            .sum()
    }

    /// Returns true if this selection selects any rows
    pub(crate) fn selects_any(&self) -> bool {
        self.selectors.iter().any(|s| !s.skip)
    }

    /// Returns an iterator over the [`RowSelector`]s
    pub(crate) fn iter(&self) -> impl Iterator<Item = &RowSelector> {
        self.selectors.iter()
    }

    /// Returns a slice of the underlying [`RowSelector`]s
    pub(crate) fn selectors(&self) -> &[RowSelector] {
        &self.selectors
    }

    /// Splits off the first `row_count` rows from this [`RowSelection`]
    ///
    /// Returns a new [`RowSelection`] containing the first `row_count` rows,
    /// and updates `self` to contain the remaining rows.
    ///
    /// # Example
    ///
    /// ```text
    /// use orc_rust::row_selection::{RowSelection, RowSelector};
    ///
    /// let mut selection = RowSelection::from_consecutive_ranges(
    ///     vec![10..20, 30..40].into_iter(),
    ///     50
    /// );
    ///
    /// let first = selection.split_off(25);
    /// assert_eq!(first.row_count(), 25);
    /// assert_eq!(selection.row_count(), 25);
    /// ```
    pub(crate) fn split_off(&mut self, row_count: usize) -> Self {
        let mut total_count = 0;

        // Find the index where the selector exceeds the row count
        let find = self.selectors.iter().position(|selector| {
            total_count += selector.row_count;
            total_count > row_count
        });

        let Some(split_idx) = find else {
            // Return all selectors if row_count exceeds total
            let selectors = std::mem::take(&mut self.selectors);
            return Self { selectors };
        };

        let mut remaining = self.selectors.split_off(split_idx);

        // Split the selector that crosses the boundary
        let Some(next) = remaining.first_mut() else {
            return Self {
                selectors: Vec::new(),
            };
        };
        let overflow = total_count - row_count;

        if next.row_count != overflow {
            self.selectors.push(RowSelector {
                row_count: next.row_count - overflow,
                skip: next.skip,
            });
        }
        next.row_count = overflow;

        std::mem::swap(&mut remaining, &mut self.selectors);
        Self {
            selectors: remaining,
        }
    }

    /// Create a [`RowSelection`] from row group filter results
    ///
    /// This function converts a boolean vector (one per row group) into a
    /// [`RowSelection`] that skips or selects entire row groups.
    ///
    /// # Arguments
    ///
    /// * `row_group_filter` - Boolean vector where `true` means keep the row group,
    ///   `false` means skip it. Each element corresponds to one row group.
    /// * `rows_per_group` - Number of rows in each row group (typically 10,000)
    /// * `total_rows` - Total number of rows in the stripe/file
    ///
    /// # Returns
    ///
    /// A [`RowSelection`] where:
    /// - `false` entries become `RowSelector::skip(rows_per_group)`
    /// - `true` entries become `RowSelector::select(rows_per_group)`
    /// - Adjacent selectors of the same type are merged
    ///
    /// # Example
    ///
    /// ```text
    /// use orc_rust::row_selection::RowSelection;
    ///
    /// // 3 row groups: skip first, keep second, skip third
    /// let filter = vec![false, true, false];
    /// let selection = RowSelection::from_row_group_filter(&filter, 10000, 30000);
    ///
    /// // Result: skip(10000) + select(10000) + skip(10000)
    /// assert_eq!(selection.row_count(), 30000);
    /// assert_eq!(selection.selected_row_count(), 10000);
    /// ```
    pub(crate) fn from_row_group_filter(
        row_group_filter: &[bool],
        rows_per_group: usize,
        total_rows: usize,
    ) -> Self {
        if row_group_filter.is_empty() {
            return Self::skip_all(total_rows);
        }

        // Krishiv: each group covers the lesser of the stride and the rows left in the stripe
        // (the last group is partial); rows past every group are skipped.
        let mut selectors: Vec<RowSelector> = Vec::new();
        let mut remaining = total_rows;
        let push = |skip: bool, rows: usize, selectors: &mut Vec<RowSelector>| {
            if rows == 0 {
                return;
            }
            match selectors.last_mut() {
                Some(last) if last.skip == skip => {
                    last.row_count = last.row_count.saturating_add(rows);
                }
                _ => selectors.push(if skip {
                    RowSelector::skip(rows)
                } else {
                    RowSelector::select(rows)
                }),
            }
        };
        for &keep in row_group_filter {
            let rows = rows_per_group.min(remaining);
            remaining -= rows;
            push(!keep, rows, &mut selectors);
        }
        push(true, remaining, &mut selectors);

        Self { selectors }
    }

    /// Combine two [`RowSelection`]s using logical AND
    ///
    /// Returns a new [`RowSelection`] representing rows that are selected
    /// in both input selections.
    ///
    /// `other` covers this selection's selected rows; rows of `other` past them are ignored.
    pub(crate) fn and_then(&self, other: &Self) -> Self {
        let mut selectors = vec![];
        let mut first = self.selectors.iter().cloned().peekable();
        let mut second = other.selectors.iter().cloned().peekable();

        let mut to_skip = 0;
        while let Some(b) = second.peek_mut() {
            // Krishiv: `other` longer than this selection's selected rows ends the result there.
            let Some(a) = first.peek_mut() else {
                break;
            };

            if b.row_count == 0 {
                second.next();
                continue;
            }

            if a.row_count == 0 {
                first.next();
                continue;
            }

            if a.skip {
                // Records were skipped when producing second
                to_skip += a.row_count;
                first.next();
                continue;
            }

            let skip = b.skip;
            let to_process = a.row_count.min(b.row_count);

            a.row_count -= to_process;
            b.row_count -= to_process;

            match skip {
                true => to_skip += to_process,
                false => {
                    if to_skip != 0 {
                        selectors.push(RowSelector::skip(to_skip));
                        to_skip = 0;
                    }
                    selectors.push(RowSelector::select(to_process));
                }
            }
        }

        // Process any remaining selectors from first: rows `other` did not cover are skipped.
        for v in first {
            to_skip += v.row_count;
        }

        if to_skip != 0 {
            selectors.push(RowSelector::skip(to_skip));
        }

        Self { selectors }
    }
}

impl From<Vec<RowSelector>> for RowSelection {
    fn from(selectors: Vec<RowSelector>) -> Self {
        let mut result: Vec<RowSelector> = Vec::new();
        for selector in selectors {
            if selector.row_count == 0 {
                continue;
            }
            match result.last_mut() {
                Some(last) if last.skip == selector.skip => {
                    last.row_count += selector.row_count;
                }
                _ => result.push(selector),
            }
        }
        Self { selectors: result }
    }
}

impl From<RowSelection> for Vec<RowSelector> {
    fn from(selection: RowSelection) -> Self {
        selection.selectors
    }
}

impl FromIterator<RowSelector> for RowSelection {
    fn from_iter<T: IntoIterator<Item = RowSelector>>(iter: T) -> Self {
        iter.into_iter().collect::<Vec<_>>().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_selector_select() {
        let selector = RowSelector::select(100);
        assert_eq!(selector.row_count, 100);
        assert!(!selector.skip);
    }

    #[test]
    fn test_row_selector_skip() {
        let selector = RowSelector::skip(50);
        assert_eq!(selector.row_count, 50);
        assert!(selector.skip);
    }

    #[test]
    fn test_row_selection_from_consecutive_ranges() {
        let selection = RowSelection::from_consecutive_ranges(vec![5..10, 15..20].into_iter(), 25);

        let expected = vec![
            RowSelector::skip(5),
            RowSelector::select(5),
            RowSelector::skip(5),
            RowSelector::select(5),
            RowSelector::skip(5),
        ];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.row_count(), 25);
        assert_eq!(selection.selected_row_count(), 10);
        assert_eq!(selection.skipped_row_count(), 15);
    }

    #[test]
    fn test_row_selection_consolidation() {
        let selectors = vec![
            RowSelector::skip(5),
            RowSelector::skip(5),
            RowSelector::select(10),
            RowSelector::select(5),
        ];

        let selection: RowSelection = selectors.into();

        let expected = vec![RowSelector::skip(10), RowSelector::select(15)];

        assert_eq!(selection.selectors, expected);
    }

    #[test]
    fn test_row_selection_select_all() {
        let selection = RowSelection::select_all(100);
        assert_eq!(selection.row_count(), 100);
        assert_eq!(selection.selected_row_count(), 100);
        assert_eq!(selection.skipped_row_count(), 0);
        assert!(selection.selects_any());
    }

    #[test]
    fn test_row_selection_skip_all() {
        let selection = RowSelection::skip_all(100);
        assert_eq!(selection.row_count(), 100);
        assert_eq!(selection.selected_row_count(), 0);
        assert_eq!(selection.skipped_row_count(), 100);
        assert!(!selection.selects_any());
    }

    #[test]
    fn test_row_selection_split_off() {
        let mut selection =
            RowSelection::from_consecutive_ranges(vec![10..30, 40..60].into_iter(), 100);

        let first = selection.split_off(35);

        assert_eq!(first.row_count(), 35);
        assert_eq!(selection.row_count(), 65);

        // First should have: skip(10) + select(20) + skip(5)
        assert_eq!(first.selected_row_count(), 20);

        // Remaining should have: skip(5) + select(20) + skip(40)
        assert_eq!(selection.selected_row_count(), 20);
    }

    #[test]
    fn test_row_selection_and_then() {
        // First selection: skip 5, select 10, skip 5
        let first = RowSelection::from_consecutive_ranges(std::iter::once(5..15), 20);

        // Second selection (operates on the 10 selected rows): skip 2, select 5, skip 3
        let second = RowSelection::from_consecutive_ranges(std::iter::once(2..7), 10);

        let result = first.and_then(&second);

        // Should skip first 5, then skip 2 more (= 7), then select 5, then skip rest
        assert_eq!(result.row_count(), 20);
        assert_eq!(result.selected_row_count(), 5);

        let expected = vec![
            RowSelector::skip(7),
            RowSelector::select(5),
            RowSelector::skip(8),
        ];
        assert_eq!(result.selectors, expected);
    }

    #[test]
    fn test_row_selection_from_filters() {
        use arrow_array::BooleanArray;

        // Create a boolean filter: [false, false, true, true, false]
        let filter = BooleanArray::from(vec![false, false, true, true, false]);

        let selection = RowSelection::from_filters(&[filter]);

        let expected = vec![
            RowSelector::skip(2),
            RowSelector::select(2),
            RowSelector::skip(1),
        ];

        assert_eq!(selection.selectors, expected);
    }

    #[test]
    fn test_row_selection_empty() {
        let selection = RowSelection::new();
        assert_eq!(selection.row_count(), 0);
        assert_eq!(selection.selected_row_count(), 0);
        assert!(!selection.selects_any());
    }

    #[test]
    fn test_row_selection_out_of_order_is_clipped() {
        // Krishiv: an overlapping range is clipped to the previous end, not a panic.
        let selection = RowSelection::from_consecutive_ranges(vec![10..20, 5..15].into_iter(), 25);
        assert_eq!(
            selection.selectors(),
            &[
                RowSelector::skip(10),
                RowSelector::select(10),
                RowSelector::skip(5)
            ]
        );
    }

    #[test]
    fn and_then_with_mismatched_lengths_does_not_panic() {
        let first = RowSelection::from(vec![RowSelector::select(5)]);
        let longer = RowSelection::from(vec![RowSelector::select(8)]);
        assert_eq!(first.and_then(&longer).selected_row_count(), 5);
        let shorter = RowSelection::from(vec![RowSelector::select(2)]);
        assert_eq!(first.and_then(&shorter).row_count(), 5);
        assert_eq!(first.and_then(&shorter).selected_row_count(), 2);
    }

    #[test]
    fn the_last_row_group_keeps_only_the_rows_left() {
        let selection = RowSelection::from_row_group_filter(&[false, true], 10000, 10005);
        assert_eq!(selection.row_count(), 10005);
        assert_eq!(selection.selected_row_count(), 5);
        let selection = RowSelection::from_row_group_filter(&[true, true, true], 10, 15);
        assert_eq!(selection.row_count(), 15);
        assert_eq!(selection.selected_row_count(), 15);
    }

    #[test]
    fn test_row_selection_from_row_group_filter() {
        // 3 row groups: skip first, keep second, skip third
        let filter = vec![false, true, false];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 30000);

        let expected = vec![
            RowSelector::skip(10000),
            RowSelector::select(10000),
            RowSelector::skip(10000),
        ];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.row_count(), 30000);
        assert_eq!(selection.selected_row_count(), 10000);
        assert_eq!(selection.skipped_row_count(), 20000);
    }

    #[test]
    fn test_row_selection_from_row_group_filter_all_keep() {
        // All row groups kept
        let filter = vec![true, true, true];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 30000);

        let expected = vec![RowSelector::select(30000)];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.selected_row_count(), 30000);
    }

    #[test]
    fn test_row_selection_from_row_group_filter_all_skip() {
        // All row groups skipped
        let filter = vec![false, false, false];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 30000);

        let expected = vec![RowSelector::skip(30000)];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.selected_row_count(), 0);
    }

    #[test]
    fn test_row_selection_from_row_group_filter_merge() {
        // Test merging: skip, skip, keep, keep, skip
        let filter = vec![false, false, true, true, false];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 50000);

        // Should merge consecutive skip/select selectors
        let expected = vec![
            RowSelector::skip(20000),   // Merged 2 skips
            RowSelector::select(20000), // Merged 2 selects
            RowSelector::skip(10000),
        ];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.row_count(), 50000);
    }

    #[test]
    fn test_row_selection_from_row_group_filter_remaining_rows() {
        // 2 row groups covering 20000 rows, but total is 25000
        let filter = vec![true, false];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 25000);

        // Should add remaining 5000 rows as skip
        let expected = vec![
            RowSelector::select(10000),
            RowSelector::skip(15000), // 10000 skipped + 5000 remaining
        ];

        assert_eq!(selection.selectors, expected);
        assert_eq!(selection.row_count(), 25000);
    }

    #[test]
    fn test_row_selection_from_row_group_filter_empty() {
        // Empty filter with non-zero total rows
        let filter = vec![];
        let selection = RowSelection::from_row_group_filter(&filter, 10000, 50000);

        // Should skip all rows
        let expected = vec![RowSelector::skip(50000)];
        assert_eq!(selection.selectors, expected);
    }
}
