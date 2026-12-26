// SPDX-License-Identifier: Apache-2.0
//! Spark's `KafkaOffsetRangeCalculator`: how the offset ranges of an epoch are cut into the ranges
//! its tasks read, for `maxRecordsPerPartition` and `minPartitions`.
//!
//! Spark cuts first and drops the empty ranges after; here a range is never cut into more parts than
//! it has records, which gives the same ranges without making the empty ones.

/// `[from, to)` of the partition with this number.
pub(crate) type Range = (usize, i64, i64);

/// `ceil(size / max)`, at least 1; `max` below 1 is no limit.
pub(crate) fn pieces(size: i64, max: i64) -> i64 {
    if max <= 0 || size <= max {
        1
    } else {
        size / max + i64::from(size % max != 0)
    }
}

/// Spark's `getDividedPartition`: `[from, to)` in `parts` pieces, each the integer share of what is
/// left (10 in 4 pieces: 2, 2, 3, 3).
fn divide(from: i64, to: i64, parts: i64) -> Vec<(i64, i64)> {
    let parts = parts.min(to - from);
    let (mut out, mut begin, mut remaining) = (Vec::new(), from, to - from);
    for part in 0..parts {
        let step = remaining / (parts - part);
        remaining -= step;
        out.push((begin, begin + step));
        begin += step;
    }
    out
}

/// `[from, to)` in pieces of at most `max` records.
pub(crate) fn cut(from: i64, to: i64, max: i64) -> Vec<(i64, i64)> {
    divide(from, to, pieces(to - from, max))
}

/// Spark's `getPartCount`: the parts of a range of `size` when `total` records are read in `min`.
fn part_count(size: i64, total: i64, min: i64) -> i64 {
    #[expect(
        clippy::cast_precision_loss,
        reason = "Spark computes the share in doubles"
    )]
    let share = size as f64 / total as f64 * min as f64;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Java's Math.round: the floor of x + 0.5, as a long"
    )]
    let parts = (share + 0.5).floor() as i64;
    parts.max(1)
}

/// The second half of Spark's `getRanges`: `ranges`, already cut to `maxRecordsPerPartition` and none
/// empty, cut further so that there are about `min` of them. A partition with a range too small to be
/// cut keeps all its ranges, and the others share what is left of `min`.
/// `None` when that gives more than `most` ranges.
pub(crate) fn at_least(min: i64, ranges: Vec<Range>, most: i64) -> Option<Vec<Range>> {
    if i64::try_from(ranges.len()).is_ok_and(|n| n >= min) {
        return Some(ranges);
    }
    let size = |r: &Range| r.2 - r.1;
    let sum = |ranges: &mut dyn Iterator<Item = &Range>| {
        ranges.fold(0_i64, |total, r| total.saturating_add(size(r)))
    };
    let total = sum(&mut ranges.iter());
    let small: Vec<&Range> = ranges
        .iter()
        .filter(|r| part_count(size(r), total, min) == 1)
        .collect();
    let split_total = total - sum(&mut small.iter().copied());
    let split_min = (min - i64::try_from(small.len()).unwrap_or(i64::MAX)).max(1);
    let whole: std::collections::BTreeSet<usize> = small.iter().map(|r| r.0).collect();
    let parts = |r: &Range| {
        if whole.contains(&r.0) {
            1
        } else {
            part_count(size(r), split_total, split_min).min(size(r))
        }
    };
    let count = ranges
        .iter()
        .fold(0_i64, |count, r| count.saturating_add(parts(r)));
    if count > most {
        return None;
    }
    let mut out = Vec::new();
    for range in &ranges {
        let cut = divide(range.1, range.2, parts(range));
        out.extend(cut.into_iter().map(|(from, to)| (range.0, from, to)));
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOST: i64 = 1_000;

    #[test]
    fn cut_matches_spark_divided_partition() {
        assert_eq!(cut(0, 10, 0), vec![(0, 10)]);
        assert_eq!(cut(0, 10, 10), vec![(0, 10)]);
        assert_eq!(cut(0, 10, 3), vec![(0, 2), (2, 4), (4, 7), (7, 10)]);
        assert_eq!(cut(0, 10, 4), vec![(0, 3), (3, 6), (6, 10)]);
        assert_eq!(cut(5, 12, 2), vec![(5, 6), (6, 8), (8, 10), (10, 12)]);
        let pieces = cut(100, 1100, 300);
        assert_eq!(pieces.first().map(|p| p.0), Some(100));
        assert_eq!(pieces.last().map(|p| p.1), Some(1100));
        assert_eq!(pieces.len(), 4);
        // The count does not overflow: `size + max - 1` would.
        let (max, half) = (1_i64 << 62, i64::MAX / 2);
        assert_eq!(
            cut(0, i64::MAX - 1, max),
            vec![(0, half), (half, i64::MAX - 1)]
        );
    }

    #[test]
    fn enough_ranges_stay_as_they_are() {
        let ranges = vec![(0, 0, 5), (1, 0, 1)];
        assert_eq!(at_least(2, ranges.clone(), MOST), Some(ranges.clone()));
        assert_eq!(at_least(1, ranges.clone(), MOST), Some(ranges));
        assert_eq!(at_least(3, Vec::new(), MOST), Some(Vec::new()));
    }

    #[test]
    fn one_range_is_cut_into_the_minimum() {
        assert_eq!(
            at_least(4, vec![(0, 0, 10)], MOST),
            Some(vec![(0, 0, 2), (0, 2, 4), (0, 4, 7), (0, 7, 10)])
        );
    }

    #[test]
    fn a_range_is_never_cut_below_one_record() {
        assert_eq!(
            at_least(i64::from(i32::MAX), vec![(0, 7, 9)], MOST),
            Some(vec![(0, 7, 8), (0, 8, 9)])
        );
    }

    #[test]
    fn small_ranges_stay_whole_and_the_others_share_the_rest() {
        // 1 of 10_002 rounds to no part of 4, so two ranges stay and the large one gets the other 2.
        assert_eq!(
            at_least(4, vec![(0, 0, 1), (1, 0, 1), (2, 0, 10_000)], MOST),
            Some(vec![
                (0, 0, 1),
                (1, 0, 1),
                (2, 0, 5_000),
                (2, 5_000, 10_000)
            ])
        );
    }

    #[test]
    fn half_a_part_rounds_up_as_in_java() {
        // Each half of the records is 1.5 of 3 parts, so 2: 4 ranges for a minimum of 3.
        let ranges = at_least(3, vec![(0, 0, 10), (1, 0, 10)], MOST).unwrap();
        assert_eq!(ranges, [(0, 0, 5), (0, 5, 10), (1, 0, 5), (1, 5, 10)]);
    }

    #[test]
    fn too_many_ranges_are_refused_before_they_are_made() {
        assert_eq!(
            at_least(i64::from(i32::MAX), vec![(0, 0, i64::MAX)], MOST),
            None
        );
    }
}
