// SPDX-License-Identifier: Apache-2.0
//! Reciprocal rank fusion: one ranking out of several, for a hybrid search
//! that ranks the same rows by vector distance and by text score.
//!
//! The two scores have no common scale, so only the places count. An item at
//! place `r` (from 1) of a list with weight `w` gets `w / (k + r)`, and its
//! score is the sum over the lists that hold it. A larger `k` makes the first
//! places count less against the later ones; 60 is the usual value.

/// The usual `k`.
pub const DEFAULT_RANK_CONSTANT: f64 = 60.0;

/// The largest `k`: beyond it, neighbouring places get the same share in f64.
pub const MAX_RANK_CONSTANT: f64 = 4_294_967_296.0;

/// One ranking to fuse: its items, best first, and how much it counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Ranking<'a, T> {
    /// The items, best first. Only the first place of a repeated item counts.
    pub items: &'a [T],
    /// The weight; 1 for lists that count the same.
    pub weight: f64,
}

/// The `limit` best items over all `rankings` with their scores, best first;
/// equal scores are ordered by item, so the answer does not depend on the
/// order of the rankings beyond the rounding of the sums.
///
/// `None` when `k` or a weight is negative or not finite, or `k` is above
/// [`MAX_RANK_CONSTANT`].
#[must_use]
pub fn reciprocal_rank_fusion<T: Copy + Ord>(
    rankings: &[Ranking<'_, T>],
    k: f64,
    limit: usize,
) -> Option<Vec<(T, f64)>> {
    let valid = |v: f64| v.is_finite() && v >= 0.0;
    if !valid(k) || k > MAX_RANK_CONSTANT || !rankings.iter().all(|r| valid(r.weight)) {
        return None;
    }
    // (item, ranking, share), so that equal items meet in the order of the
    // rankings, the best place of each first.
    let mut shares: Vec<(T, usize, f64)> = Vec::new();
    for (number, ranking) in rankings.iter().enumerate() {
        let mut place = k;
        for &item in ranking.items {
            place += 1.0;
            // Adding 0 turns the -0 of a weight of -0 into 0, so it ties with 0.
            shares.push((item, number, ranking.weight / place + 0.0));
        }
    }
    shares.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)).then(b.2.total_cmp(&a.2)));
    shares.dedup_by(|later, first| (later.0, later.1) == (first.0, first.1));

    let mut fused: Vec<(T, f64)> = Vec::new();
    for (item, _, share) in shares {
        match fused.last_mut() {
            Some((last, score)) if *last == item => *score += share,
            _ => fused.push((item, share)),
        }
    }
    // Stable, so equal scores stay ordered by item.
    fused.sort_by(|a, b| b.1.total_cmp(&a.1));
    fused.truncate(limit);
    Some(fused)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ranking(items: &[u64]) -> Ranking<'_, u64> {
        Ranking { items, weight: 1.0 }
    }

    #[test]
    fn an_item_in_both_lists_beats_the_first_of_one() {
        let lists = [ranking(&[1, 2, 3]), ranking(&[4, 2, 5])];
        let got = reciprocal_rank_fusion(&lists, DEFAULT_RANK_CONSTANT, 10).unwrap();
        let order: Vec<u64> = got.iter().map(|g| g.0).collect();
        // 1 and 4 tie, and so do 3 and 5: the lower item comes first.
        assert_eq!(order, [2, 1, 4, 3, 5]);
        assert!((got[0].1 - 2.0 / 62.0).abs() < 1e-15);
        assert!((got[1].1 - 1.0 / 61.0).abs() < 1e-15);
        let two = reciprocal_rank_fusion(&lists, DEFAULT_RANK_CONSTANT, 2).unwrap();
        assert_eq!(two, got[..2]);
    }

    #[test]
    fn a_weight_moves_a_list_ahead() {
        let text = Ranking {
            items: &[4_u64, 5],
            weight: 2.0,
        };
        let got = reciprocal_rank_fusion(&[ranking(&[1, 2]), text], 60.0, 3).unwrap();
        let order: Vec<u64> = got.iter().map(|g| g.0).collect();
        assert_eq!(order, [4, 5, 1]);
    }

    #[test]
    fn a_repeated_item_counts_once_at_its_best_place() {
        // The repeat keeps its place: 8 is third.
        let got = reciprocal_rank_fusion(&[ranking(&[7, 7, 8])], 0.0, 9).unwrap();
        assert_eq!(got, [(7, 1.0), (8, 1.0 / 3.0)]);
    }

    #[test]
    fn empty_input_and_bad_constants() {
        let none: [Ranking<'_, u64>; 0] = [];
        assert_eq!(reciprocal_rank_fusion(&none, 60.0, 5), Some(vec![]));
        assert_eq!(
            reciprocal_rank_fusion(&[ranking(&[])], 60.0, 5),
            Some(vec![])
        );
        assert_eq!(
            reciprocal_rank_fusion(&[ranking(&[1])], 2.0 * MAX_RANK_CONSTANT, 5),
            None
        );
        let lists = [
            Ranking {
                items: &[2_u64],
                weight: 0.0,
            },
            Ranking {
                items: &[1_u64],
                weight: -0.0,
            },
        ];
        let got = reciprocal_rank_fusion(&lists, 60.0, 5).unwrap();
        assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), [1, 2]);
        for bad in [-1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(reciprocal_rank_fusion(&[ranking(&[1])], bad, 5), None);
            let list = Ranking {
                items: &[1_u64],
                weight: bad,
            };
            assert_eq!(reciprocal_rank_fusion(&[list], 60.0, 5), None);
        }
    }
}
