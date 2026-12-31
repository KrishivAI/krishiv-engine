// SPDX-License-Identifier: Apache-2.0
//! The match counts of outer, semi and anti joins: the 0↔1 transitions of a key, NULL keys, residual counts (a
//! NULL residual, a row that leaves, either input as the preserved side), the error cases, and an oracle: over
//! several epochs of inserts and retractions the change of the shown rows equals that of a batch recompute, with
//! and without a residual condition, for each side and each [`Keep`].

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_types::parse_data_type;

use super::*;
use crate::ivm::arrangement::JoinKey;
use crate::ivm::testing::Lcg;
use crate::ivm::weighted::LateRetraction;
use crate::rows::row_value::decode_rows;

/// A row `(k double, id bigint)` with its weight; `k` is the join key.
type Row = (Option<f64>, i64, i64);
/// Weights by `(bits of k, id)`.
type Weights = BTreeMap<(Option<u64>, i64), i64>;

fn arrangement(input: usize, null_safe: bool) -> Arrangement {
    let key = JoinKey {
        data_type: parse_data_type("double").expect("type parses"),
        null_safe,
    };
    Arrangement::new(7, input, 0, &[key]).expect("arrangement")
}

fn columns(rows: &[Row]) -> (Vec<ArrayRef>, Vec<i64>) {
    let k: ArrayRef = Arc::new(Float64Array::from(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
    ));
    let id: ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    (vec![k, id], rows.iter().map(|r| r.2).collect())
}

fn prepare(a: &Arrangement, rows: &[Row]) -> PreparedDelta {
    let (columns, weights) = columns(rows);
    a.prepare(&columns[..1], &columns, &weights, LateRetraction::Error)
        .expect("prepares")
}

fn null_rows(a: &Arrangement, rows: &[Row]) -> Weights {
    let (columns, weights) = columns(rows);
    weigh(
        &a.null_key_rows(&columns[..1], &columns, &weights)
            .expect("null rows"),
    )
}

/// An arrangement holding `rows`.
fn holding(input: usize, rows: &[Row]) -> Arrangement {
    let mut a = arrangement(input, false);
    let delta = prepare(&a, rows);
    a.integrate(&delta).expect("integrates");
    a
}

fn decode(row: &[u8]) -> (Option<f64>, i64) {
    let fields = Fields::from(vec![
        Field::new("k", A::Float64, true),
        Field::new("id", A::Int64, false),
    ]);
    let columns = decode_rows(&fields, &[row]).expect("decodes");
    let k = columns[0]
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("double");
    let id = columns[1]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("bigint");
    ((!k.is_null(0)).then(|| k.value(0)), id.value(0))
}

/// The weights of single-input rows; each row is returned once and never with weight 0.
fn weigh(rows: &[JoinedRow]) -> Weights {
    let mut out = Weights::new();
    for row in rows {
        assert_eq!(row.rows.len(), 1);
        assert_ne!(row.weight, 0);
        let (k, id) = decode(&row.rows[0]);
        let before = out.insert((k.map(f64::to_bits), id), row.weight);
        assert_eq!(before, None, "a row is returned twice");
    }
    out
}

fn weights(rows: &[Row]) -> Weights {
    rows.iter()
        .map(|&(k, id, w)| ((k.map(f64::to_bits), id), w))
        .collect()
}

/// The residual condition of the tests: NULL when either id is 0, otherwise whether the sum of the ids is even.
fn residual(a: i64, b: i64) -> Option<bool> {
    (a != 0 && b != 0).then_some((a + b) % 2 == 0)
}

fn evaluate(candidates: &CandidatePairs) -> BooleanArray {
    candidates
        .pairs
        .iter()
        .map(|pair| residual(decode(&pair.rows[0]).1, decode(&pair.rows[1]).1))
        .collect()
}

/// One epoch of a match-count join with the residual condition: its change; the counts are integrated.
fn residual_epoch(
    counts: &mut MatchCounts,
    (side, side_delta): (&Arrangement, &PreparedDelta),
    (other, other_delta): (&Arrangement, &PreparedDelta),
    side_index: usize,
    keep: Keep,
) -> Weights {
    let candidates =
        candidate_pairs(side, side_delta, other, other_delta, side_index).expect("pairs");
    let (out, changes) = counts
        .apply(&candidates, &evaluate(&candidates), side, side_delta, keep)
        .expect("applies");
    counts.integrate(&changes).expect("integrates");
    weigh(&out)
}

#[test]
fn a_key_that_gains_its_first_match_shows_all_its_rows() {
    let side = holding(0, &[(Some(1.0), 10, 2), (Some(2.0), 20, 1)]);
    let other = holding(1, &[]);
    // Row 10 loses a copy and row 11 arrives in the epoch that brings the first match.
    let ds = prepare(&side, &[(Some(1.0), 10, -1), (Some(1.0), 11, 1)]);
    let d_other = prepare(&other, &[(Some(1.0), 5, 1)]);
    let semi = key_matches(&side, &ds, &other, &d_other, Keep::Matched).expect("semi");
    assert_eq!(
        weigh(&semi),
        weights(&[(Some(1.0), 10, 1), (Some(1.0), 11, 1)])
    );
    // The anti join shown before the epoch is retracted at the old weight; row 11 was never shown.
    let anti = key_matches(&side, &ds, &other, &d_other, Keep::Unmatched).expect("anti");
    assert_eq!(weigh(&anti), weights(&[(Some(1.0), 10, -2)]));
}

#[test]
fn a_key_that_loses_its_last_match_hides_all_its_rows() {
    let side = holding(0, &[(Some(1.0), 10, 2)]);
    let other = holding(1, &[(Some(1.0), 5, 1)]);
    let ds = prepare(&side, &[(Some(1.0), 10, 1)]);
    let d_other = prepare(&other, &[(Some(1.0), 5, -1)]);
    let semi = key_matches(&side, &ds, &other, &d_other, Keep::Matched).expect("semi");
    assert_eq!(weigh(&semi), weights(&[(Some(1.0), 10, -2)]));
    let anti = key_matches(&side, &ds, &other, &d_other, Keep::Unmatched).expect("anti");
    assert_eq!(weigh(&anti), weights(&[(Some(1.0), 10, 3)]));
}

#[test]
fn a_second_match_changes_nothing() {
    let side = holding(0, &[(Some(1.0), 10, 1)]);
    let other = holding(1, &[(Some(1.0), 5, 1)]);
    let none = prepare(&side, &[]);
    let d_other = prepare(&other, &[(Some(1.0), 6, 1)]);
    for keep in [Keep::Matched, Keep::Unmatched] {
        let out = key_matches(&side, &none, &other, &d_other, keep).expect("matches");
        assert_eq!(weigh(&out), Weights::new());
    }
}

#[test]
fn null_keys_are_returned_as_unmatched_rows() {
    let rows = [
        (None, 1, 1),
        (Some(1.0), 2, 1),
        (None, 1, 2),
        (None, 3, 1),
        (None, 3, -1),
    ];
    let equal = arrangement(0, false);
    assert_eq!(null_rows(&equal, &rows), weights(&[(None, 1, 3)]));
    // Under `<=>` a NULL key matches a NULL key, so the arrangement holds the row.
    assert_eq!(null_rows(&arrangement(0, true), &rows), Weights::new());
}

#[test]
fn null_key_rows_refuses_columns_of_other_lengths() {
    let a = arrangement(0, false);
    let (columns, _) = columns(&[(None, 1, 1)]);
    let short = a.null_key_rows(&columns[..1], &columns, &[]);
    assert!(short.unwrap_err().to_string().contains("other lengths"));
    let no_key = a.null_key_rows(&[], &columns, &[1]);
    assert!(no_key.unwrap_err().to_string().contains("0 key columns"));
}

#[test]
fn a_residual_counts_per_row_and_null_is_no_match() {
    for side_index in [0, 1] {
        let mut side = arrangement(side_index, false);
        let mut other = arrangement(1 - side_index, false);
        let mut counts = MatchCounts::new(&side, side_index);
        assert!(counts.state_name().contains(&format!("mc_{side_index}")));
        // 1 matches 3; 2 matches nothing (its sums are odd or NULL); 0 has only NULL results.
        let ds = prepare(
            &side,
            &[(Some(1.0), 0, 1), (Some(1.0), 1, 1), (Some(1.0), 2, 1)],
        );
        let d_other = prepare(&other, &[(Some(1.0), 0, 1), (Some(1.0), 3, 2)]);
        let out = residual_epoch(
            &mut counts,
            (&side, &ds),
            (&other, &d_other),
            side_index,
            Keep::Matched,
        );
        assert_eq!(out, weights(&[(Some(1.0), 1, 1)]));
        assert_eq!(counts.entries().map(|(_, n)| n).collect::<Vec<_>>(), [2]);
        side.integrate(&ds).expect("integrates");
        other.integrate(&d_other).expect("integrates");

        // Row 1 leaves: it is retracted, and its count goes with it.
        let ds = prepare(&side, &[(Some(1.0), 1, -1)]);
        let none = prepare(&other, &[]);
        let out = residual_epoch(
            &mut counts,
            (&side, &ds),
            (&other, &none),
            side_index,
            Keep::Matched,
        );
        assert_eq!(out, weights(&[(Some(1.0), 1, -1)]));
        assert_eq!(counts.entries().count(), 0);
    }
}

#[test]
fn counts_survive_a_reload() {
    let side = holding(0, &[(Some(1.0), 1, 1)]);
    let mut counts = MatchCounts::new(&side, 0);
    let (state_key, _) = side.entries().next().expect("one row");
    counts.load(state_key.to_vec(), 3);
    assert_eq!(counts.count(state_key), 3);
    assert_eq!(counts.count(b"absent"), 0);
}

/// A new row meets the rows the other side holds after the epoch: never one that leaves in it, and one whose weight
/// changes once, with its new weight.
#[test]
fn a_new_row_meets_the_other_side_as_it_is_after_the_epoch() {
    let side = arrangement(0, false);
    let other = holding(1, &[(Some(1.0), 3, 1), (Some(1.0), 4, 1)]);
    let new = prepare(&side, &[(Some(1.0), 1, 1)]);
    let pairs = |changes: &[Row]| -> Vec<(i64, i64)> {
        candidate_pairs(&side, &new, &other, &prepare(&other, changes), 0)
            .expect("pairs")
            .pairs
            .iter()
            .map(|pair| (decode(&pair.rows[1]).1, pair.weight))
            .collect()
    };
    assert_eq!(pairs(&[(Some(1.0), 3, -1)]), [(4, 1)]);
    assert_eq!(pairs(&[(Some(1.0), 3, 2)]), [(3, 3), (4, 1)]);
}

#[test]
fn inconsistent_states_are_internal_errors() {
    let side = holding(0, &[(Some(1.0), 1, 1)]);
    let other = holding(1, &[(Some(1.0), 3, 1)]);
    let none = prepare(&side, &[]);
    let counts = MatchCounts::new(&side, 0);

    // The stored count is 0 although the leaving row 3 matches row 1.
    let gone = prepare(&other, &[(Some(1.0), 3, -1)]);
    let candidates = candidate_pairs(&side, &none, &other, &gone, 0).expect("pairs");
    assert_eq!(candidates.pairs.len(), 1);
    let below = counts.apply(
        &candidates,
        &BooleanArray::from(vec![true]),
        &side,
        &none,
        Keep::Matched,
    );
    assert!(below.unwrap_err().to_string().contains("to -1 matches"));

    let length = counts.apply(
        &candidates,
        &BooleanArray::from(vec![true, true]),
        &side,
        &none,
        Keep::Matched,
    );
    assert!(
        length
            .unwrap_err()
            .to_string()
            .contains("2 residual results for 1 pairs")
    );

    // A count without its row: the row arrives with a count already stored.
    let empty = arrangement(0, false);
    let mut stale = MatchCounts::new(&empty, 0);
    let (state_key, _) = side.entries().next().expect("one row");
    stale.load(state_key.to_vec(), 1);
    let arrives = prepare(&empty, &[(Some(1.0), 1, 1)]);
    let still = prepare(&other, &[]);
    let candidates = candidate_pairs(&empty, &arrives, &other, &still, 0).expect("pairs");
    let orphan = stale.apply(
        &candidates,
        &evaluate(&candidates),
        &empty,
        &arrives,
        Keep::Matched,
    );
    assert!(
        orphan
            .unwrap_err()
            .to_string()
            .contains("a row of weight 0")
    );
}

#[test]
fn a_count_above_the_limit_is_an_overflow() {
    let side = holding(0, &[(Some(1.0), 1, 1)]);
    let other = holding(1, &[(Some(1.0), 3, i64::MAX)]);
    let none = prepare(&side, &[]);
    let more = prepare(&other, &[(Some(1.0), 5, 1)]);
    let error = key_matches(&side, &none, &other, &more, Keep::Matched).unwrap_err();
    assert!(
        error.to_string().contains("KRISHIV_IVM_WEIGHT_OVERFLOW"),
        "{error}"
    );
}

/// The rows a batch run shows. A NULL key matches nothing.
fn batch(side: &Weights, other: &Weights, keep: Keep, with_residual: bool) -> Weights {
    side.iter()
        .filter(|&(&(k, id), _)| {
            let matched = other.keys().any(|&(other_k, other_id)| {
                k.is_some()
                    && k == other_k
                    && (!with_residual || residual(id, other_id) == Some(true))
            });
            matched == (keep == Keep::Matched)
        })
        .map(|(&row, &w)| (row, w))
        .collect()
}

fn add(to: &mut Weights, change: &Weights) {
    for (&row, &w) in change {
        *to.entry(row).or_insert(0) += w;
    }
    to.retain(|_, w| *w != 0);
}

/// Up to five changes that keep every weight of `now` at zero or above.
fn random_delta(rng: &mut Lcg, now: &Weights) -> Vec<Row> {
    let mut after = now.clone();
    let mut out = Vec::new();
    for _ in 0..rng.next(6) {
        let k = [None, Some(1.0), Some(2.0)][rng.index(3)];
        let id = i64::try_from(rng.next(4)).expect("small");
        let held = after.entry((k.map(f64::to_bits), id)).or_insert(0);
        let w = if *held > 0 && rng.next(2) == 0 {
            -*held
        } else {
            1
        };
        *held += w;
        out.push((k, id, w));
    }
    out
}

#[test]
fn the_changes_add_up_to_a_batch_recompute() {
    for seed in 0..60 {
        for side_index in [0, 1] {
            for keep in [Keep::Matched, Keep::Unmatched] {
                for with_residual in [false, true] {
                    oracle(seed, side_index, keep, with_residual);
                }
            }
        }
    }
}

fn oracle(seed: u64, side_index: usize, keep: Keep, with_residual: bool) {
    let mut rng = Lcg(seed);
    let mut side = arrangement(side_index, false);
    let mut other = arrangement(1 - side_index, false);
    let mut counts = MatchCounts::new(&side, side_index);
    let (mut side_rows, mut other_rows) = (Weights::new(), Weights::new());
    let mut shown = Weights::new();
    for epoch in 0..8 {
        let side_change = random_delta(&mut rng, &side_rows);
        let other_change = random_delta(&mut rng, &other_rows);
        let ds = prepare(&side, &side_change);
        let d_other = prepare(&other, &other_change);
        let out = if with_residual {
            residual_epoch(
                &mut counts,
                (&side, &ds),
                (&other, &d_other),
                side_index,
                keep,
            )
        } else {
            weigh(&key_matches(&side, &ds, &other, &d_other, keep).expect("matches"))
        };
        add(&mut shown, &out);
        if keep == Keep::Unmatched {
            add(&mut shown, &null_rows(&side, &side_change));
        }
        side.integrate(&ds).expect("integrates");
        other.integrate(&d_other).expect("integrates");
        for (rows, change) in [
            (&mut side_rows, &side_change),
            (&mut other_rows, &other_change),
        ] {
            for &row in change {
                add(rows, &weights(&[row]));
            }
        }
        assert_eq!(
            shown,
            batch(&side_rows, &other_rows, keep, with_residual),
            "seed {seed}, epoch {epoch}, side {side_index}, {keep:?}, residual {with_residual}"
        );
    }
}
