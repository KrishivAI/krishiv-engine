// SPDX-License-Identifier: Apache-2.0
//! `RecomputePartitionsOp`'s state: an oracle over random epochs (the accumulated output equals the window over
//! the integrated input), independence of arrival order at ties, peers decided by the query's keys only,
//! unmoved rows emitting nothing, a vanishing partition, NULL partitions, late retractions and errors.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Int64Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_types::parse_data_type;

use super::*;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::{decode_rows, encode_row};

/// `(p, o, x)`: partition, order key, payload.
type Row = (Option<i64>, i64, i64);

fn ints(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn state() -> RecomputePartitions {
    RecomputePartitions::new(3, &[parse_data_type("bigint").expect("type")]).expect("state")
}

fn try_prepare(
    s: &RecomputePartitions,
    rows: &[(Row, i64)],
    policy: LateRetraction,
) -> Result<PreparedDelta> {
    let p = ints(rows.iter().map(|r| r.0.0).collect());
    let o = ints(rows.iter().map(|r| Some(r.0.1)).collect());
    let x = ints(rows.iter().map(|r| Some(r.0.2)).collect());
    let w: Vec<i64> = rows.iter().map(|r| r.1).collect();
    s.prepare(&[Arc::clone(&p)], &[p, o, x], &w, policy)
}

fn decode(rows: &[&[u8]], columns: usize) -> Vec<Vec<Option<i64>>> {
    let fields: Fields = (0..columns)
        .map(|i| Field::new(format!("c{i}"), A::Int64, true))
        .collect();
    let decoded = decode_rows(&fields, rows).expect("decodes");
    (0..rows.len())
        .map(|r| {
            decoded
                .iter()
                .map(|c| {
                    let c = c.as_primitive::<Int64Type>();
                    c.is_valid(r).then(|| c.value(r))
                })
                .collect()
        })
        .collect()
}

/// `row_number()`, `rank()` and `sum(x)` over the rows so far, all `OVER (PARTITION BY p ORDER BY o)`; the sum
/// has a `ROWS` frame.
fn windows(sorted: &[Vec<Option<i64>>]) -> Vec<Vec<Option<i64>>> {
    let (mut rank, mut sum) = (0, 0);
    let mut previous = None;
    sorted
        .iter()
        .zip(1_i64..)
        .map(|(row, number)| {
            if previous != Some(row[1]) {
                rank = number;
                previous = Some(row[1]);
            }
            sum += row[2].unwrap_or(0);
            let mut out = row.clone();
            out.extend([Some(number), Some(rank), Some(sum)]);
            out
        })
        .collect()
}

fn eval(partition: &Partition<'_>) -> Result<Vec<(Vec<u8>, i64)>> {
    let expanded: Vec<&[u8]> = partition
        .rows
        .iter()
        .flat_map(|&(row, w)| std::iter::repeat_n(row, usize::try_from(w).expect("small")))
        .collect();
    let mut rows = decode(&expanded, 3);
    rows.sort_by_key(|r| r[1]);
    let out = windows(&rows);
    let columns: Vec<ArrayRef> = (0..6)
        .map(|c| ints(out.iter().map(|r| r[c]).collect()))
        .collect();
    Ok((0..out.len())
        .map(|r| {
            let mut bytes = Vec::new();
            encode_row(&columns, r, &mut bytes).expect("encodes");
            (bytes, 1)
        })
        .collect())
}

fn step(s: &mut RecomputePartitions, rows: &[(Row, i64)]) -> Vec<(Vec<Option<i64>>, i64)> {
    let delta = try_prepare(s, rows, LateRetraction::Error).expect("prepares");
    let out = s.apply(&delta, eval).expect("applies");
    let bytes: Vec<&[u8]> = out.iter().map(|o| o.row.as_slice()).collect();
    decode(&bytes, 6)
        .into_iter()
        .zip(out.iter().map(|o| o.weight))
        .collect()
}

#[test]
fn state_names_carry_the_key_version() {
    let s = state();
    assert_eq!(s.rows_state_name(), "window_rows.k1");
    assert_eq!(s.out_state_name(), "window_out.k1");
}

#[test]
fn accumulated_output_equals_the_window_over_the_integrated_input() {
    let mut rng = Lcg(11);
    for _ in 0..40 {
        let mut s = state();
        let mut input: BTreeMap<Row, i64> = BTreeMap::new();
        let mut output: BTreeMap<Vec<Option<i64>>, i64> = BTreeMap::new();
        for _ in 0..12 {
            let mut delta = Vec::new();
            for _ in 0..=rng.index(6) {
                let live: Vec<Row> = input.keys().copied().collect();
                let (row, w) = if !live.is_empty() && rng.index(3) == 0 {
                    (live[rng.index(live.len())], -1)
                } else {
                    let p = [None, Some(1), Some(2)][rng.index(3)];
                    let small = |i: usize| i64::try_from(i).expect("small");
                    ((p, small(rng.index(4)), small(rng.index(3))), 1)
                };
                let stored = input.entry(row).or_insert(0);
                *stored += w;
                if *stored == 0 {
                    input.remove(&row);
                }
                delta.push((row, w));
            }
            for (row, w) in step(&mut s, &delta) {
                let stored = output.entry(row.clone()).or_insert(0);
                *stored += w;
                assert!(*stored >= 0, "retracts {row:?}, which was never emitted");
                if *stored == 0 {
                    output.remove(&row);
                }
            }
            let mut fresh = state();
            let all: Vec<(Row, i64)> = input.iter().map(|(&r, &w)| (r, w)).collect();
            let expected: BTreeMap<_, _> = step(&mut fresh, &all).into_iter().collect();
            assert_eq!(output, expected);
            // Both states hold the same bytes, whatever the epochs were.
            assert!(s.rows().eq(fresh.rows()));
            assert!(s.out().eq(fresh.out()));
        }
    }
}

#[test]
fn ties_do_not_depend_on_arrival_order_and_stay_peers() {
    let (a, b) = ((Some(1), 5, 10), (Some(1), 5, 20));
    let mut first = state();
    step(&mut first, &[(a, 1)]);
    step(&mut first, &[(b, 1)]);
    let mut second = state();
    step(&mut second, &[(b, 1)]);
    step(&mut second, &[(a, 1)]);
    assert!(first.out().eq(second.out()));
    let mut both = state();
    let out = step(&mut both, &[(b, 1), (a, 1)]);
    let ranks: Vec<_> = out.iter().map(|(r, _)| (r[3], r[4])).collect();
    assert_eq!(ranks, [(Some(1), Some(1)), (Some(2), Some(1))]);
}

#[test]
fn rows_the_change_does_not_move_emit_nothing() {
    let mut s = state();
    step(
        &mut s,
        &[
            ((Some(1), 1, 1), 1),
            ((Some(1), 2, 1), 1),
            ((Some(2), 1, 1), 1),
        ],
    );
    // A last row leaves the rows before it, and the other partition, as they were.
    let out = step(&mut s, &[((Some(1), 3, 1), 1)]);
    let row = [1, 3, 1, 3, 3, 3].map(Some).to_vec();
    assert_eq!(out, [(row, 1)]);
}

#[test]
fn a_vanished_partition_retracts_its_rows_without_an_evaluation() {
    let mut s = state();
    step(&mut s, &[((None, 1, 1), 2)]);
    let delta = try_prepare(&s, &[((None, 1, 1), -2)], LateRetraction::Error).expect("prepares");
    let out = s
        .apply(&delta, |_| panic!("no rows to evaluate"))
        .expect("applies");
    assert_eq!(out.iter().map(|o| o.weight).collect::<Vec<_>>(), [-1, -1]);
    assert_eq!((s.rows().count(), s.out().count()), (0, 0));
}

#[test]
fn a_late_retraction_follows_the_policy() {
    let s = state();
    let late = [((Some(1), 1, 1), -1)];
    let dropped = try_prepare(&s, &late, LateRetraction::WarnDrop).expect("drops");
    assert!(dropped.is_empty());
    assert_eq!(dropped.late_retractions_dropped(), 1);
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        assert!(try_prepare(&s, &late, policy).is_err());
    }
}

#[test]
fn a_failed_evaluation_leaves_the_emitted_rows() {
    let mut s = state();
    step(&mut s, &[((Some(1), 1, 1), 1)]);
    let delta = try_prepare(&s, &[((Some(1), 2, 1), 1)], LateRetraction::Error).expect("prepares");
    assert!(s.apply(&delta, |_| Err(internal("no".to_owned()))).is_err());
    assert_eq!(s.out().count(), 1);
    let mut s = state();
    let delta = try_prepare(&s, &[((Some(1), 2, 1), 1)], LateRetraction::Error).expect("prepares");
    assert!(s.apply(&delta, |_| Ok(vec![(vec![1], 0)])).is_err());
}

#[test]
fn columns_must_match_the_partition_types_and_weights() {
    let s = state();
    let c = ints(vec![Some(1)]);
    let policy = LateRetraction::Error;
    assert!(s.prepare(&[], &[Arc::clone(&c)], &[1], policy).is_err());
    assert!(s.prepare(&[Arc::clone(&c)], &[c], &[1, 1], policy).is_err());
}
