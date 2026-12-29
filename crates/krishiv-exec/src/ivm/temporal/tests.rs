// SPDX-License-Identifier: Apache-2.0
//! `TemporalFilterOp`'s state: state names, activation and expiry at the exact bound, open, NULL and empty bounds,
//! extreme times, retractions before, during and after a row's visible time, check before emit under each
//! `krishiv.ivm.lateRetraction` value, time going back, and an oracle (after every refresh the accumulated output
//! equals the visible rows of the integrated input).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Int32Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::*;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::decode_rows;

/// A row's id, its two bounds and its weight. As in the operator, the bounds are a function of the row, so the
/// state row holds all three.
type Row = (i32, Option<i64>, Option<i64>, i64);

const OPEN: i64 = i64::MAX;

fn try_prepare(
    s: &TemporalRows,
    time: i64,
    rows: &[Row],
    policy: LateRetraction,
) -> Result<TemporalDelta> {
    let id: ArrayRef = Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0)));
    let from: Int64Array = rows.iter().map(|r| r.1).collect();
    let until: Int64Array = rows.iter().map(|r| r.2).collect();
    let weights: Vec<i64> = rows.iter().map(|r| r.3).collect();
    let columns = [id, Arc::new(from.clone()), Arc::new(until.clone())];
    s.prepare(time, Some(&from), Some(&until), &columns, &weights, policy)
}

fn id(row: &[u8]) -> i32 {
    let fields = Fields::from(vec![
        Field::new("id", A::Int32, true),
        Field::new("from", A::Int64, true),
        Field::new("until", A::Int64, true),
    ]);
    decode_rows(&fields, &[row]).expect("decodes")[0]
        .as_primitive::<Int32Type>()
        .value(0)
}

fn step(s: &mut TemporalRows, time: i64, rows: &[Row]) -> Vec<(i32, i64)> {
    let delta = try_prepare(s, time, rows, LateRetraction::Error).expect("prepares");
    assert_eq!(delta.time(), time);
    let output = s.apply(&delta).expect("applies");
    assert_eq!(s.last_time(), Some(time));
    output.iter().map(|o| (id(&o.row), o.weight)).collect()
}

fn sizes(s: &TemporalRows) -> (usize, usize) {
    (s.pending().count(), s.live().count())
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

#[test]
fn state_names() {
    let s = TemporalRows::new(3);
    assert_eq!(
        (s.pending_state_name(), s.live_state_name(), s.last_time()),
        ("temporal_pending.t1", "temporal_live.t1", None)
    );
}

#[test]
fn encoded_times_sort_as_the_times_do() {
    let times = [i64::MIN, -256, -1, 0, 1, 255, 256, i64::MAX];
    assert!(times.windows(2).all(|w| enc(w[0]) < enc(w[1])));
}

#[test]
fn a_row_appears_at_from_and_disappears_at_until() {
    let mut s = TemporalRows::new(3);
    assert_eq!(step(&mut s, 9, &[(1, Some(10), Some(20), 2)]), []);
    assert_eq!(sizes(&s), (1, 0));
    assert_eq!(step(&mut s, 10, &[]), [(1, 2)]);
    assert_eq!(sizes(&s), (0, 1));
    assert_eq!(step(&mut s, 19, &[]), []);
    assert_eq!(step(&mut s, 20, &[]), [(1, -2)]);
    assert_eq!(sizes(&s), (0, 0));
}

#[test]
fn a_row_whose_whole_interval_falls_between_two_refreshes_is_never_emitted() {
    let mut s = TemporalRows::new(3);
    assert_eq!(step(&mut s, 0, &[(1, Some(10), Some(20), 1)]), []);
    assert_eq!(step(&mut s, 20, &[]), []);
    assert_eq!(sizes(&s), (0, 0));
}

#[test]
fn a_visible_row_that_never_expires_is_not_stored() {
    let mut s = TemporalRows::new(3);
    step(&mut s, 0, &[]);
    assert_eq!(step(&mut s, 5, &[(1, Some(0), Some(OPEN), 1)]), [(1, 1)]);
    assert_eq!(step(&mut s, 5, &[(2, Some(6), Some(OPEN), 1)]), []);
    assert_eq!(sizes(&s), (1, 0));
    assert_eq!(step(&mut s, 6, &[]), [(2, 1)]);
    assert_eq!(sizes(&s), (0, 0));
    assert_eq!(step(&mut s, 7, &[(2, Some(6), Some(OPEN), -1)]), [(2, -1)]);
}

#[test]
fn a_missing_bound_column_is_an_open_side() {
    let mut s = TemporalRows::new(3);
    let id: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let rows = [id];
    let until = Int64Array::from(vec![10]);
    let expiring = s
        .prepare(5, None, Some(&until), &rows, &[1], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(s.apply(&expiring).expect("applies").len(), 1);
    assert_eq!(sizes(&s), (0, 1));
    let plain = s
        .prepare(5, None, None, &rows, &[1], LateRetraction::Error)
        .expect("prepares");
    assert_eq!(s.apply(&plain).expect("applies").len(), 1);
    assert_eq!(sizes(&s), (0, 1));
}

#[test]
fn null_and_empty_intervals_are_never_visible() {
    let mut s = TemporalRows::new(3);
    let rows = [
        (1, None, Some(OPEN), 1),
        (2, Some(0), None, 1),
        (3, Some(30), Some(30), 1),
        (4, Some(40), Some(30), 1),
    ];
    assert_eq!(step(&mut s, 5, &rows), []);
    assert_eq!(sizes(&s), (0, 0));
}

#[test]
fn extreme_times() {
    let mut s = TemporalRows::new(3);
    let rows = [
        (1, Some(i64::MIN), Some(i64::MIN + 1), 1),
        (2, Some(i64::MAX), Some(OPEN), 1),
        (3, Some(i64::MAX - 1), Some(OPEN), 1),
    ];
    assert_eq!(step(&mut s, i64::MIN, &rows), [(1, 1)]);
    assert_eq!(step(&mut s, i64::MAX, &[]), [(1, -1), (3, 1), (2, 1)]);
    assert_eq!(sizes(&s), (0, 0));
}

#[test]
fn retractions_find_the_row_wherever_it_is() {
    let row = |w| (1, Some(10), Some(20), w);
    // Pending.
    let mut s = TemporalRows::new(3);
    step(&mut s, 0, &[row(2)]);
    assert_eq!(step(&mut s, 5, &[row(-1)]), []);
    assert_eq!(step(&mut s, 10, &[]), [(1, 1)]);
    // Live.
    assert_eq!(step(&mut s, 15, &[row(-1)]), [(1, -1)]);
    assert_eq!(step(&mut s, 20, &[]), []);
    // In the refresh in which it appears, and in the one in which it expires.
    let mut s = TemporalRows::new(3);
    step(&mut s, 0, &[row(1)]);
    assert_eq!(step(&mut s, 12, &[row(-1)]), []);
    assert_eq!(step(&mut s, 13, &[row(1)]), [(1, 1)]);
    assert_eq!(step(&mut s, 25, &[row(-1)]), [(1, -1)]);
    // After it expired: the source still holds the row, so this is not a late retraction.
    assert_eq!(step(&mut s, 26, &[row(-1)]), []);
}

#[test]
fn late_retractions_follow_the_policy_and_leave_the_state_alone() {
    let mut s = TemporalRows::new(3);
    step(
        &mut s,
        10,
        &[(1, Some(0), Some(20), 1), (2, Some(15), Some(20), 1)],
    );
    for late in [(1, Some(0), Some(20), -3), (2, Some(15), Some(20), -3)] {
        for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
            let e = try_prepare(&s, 11, &[late], policy).expect_err("late");
            assert_eq!(class(&e), ErrorClass::KrishivIvmLateRetraction);
        }
        let d = try_prepare(&s, 11, &[late], LateRetraction::WarnDrop).expect("clamped");
        assert_eq!(d.late_retractions_dropped(), 2);
    }
    assert_eq!((sizes(&s), s.last_time()), ((1, 1), Some(10)));
}

#[test]
fn weights_past_the_range_are_an_overflow() {
    let mut s = TemporalRows::new(3);
    let row = |w| (1, Some(0), Some(20), w);
    step(&mut s, 10, &[row(i64::MAX)]);
    let e = try_prepare(&s, 11, &[row(1)], LateRetraction::Error).expect_err("overflow");
    assert_eq!(class(&e), ErrorClass::KrishivIvmWeightOverflow);
    assert_eq!(step(&mut s, 20, &[]), [(1, -i64::MAX)]);
}

#[test]
fn time_going_back_wrong_lengths_and_a_stale_change_are_internal_errors() {
    let mut s = TemporalRows::new(3);
    step(&mut s, 10, &[]);
    let e = try_prepare(&s, 9, &[], LateRetraction::Error).expect_err("back");
    assert_eq!(class(&e), ErrorClass::InternalError);
    let short = Int64Array::from(vec![1]);
    let e = s
        .prepare(10, Some(&short), None, &[], &[1, 1], LateRetraction::Error)
        .expect_err("lengths");
    assert_eq!(class(&e), ErrorClass::InternalError);
    let stale = try_prepare(&s, 11, &[], LateRetraction::Error).expect("prepares");
    step(&mut s, 12, &[]);
    assert_eq!(
        class(&s.apply(&stale).expect_err("stale")),
        ErrorClass::InternalError
    );
}

/// Over random inserts, retractions and time steps, the accumulated output is the visible part of the input.
#[test]
fn oracle() {
    for seed in 0..40 {
        let mut rng = Lcg(seed);
        let mut s = TemporalRows::new(3);
        let mut input: BTreeMap<i32, i64> = BTreeMap::new();
        let mut output: BTreeMap<i32, i64> = BTreeMap::new();
        // The bounds of an id: some open, some NULL, some empty.
        let bounds = |id: i32| {
            let k = i64::from(id);
            let from = (k % 7 != 0).then_some(if k % 5 == 0 { i64::MIN } else { k * 13 % 60 });
            let until = (k % 11 != 0).then_some(if k % 3 == 0 { OPEN } else { k * 29 % 80 });
            (from, until)
        };
        let mut time = 0;
        for _ in 0..30 {
            time += i64::try_from(rng.index(6)).expect("small");
            let mut rows = Vec::new();
            for _ in 0..rng.index(8) {
                let id = i32::try_from(rng.index(50)).expect("small");
                let held = input.entry(id).or_default();
                let weight = if *held > 0 && rng.index(2) == 0 {
                    -1
                } else {
                    1
                };
                *held += weight;
                let (from, until) = bounds(id);
                rows.push((id, from, until, weight));
            }
            for (id, weight) in step(&mut s, time, &rows) {
                *output.entry(id).or_default() += weight;
            }
            output.retain(|_, w| *w != 0);
            let visible: BTreeMap<i32, i64> = input
                .iter()
                .filter(|&(&id, &w)| {
                    let (from, until) = bounds(id);
                    w != 0 && from.is_some_and(|f| f <= time) && until.is_some_and(|u| time < u)
                })
                .map(|(&id, &w)| (id, w))
                .collect();
            assert_eq!(output, visible, "seed {seed} at {time}");
        }
    }
}
