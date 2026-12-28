// SPDX-License-Identifier: Apache-2.0
//! The theta join against a nested loop over the integrated inputs, over random epochs, for every comparison and
//! without one; the chunks; the rows that are not stored; the errors.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_types::parse_data_type;

use super::*;
use crate::error::internal;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::decode_rows;

type Row = (Option<i64>, i64);
type Rows = BTreeMap<Row, i64>;

const OPS: [BandOp; 4] = [BandOp::Lt, BandOp::LtEq, BandOp::Gt, BandOp::GtEq];

fn join(op: Option<BandOp>) -> ThetaJoin {
    let band = op.map(|op| Band {
        data_type: parse_data_type("bigint").expect("type"),
        op,
    });
    ThetaJoin::new(7, band.as_ref()).expect("a state")
}

struct Side {
    columns: Vec<ArrayRef>,
    weights: Vec<i64>,
    banded: bool,
}

impl Side {
    fn new(rows: &[(Row, i64)], banded: bool) -> Self {
        let a: Int64Array = rows.iter().map(|r| r.0.0).collect();
        let b: Int64Array = rows.iter().map(|r| Some(r.0.1)).collect();
        Self {
            columns: vec![Arc::new(a), Arc::new(b)],
            weights: rows.iter().map(|r| r.1).collect(),
            banded,
        }
    }

    fn batch(&self) -> OrderedBatch<'_> {
        OrderedBatch {
            key: &[],
            sort: &self.columns[..usize::from(self.banded)],
            columns: &self.columns,
            weights: &self.weights,
        }
    }
}

fn prepare(s: &ThetaJoin, left: &[(Row, i64)], right: &[(Row, i64)]) -> Result<ThetaDelta> {
    let banded = s.band.is_some();
    let (left, right) = (Side::new(left, banded), Side::new(right, banded));
    s.prepare(&left.batch(), &right.batch(), LateRetraction::Error)
}

fn decode(row: &[u8]) -> Row {
    let fields: Fields = ["a", "b"]
        .into_iter()
        .map(|n| Field::new(n, A::Int64, true))
        .collect();
    let columns = decode_rows(&fields, &[row]).expect("decodes");
    let value = |i: usize| {
        let c = columns[i].as_primitive::<Int64Type>();
        c.is_valid(0).then(|| c.value(0))
    };
    (value(0), value(1).expect("not null"))
}

fn add<K: Ord + Clone>(into: &mut BTreeMap<K, i64>, key: &K, weight: i64) {
    let stored = into.entry(key.clone()).or_insert(0);
    *stored += weight;
    if *stored == 0 {
        into.remove(key);
    }
}

fn random_delta(rng: &mut Lcg, input: &mut Rows) -> Vec<(Row, i64)> {
    (0..rng.index(6))
        .map(|_| {
            let live: Vec<Row> = input.keys().copied().collect();
            let change = if !live.is_empty() && rng.index(3) == 0 {
                (live[rng.index(live.len())], -1)
            } else {
                let a = (rng.next(6) > 0).then(|| i64::try_from(rng.next(7)).expect("small") - 3);
                ((a, i64::try_from(rng.next(2)).expect("small")), 1)
            };
            add(input, &change.0, change.1);
            change
        })
        .collect()
}

fn holds(op: Option<BandOp>, left: Row, right: Row) -> bool {
    let Some(op) = op else { return true };
    let (Some(a), Some(b)) = (left.0, right.0) else {
        return false;
    };
    match op {
        BandOp::Lt => a < b,
        BandOp::LtEq => a <= b,
        BandOp::Gt => a > b,
        BandOp::GtEq => a >= b,
    }
}

#[test]
fn accumulated_join_equals_the_join_over_the_integrated_inputs() {
    for (seed, op) in (1..).zip(OPS.into_iter().map(Some).chain([None])) {
        let mut rng = Lcg(seed);
        let mut state = join(op);
        let (mut left, mut right) = (Rows::new(), Rows::new());
        let mut output: BTreeMap<(Row, Row), i64> = BTreeMap::new();
        for epoch in 0..200 {
            let dl = random_delta(&mut rng, &mut left);
            let dr = random_delta(&mut rng, &mut right);
            let delta = prepare(&state, &dl, &dr).expect("prepares");
            state
                .apply(&delta, |rows| {
                    for r in rows {
                        add(
                            &mut output,
                            &(decode(&r.rows[0]), decode(&r.rows[1])),
                            r.weight,
                        );
                    }
                    Ok(())
                })
                .expect("applies");
            let mut expected = BTreeMap::new();
            for (l, lw) in &left {
                for (r, rw) in right.iter().filter(|(r, _)| holds(op, *l, **r)) {
                    expected.insert((*l, *r), lw * rw);
                }
            }
            assert_eq!(output, expected, "{op:?}, epoch {epoch}");
        }
    }
}

#[test]
fn a_null_in_the_band_is_not_stored_but_a_cross_join_keeps_it() {
    let rows = [((None, 1), 1), ((Some(1), 1), 1)];
    for (op, stored) in [(Some(BandOp::Lt), 1), (None, 2)] {
        let mut state = join(op);
        let delta = prepare(&state, &rows, &rows).expect("prepares");
        assert_eq!(delta.nulls_dropped(), 2 * (2 - stored));
        state.apply(&delta, |_| Ok(())).expect("applies");
        let stored = usize::try_from(stored).expect("small");
        assert_eq!(state.stored(), (stored, stored));
        let gone = rows.map(|(r, w)| (r, -w));
        let delta =
            prepare(&state, &gone, &gone).expect("a retraction of a dropped row is dropped");
        state.apply(&delta, |_| Ok(())).expect("applies");
        assert_eq!(state.stored(), (0, 0));
    }
}

#[test]
fn nan_is_above_every_value_and_the_zeros_are_equal() {
    let band = Band {
        data_type: parse_data_type("double").expect("type"),
        op: BandOp::Lt,
    };
    let mut state = ThetaJoin::new(1, Some(&band)).expect("a state");
    let left: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(vec![-0.0, 1.0, f64::NAN]))];
    let right: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(vec![0.0, f64::NAN]))];
    fn batch<'a>(c: &'a [ArrayRef], weights: &'a [i64]) -> OrderedBatch<'a> {
        OrderedBatch {
            key: &[],
            sort: c,
            columns: c,
            weights,
        }
    }
    let policy = LateRetraction::Error;
    let delta = state
        .prepare(&batch(&left, &[1; 3]), &batch(&right, &[1; 2]), policy)
        .expect("prepares");
    let mut pairs = 0;
    state
        .apply(&delta, |rows| {
            pairs += rows.len();
            Ok(())
        })
        .expect("applies");
    // -0.0 < NaN and 1.0 < NaN; not -0.0 < 0.0, nor NaN < NaN.
    assert_eq!(pairs, 2);
}

#[test]
fn the_output_comes_in_chunks_and_a_sink_error_ends_it() {
    let mut state = join(None);
    let side: Vec<(Row, i64)> = (0..100).map(|i| ((Some(i), 0), 1)).collect();
    let delta = prepare(&state, &side, &side).expect("prepares");
    let mut sizes = Vec::new();
    state
        .apply(&delta, |rows| {
            sizes.push(rows.len());
            Ok(())
        })
        .expect("applies");
    assert_eq!(sizes, [CHUNK_ROWS, 10_000 - CHUNK_ROWS]);
    let mut state = join(None);
    let mut calls = 0;
    let failed = state.apply(&delta, |_| {
        calls += 1;
        Err(internal("stop".to_owned()))
    });
    assert!(failed.is_err());
    assert_eq!(calls, 1);
}

#[test]
fn errors() {
    let mut state = join(None);
    let late = prepare(&state, &[((Some(1), 1), -1)], &[]);
    assert!(late.expect_err("late").to_string().contains("theta_left"));
    let big = [((Some(1), 1), i64::MAX)];
    let delta = prepare(&state, &big, &[((Some(1), 1), 2)]).expect("prepares");
    let error = state.apply(&delta, |_| Ok(())).expect_err("overflows");
    assert!(error.to_string().contains("WEIGHT_OVERFLOW"), "{error}");
    // A band's column is missing.
    let side = Side::new(&big, false);
    let banded = join(Some(BandOp::Lt));
    let wrong = banded.prepare(&side.batch(), &side.batch(), LateRetraction::Error);
    assert!(wrong.is_err());
}
