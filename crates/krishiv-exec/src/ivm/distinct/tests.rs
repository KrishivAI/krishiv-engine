// SPDX-License-Identifier: Apache-2.0
//! `DistinctOp`'s state: state names, zero crossings (first appearance, last disappearance), NULL, `-0.0` and NaN
//! keys, a `(g, args)` key, representatives of collated keys (R1), check before emit under each
//! `krishiv.ivm.lateRetraction` value, weight overflow and an oracle (over several epochs of inserts and
//! retractions the accumulated output equals the distinct rows of the integrated input).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int32Array, StringArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_types::parse_data_type;

use super::*;
use crate::ivm::testing::Lcg;
use crate::rows::row_value::decode_rows;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn distinct() -> DistinctRows {
    DistinctRows::new(9, &[ty("double")]).expect("state")
}

fn try_prepare(
    s: &DistinctRows,
    rows: &[(Option<f64>, i64)],
    policy: LateRetraction,
) -> Result<PreparedDelta> {
    let x = doubles(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let w: Vec<i64> = rows.iter().map(|r| r.1).collect();
    s.prepare(&[x], &w, policy)
}

fn prepare(s: &DistinctRows, rows: &[(Option<f64>, i64)], policy: LateRetraction) -> PreparedDelta {
    try_prepare(s, rows, policy).expect("prepares")
}

/// An output row decoded to the bits of its double.
fn decode(row: &[u8]) -> Option<u64> {
    let fields = Fields::from(vec![Field::new("x", A::Float64, true)]);
    let columns = decode_rows(&fields, &[row]).expect("decodes");
    let a = columns[0].as_primitive::<Float64Type>();
    (!a.is_null(0)).then(|| a.value(0).to_bits())
}

fn apply(s: &mut DistinctRows, delta: &PreparedDelta) -> Vec<(Option<u64>, i64)> {
    s.apply(delta)
        .expect("applies")
        .into_iter()
        .map(|o| (decode(&o.row), o.weight))
        .collect()
}

fn step(s: &mut DistinctRows, rows: &[(Option<f64>, i64)]) -> Vec<(Option<u64>, i64)> {
    let d = prepare(s, rows, LateRetraction::Error);
    apply(s, &d)
}

fn bits(x: f64) -> Option<u64> {
    Some(x.to_bits())
}

#[test]
fn state_names() {
    let s = distinct();
    assert_eq!(
        (s.distinct_state_name(), s.rep_state_name()),
        ("distinct.k1", "distinct_rep.k1")
    );
    let collated =
        DistinctRows::new(9, &[ty("int"), ty("string collate utf8_lcase")]).expect("state");
    assert_eq!(
        (collated.distinct_state_name(), collated.rep_state_name()),
        ("distinct.k1.c1", "distinct_rep.k1.c1")
    );
}

#[test]
fn no_key_or_columns_that_do_not_match_are_refused() {
    assert_eq!(
        DistinctRows::new(9, &[])
            .err()
            .as_ref()
            .map(KrishivError::error_class),
        Some(ErrorClass::InternalError)
    );
    let s = distinct();
    let error = s
        .prepare(
            &[doubles(&[Some(1.0), Some(2.0)])],
            &[1],
            LateRetraction::Error,
        )
        .err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::InternalError)
    );
    assert!(s.prepare(&[], &[1], LateRetraction::Error).is_err());
}

#[test]
fn only_zero_crossings_are_emitted() {
    let mut s = distinct();
    assert_eq!(
        step(&mut s, &[(Some(1.0), 1), (Some(1.0), 1)]),
        [(bits(1.0), 1)]
    );
    assert_eq!(step(&mut s, &[(Some(1.0), 1)]), [], "a second copy");
    assert_eq!(step(&mut s, &[(Some(1.0), -2)]), [], "a copy is left");
    assert_eq!(s.rows().collect::<Vec<_>>().len(), 1);
    assert_eq!(
        step(&mut s, &[(Some(1.0), -1), (Some(2.0), 1)]),
        [(bits(1.0), -1), (bits(2.0), 1)]
    );
    assert_eq!(
        step(&mut s, &[(Some(2.0), 1), (Some(2.0), -1)]),
        [],
        "consolidates to nothing"
    );
    assert_eq!(step(&mut s, &[(Some(2.0), -1)]), [(bits(2.0), -1)]);
    assert_eq!(s.rows().count() + s.reps().count(), 0);
}

#[test]
fn null_is_a_value_and_floats_are_normalized() {
    let mut s = distinct();
    let nan = f64::from_bits(0x7ff0_0000_0000_0123);
    assert_eq!(
        step(
            &mut s,
            &[(None, 1), (Some(-0.0), 1), (Some(0.0), 1), (Some(nan), 1)]
        ),
        [
            (None, 1),
            (Some(0x0000_0000_0000_0000), 1),
            (Some(0x7ff8_0000_0000_0000), 1)
        ],
        "Spark 4.2.0 (pin3): DISTINCT over -0.0 and a NaN payload gives 0.0 and the canonical NaN"
    );
    assert_eq!(s.rows().count(), 3, "-0.0 and 0.0 are one row");
    assert_eq!(step(&mut s, &[(Some(0.0), -1)]), [], "-0.0 is still held");
    assert_eq!(
        step(&mut s, &[(Some(-0.0), -1), (None, -1)]),
        [(None, -1), (Some(0), -1)]
    );
}

#[test]
fn a_group_and_argument_key_crosses_zero_per_pair() {
    let mut s = DistinctRows::new(9, &[ty("int"), ty("double")]).expect("state");
    let fields = Fields::from(vec![
        Field::new("g", A::Int32, true),
        Field::new("x", A::Float64, true),
    ]);
    let mut step = |pairs: &[(i32, f64, i64)]| {
        let g: ArrayRef = Arc::new(Int32Array::from(
            pairs.iter().map(|p| p.0).collect::<Vec<_>>(),
        ));
        let x = doubles(&pairs.iter().map(|p| Some(p.1)).collect::<Vec<_>>());
        let w: Vec<i64> = pairs.iter().map(|p| p.2).collect();
        let d = s
            .prepare(&[g, x], &w, LateRetraction::Error)
            .expect("prepares");
        s.apply(&d)
            .expect("applies")
            .into_iter()
            .map(|o| {
                let c = decode_rows(&fields, &[&o.row]).expect("decodes");
                (
                    c[0].as_primitive::<Int32Type>().value(0),
                    c[1].as_primitive::<Float64Type>().value(0),
                    o.weight,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        step(&[(1, 5.0, 1), (2, 5.0, 1), (1, 5.0, 1)]),
        [(1, 5.0, 1), (2, 5.0, 1)]
    );
    assert_eq!(step(&[(1, 5.0, -1), (1, 6.0, 1)]), [(1, 6.0, 1)]);
    assert_eq!(
        step(&[(1, 5.0, -1), (2, 5.0, -1)]),
        [(1, 5.0, -1), (2, 5.0, -1)]
    );
}

#[test]
fn a_collated_key_keeps_its_representative_until_that_variant_is_gone() {
    let mut s = DistinctRows::new(9, &[ty("string collate utf8_lcase")]).expect("state");
    let fields = Fields::from(vec![Field::new("s", A::Utf8, true)]);
    let mut step = |values: &[&str], weights: &[i64]| {
        let c: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        let d = s
            .prepare(&[c], weights, LateRetraction::Error)
            .expect("prepares");
        s.apply(&d)
            .expect("applies")
            .into_iter()
            .map(|o| {
                let c = decode_rows(&fields, &[&o.row]).expect("decodes");
                (c[0].as_string::<i32>().value(0).to_owned(), o.weight)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(step(&["b"], &[1]), [("b".to_owned(), 1)]);
    assert_eq!(
        step(&["B"], &[1]),
        [],
        "a variant sorting first changes nothing"
    );
    assert_eq!(
        step(&["B"], &[-1]),
        [],
        "deleting the smaller variant changes nothing"
    );
    assert_eq!(
        step(&["B", "b"], &[1, -1]),
        [("b".to_owned(), -1), ("B".to_owned(), 1)]
    );
    assert_eq!(step(&["B"], &[-1]), [("B".to_owned(), -1)]);
    assert_eq!(s.rows().count() + s.reps().count(), 0);
}

#[test]
fn late_retractions_follow_the_policy() {
    for policy in [LateRetraction::Error, LateRetraction::FullRefresh] {
        let mut s = distinct();
        let d = prepare(&s, &[(Some(1.0), 1)], policy);
        apply(&mut s, &d);
        let error = try_prepare(&s, &[(Some(1.0), -2), (Some(2.0), -1)], policy).err();
        assert_eq!(
            error.as_ref().map(KrishivError::error_class),
            Some(ErrorClass::KrishivIvmLateRetraction),
            "{policy:?}"
        );
        assert_eq!((s.rows().count(), s.reps().count()), (1, 1));
    }
    let mut s = distinct();
    let d = prepare(&s, &[(Some(1.0), 1)], LateRetraction::WarnDrop);
    apply(&mut s, &d);
    let d = prepare(
        &s,
        &[(Some(1.0), -3), (Some(2.0), -1)],
        LateRetraction::WarnDrop,
    );
    assert_eq!(
        d.late_retractions_dropped(),
        3,
        "excess 2 plus the row never held"
    );
    assert_eq!(apply(&mut s, &d), [(bits(1.0), -1)]);
    assert_eq!(s.rows().count() + s.reps().count(), 0);
}

#[test]
fn weight_overflow_is_its_class() {
    let mut s = distinct();
    let d = prepare(&s, &[(Some(1.0), i64::MAX)], LateRetraction::Error);
    assert_eq!(apply(&mut s, &d), [(bits(1.0), 1)]);
    let error = try_prepare(&s, &[(Some(1.0), 1)], LateRetraction::Error).err();
    assert_eq!(
        error.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::KrishivIvmWeightOverflow)
    );
}

const VALUES: [Option<f64>; 6] = [
    None,
    Some(-0.0),
    Some(0.0),
    Some(1.5),
    Some(f64::NAN),
    Some(-1e16),
];

#[test]
fn oracle_matches_the_distinct_rows_of_the_integrated_input() {
    for seed in 1..=20 {
        let mut s = distinct();
        let mut g = Lcg(seed);
        let mut input: BTreeMap<usize, i64> = BTreeMap::new();
        let mut sink: BTreeMap<Option<u64>, i64> = BTreeMap::new();
        for epoch in 0..6 {
            let mut rows = Vec::new();
            for _ in 0..g.next(8) + 1 {
                let i = g.index(VALUES.len());
                let held = input.get(&i).copied().unwrap_or(0);
                let w = if held > 0 && g.next(2) == 0 { -1 } else { 1 };
                *input.entry(i).or_insert(0) += w;
                rows.push((VALUES[i], w));
            }
            input.retain(|_, w| *w != 0);
            let d = prepare(&s, &rows, LateRetraction::Error);
            for (row, w) in apply(&mut s, &d) {
                *sink.entry(row).or_insert(0) += w;
            }
            sink.retain(|_, w| *w != 0);
            // The batch answer: a fresh state given the whole integrated input at once.
            let mut batch = distinct();
            let all: Vec<_> = input.iter().map(|(&i, &w)| (VALUES[i], w)).collect();
            let d = prepare(&batch, &all, LateRetraction::Error);
            let expected: BTreeMap<Option<u64>, i64> = apply(&mut batch, &d).into_iter().collect();
            assert_eq!(sink, expected, "seed {seed} epoch {epoch}");
            assert!(sink.values().all(|w| *w == 1), "seed {seed} epoch {epoch}");
            // And without the state code: the held values, normalized the way Spark's DISTINCT does.
            let held: std::collections::BTreeSet<Option<u64>> = input
                .keys()
                .map(|&i| {
                    VALUES[i].map(|x| {
                        if x.is_nan() {
                            f64::NAN.to_bits()
                        } else if x == 0.0 {
                            0
                        } else {
                            x.to_bits()
                        }
                    })
                })
                .collect();
            assert_eq!(
                sink.keys()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>(),
                held,
                "seed {seed} epoch {epoch}"
            );
        }
    }
}
