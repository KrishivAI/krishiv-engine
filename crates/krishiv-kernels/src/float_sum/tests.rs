// SPDX-License-Identifier: Apache-2.0
//! Tests of exact and compensated float sums.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test oracles use plain float arithmetic"
)]

use arrow_array::{Float64Array, Int64Array};
use krishiv_types::batch::Weights;
use proptest::prelude::*;

use super::{
    CompensatedSum, ExactSum, ExactSumParts, FloatAggregateClass, SumStrategy,
    float_aggregate_class, fold_grouped,
};

/// The correctly rounded sum of finite `xs`, by Shewchuk's exact partials and Python's `math.fsum`
/// final rounding: an oracle independent of the limb layout. `None` when an intermediate overflows.
fn fsum(xs: &[f64]) -> Option<f64> {
    let mut partials: Vec<f64> = Vec::new();
    for &x0 in xs {
        let mut x = x0;
        let mut i = 0;
        for j in 0..partials.len() {
            let mut y = partials[j];
            if x.abs() < y.abs() {
                std::mem::swap(&mut x, &mut y);
            }
            let hi = x + y;
            if !hi.is_finite() {
                return None;
            }
            let lo = y - (hi - x);
            if lo != 0.0 {
                partials[i] = lo;
                i += 1;
            }
            x = hi;
        }
        partials.truncate(i);
        partials.push(x);
    }
    let mut n = partials.len();
    if n == 0 {
        return Some(0.0);
    }
    n -= 1;
    let mut hi = partials[n];
    let mut lo = 0.0;
    while n > 0 {
        let x = hi;
        n -= 1;
        let y = partials[n];
        hi = x + y;
        let yr = hi - x;
        lo = y - yr;
        if lo != 0.0 {
            break;
        }
    }
    if n > 0 && ((lo < 0.0 && partials[n - 1] < 0.0) || (lo > 0.0 && partials[n - 1] > 0.0)) {
        let y = lo * 2.0;
        let x = hi + y;
        let yr = x - hi;
        if y == yr {
            hi = x;
        }
    }
    Some(hi)
}

fn exact(xs: &[(f64, i64)]) -> ExactSum {
    let mut s = ExactSum::new();
    for &(v, w) in xs {
        s.add(v, w).unwrap();
    }
    s
}

fn same(a: f64, b: f64) -> bool {
    a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
}

#[test]
fn cancellation_is_exact() {
    assert_eq!(exact(&[(1e300, 1), (1.0, 1), (-1e300, 1)]).value(), 1.0);
    assert_eq!(
        exact(&[(1e-300, 1), (1e300, 1), (-1e300, 1)]).value(),
        1e-300
    );
    assert_eq!(exact(&[(0.1, 1), (0.2, 1)]).value(), 0.1 + 0.2);
    assert_eq!(exact(&[(0.1, 10)]).value(), fsum(&[0.1; 10]).unwrap());
}

#[test]
fn the_parts_of_a_sum_have_one_form() {
    let parts = exact(&[(1.5, 1), (-4.0, 1)]).to_parts().unwrap();
    assert!(parts.negative);
    assert_eq!(parts.words.len(), 1);
    assert_eq!(ExactSum::from_parts(&parts).unwrap().value(), -2.5);
    // Rows that cancel leave the parts of the empty sum, but for the rows.
    let zero = exact(&[(1e300, 1), (0.1, 1), (1e300, -1), (0.1, -1)]);
    assert_eq!(
        zero.to_parts().unwrap(),
        ExactSum::new().to_parts().unwrap()
    );
    let refused = |change: &dyn Fn(&mut ExactSumParts)| {
        let mut other = parts.clone();
        change(&mut other);
        assert!(ExactSum::from_parts(&other).is_none(), "{other:?}");
    };
    refused(&|p| p.words.push(0));
    refused(&|p| p.words.insert(0, 0));
    refused(&|p| p.words.clear());
    refused(&|p| p.first = u8::MAX);
    refused(&|p| p.words = vec![1; 256]);
}

#[test]
fn zero_subnormal_and_extremes() {
    assert!(same(exact(&[]).value(), 0.0));
    assert!(same(exact(&[(-0.0, 3)]).value(), 0.0));
    assert!(same(exact(&[(5.0, 1), (5.0, -1)]).value(), 0.0));
    let tiny = f64::from_bits(1);
    assert_eq!(exact(&[(tiny, 7)]).value(), f64::from_bits(7));
    assert_eq!(
        exact(&[(f64::MIN_POSITIVE, 1), (-tiny, 1)]).value(),
        f64::MIN_POSITIVE - tiny
    );
    assert_eq!(exact(&[(f64::MAX, 1)]).value(), f64::MAX);
    assert_eq!(exact(&[(f64::MAX, 2)]).value(), f64::INFINITY);
    assert_eq!(exact(&[(-f64::MAX, 2)]).value(), f64::NEG_INFINITY);
    assert_eq!(exact(&[(f64::MAX, 2), (-f64::MAX, 1)]).value(), f64::MAX);
    assert_eq!(
        exact(&[(f64::MAX, i64::MAX), (f64::MAX, -i64::MAX), (-3.5, 1)]).value(),
        -3.5
    );
    assert_eq!(exact(&[(1.0, i64::MIN), (1.0, i64::MAX)]).value(), -1.0);
}

#[test]
fn specials_are_counted() {
    assert!(exact(&[(f64::NAN, 1), (1.0, 1)]).value().is_nan());
    assert_eq!(
        exact(&[(f64::NAN, 1), (f64::NAN, -1), (2.0, 1)]).value(),
        2.0
    );
    assert_eq!(
        exact(&[(f64::INFINITY, 2), (1.0, 1)]).value(),
        f64::INFINITY
    );
    assert!(
        exact(&[(f64::INFINITY, 1), (f64::NEG_INFINITY, 1)])
            .value()
            .is_nan()
    );
    assert_eq!(
        exact(&[
            (f64::INFINITY, 1),
            (f64::NEG_INFINITY, 1),
            (f64::NEG_INFINITY, -1)
        ])
        .value(),
        f64::INFINITY
    );
    assert_eq!(exact(&[(f64::INFINITY, -1)]).value(), f64::NEG_INFINITY);
}

#[test]
fn rows_and_avg() {
    let s = exact(&[(1.0, 2), (4.0, 1), (f64::NAN, 1), (f64::NAN, -1)]);
    assert_eq!(s.rows(), 3);
    assert_eq!(s.avg(), Some(2.0));
    assert_eq!(exact(&[(1.0, 1), (1.0, -1)]).avg(), None);
}

#[test]
fn columns_and_merge() {
    let values = Float64Array::from(vec![Some(1.5), None, Some(2.5), Some(-1.0)]);
    let mut a = ExactSum::new();
    a.add_column(&values, &Weights::Const(2)).unwrap();
    assert_eq!(a.value(), 6.0);
    assert_eq!(a.rows(), 6);
    let mut b = ExactSum::new();
    b.add_column(
        &values,
        &Weights::Column(Int64Array::from(vec![1, 9, -1, 3])),
    )
    .unwrap();
    assert_eq!(b.value(), -4.0);
    a.merge(&b).unwrap();
    assert_eq!(a.value(), 2.0);
    assert_eq!(a.rows(), 9);
    assert!(
        b.add_column(&values, &Weights::Column(Int64Array::from(vec![1])))
            .is_err()
    );
}

#[test]
fn compensated_sum() {
    let mut c = CompensatedSum::new();
    for v in [1e100, 1.0, -1e100] {
        c.add(v, 1).unwrap();
    }
    assert_eq!(c.value(), 1.0);
    let mut d = CompensatedSum::new();
    d.add(0.1, 3).unwrap();
    d.add(0.1, 1 << 40).unwrap();
    let want = exact(&[(0.1, 3), (0.1, 1 << 40)]).value();
    assert!((d.value() - want).abs() <= want * f64::EPSILON);
    assert_eq!(d.rows(), 3 + (1 << 40));
    assert!(d.add(1.0, 0).is_err());
    assert!(d.add(1.0, -1).is_err());
    let mut e = CompensatedSum::new();
    e.add_column(
        &Float64Array::from(vec![Some(1.0), None, Some(f64::INFINITY)]),
        &Weights::Const(1),
    )
    .unwrap();
    assert_eq!(e.value(), f64::INFINITY);
    assert!(
        e.add_column(
            &Float64Array::from(vec![1.0]),
            &Weights::Column(Int64Array::from(vec![1]))
        )
        .is_err()
    );
}

/// A running sum that overflows is ±Inf (or NaN once both signs overflow), as Spark's left-to-right sum, never the
/// `inf + -inf` of an overflowed compensation term.
#[test]
fn compensated_sum_overflow_is_infinite_as_in_spark() {
    let sum = |xs: &[(f64, i64)]| {
        let mut c = CompensatedSum::new();
        for &(v, w) in xs {
            c.add(v, w).unwrap();
        }
        c.value()
    };
    let spark = |xs: &[f64]| xs.iter().fold(0.0, |acc, v| acc + v);
    assert_eq!(sum(&[(1e308, 1), (1e308, 1)]), f64::INFINITY);
    assert_eq!(sum(&[(-1e308, 1), (-1e308, 1)]), f64::NEG_INFINITY);
    assert_eq!(sum(&[(1e300, 1 << 40)]), f64::INFINITY);
    assert_eq!(sum(&[(-1e300, (1 << 40) + 7)]), f64::NEG_INFINITY);
    assert_eq!(sum(&[(1e300, 1 << 40), (1.0, 1)]), f64::INFINITY);
    // Overflow, then finite terms of the other sign: stays infinite, as Spark's.
    let xs = [f64::MAX, f64::MAX, -f64::MAX];
    assert_eq!(sum(&xs.map(|v| (v, 1))), spark(&xs));
    assert!(sum(&[(f64::MAX, 1), (f64::MAX, 1), (f64::NEG_INFINITY, 1)]).is_nan());
    let ys = [f64::MAX, f64::MAX, -f64::MAX, -f64::MAX, -f64::MAX];
    assert_eq!(spark(&ys), f64::INFINITY);
    assert_eq!(
        sum(&[(f64::MAX, 1), (f64::MAX, 1), (-f64::MAX, 3)]),
        spark(&ys)
    );
}

const _: () = assert!(ExactSum::STATE_BYTES < 700);

#[test]
fn classes_and_strategy() {
    assert_eq!(
        float_aggregate_class("sum"),
        Some(FloatAggregateClass::Linear)
    );
    assert_eq!(
        float_aggregate_class("avg"),
        Some(FloatAggregateClass::Linear)
    );
    assert_eq!(
        float_aggregate_class("stddev_samp"),
        Some(FloatAggregateClass::NonLinear)
    );
    assert_eq!(
        float_aggregate_class("var_pop"),
        Some(FloatAggregateClass::NonLinear)
    );
    assert_eq!(
        float_aggregate_class("product"),
        Some(FloatAggregateClass::NonLinear)
    );
    assert_eq!(float_aggregate_class("count"), None);
    assert_eq!(SumStrategy::for_input(true), SumStrategy::Compensated);
    assert_eq!(SumStrategy::for_input(false), SumStrategy::Exact);
}

fn mixed_double() -> impl Strategy<Value = f64> {
    prop_oneof![
        any::<f64>().prop_filter("finite", |v| v.is_finite()),
        (-1e3..1e3_f64),
        prop_oneof![
            Just(1e300),
            Just(-1e300),
            Just(1e-300),
            Just(-1e-300),
            Just(f64::from_bits(1))
        ],
    ]
}

#[test]
fn fold_grouped_refuses_bad_shapes() {
    let values = Float64Array::from(vec![1.0, 2.0]);
    let mut states = vec![ExactSum::new(); 2];
    assert!(fold_grouped(&mut states, &[0], &values, &Weights::Const(1)).is_err());
    assert!(fold_grouped(&mut states, &[0, 2], &values, &Weights::Const(1)).is_err());
    let short = Weights::Column(Int64Array::from(vec![1]));
    assert!(fold_grouped(&mut states, &[0, 1], &values, &short).is_err());
}

proptest! {
    // No failure persistence: it needs the working directory (not under Miri).
    #![proptest_config(ProptestConfig {
        cases: if cfg!(miri) { 2 } else { 500 },
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// The grouped fold (cells for few groups, rows for many) equals adding each row to its group.
    #[test]
    fn fold_grouped_equals_row_adds(
        rows in prop::collection::vec((
            prop::option::weighted(0.9, prop_oneof![
                8 => mixed_double(),
                1 => Just(f64::NAN),
                1 => Just(f64::INFINITY),
            ]),
            prop_oneof![4 => Just(1_i64), 2 => Just(-1_i64), 1 => -5..5_i64],
            0..12_u32,
        ), 0..1_300),
        group_count in prop_oneof![1..9_u32, 9..13_u32],
        column in any::<bool>(),
    ) {
        let values = Float64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
        let groups: Vec<u32> = rows.iter().map(|r| r.2 % group_count).collect();
        let weights = if column {
            Weights::Column(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>()))
        } else {
            Weights::Const(-1)
        };
        let n = group_count as usize;
        let mut folded = vec![ExactSum::new(); n];
        fold_grouped(&mut folded, &groups, &values, &weights).unwrap();
        let mut want = vec![ExactSum::new(); n];
        for (i, r) in rows.iter().enumerate() {
            if let Some(v) = r.0 {
                want[groups[i] as usize].add(v, if column { r.1 } else { -1 }).unwrap();
            }
        }
        for (a, b) in folded.iter().zip(&want) {
            prop_assert!(same(a.value(), b.value()));
            prop_assert_eq!(a.rows(), b.rows());
        }
    }

    /// Without NULLs and with a constant weight of ±1 the fold takes its branch-free decode; special values
    /// in a block still go to their group, and blocks past the first start clean.
    #[test]
    fn fold_grouped_fast_path_equals_row_adds(
        rows in prop::collection::vec((
            prop_oneof![
                16 => mixed_double(),
                1 => Just(f64::NAN),
                1 => Just(f64::INFINITY),
                1 => Just(f64::NEG_INFINITY),
            ],
            0..8_u32,
        ), 0..1_300),
        group_count in 1..9_u32,
        retract in any::<bool>(),
    ) {
        let w = if retract { -1 } else { 1 };
        let values = Float64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
        let groups: Vec<u32> = rows.iter().map(|r| r.1 % group_count).collect();
        let n = group_count as usize;
        let mut folded = vec![ExactSum::new(); n];
        fold_grouped(&mut folded, &groups, &values, &Weights::Const(w)).unwrap();
        let mut want = vec![ExactSum::new(); n];
        for (r, g) in rows.iter().zip(&groups) {
            want[*g as usize].add(r.0, w).unwrap();
        }
        for (a, b) in folded.iter().zip(&want) {
            prop_assert!(same(a.value(), b.value()));
            prop_assert_eq!(a.rows(), b.rows());
        }
    }

    /// Two finite doubles: IEEE addition is correctly rounded, so the accumulator must equal it.
    #[test]
    fn two_terms_equal_ieee_add(a in mixed_double(), b in mixed_double()) {
        // Spark's SUM starts at `0.0 + x`, so an exact zero is `+0.0` (never `-0.0`).
        prop_assert!(same(exact(&[(a, 1), (b, 1)]).value(), (a + b) + 0.0));
    }

    /// The insert-only accumulator against the exact one: equal within the summation bound while the exact sum
    /// and every prefix stay finite; when Spark's left-to-right sum overflows, both are non-finite.
    #[test]
    fn compensated_is_within_the_bound_of_exact(
        xs in prop::collection::vec((mixed_double(), 1..5_i64), 0..40),
    ) {
        let mut c = CompensatedSum::new();
        for &(v, w) in &xs {
            c.add(v, w).unwrap();
        }
        let want = exact(&xs).value();
        let flat: Vec<f64> = xs.iter().flat_map(|&(v, w)| std::iter::repeat_n(v, usize::try_from(w).unwrap())).collect();
        let abs_sum: f64 = flat.iter().map(|v| v.abs()).sum();
        if abs_sum.is_finite() {
            let n = flat.len() as f64;
            let gamma = n * f64::EPSILON / (1.0 - n * f64::EPSILON);
            let bound = 2.0 * f64::EPSILON * want.abs() + gamma * abs_sum + f64::from_bits(1);
            prop_assert!((c.value() - want).abs() <= bound, "{xs:?}: {} vs {want}", c.value());
        } else {
            // A prefix may overflow: the result is then ±Inf, never NaN (every input is finite).
            prop_assert!(!c.value().is_nan(), "{xs:?}");
        }
    }

    /// Any multiset of finite doubles: equals the independent exact-partials oracle.
    #[test]
    fn a_sum_comes_back_from_its_parts(
        xs in prop::collection::vec((mixed_double(), -3_i64..4), 0..40),
        special in prop::option::of(prop::sample::select(vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY])),
    ) {
        let mut sum = exact(&xs);
        if let Some(special) = special {
            sum.add(special, 2).unwrap();
        }
        let parts = sum.to_parts().unwrap();
        let back = ExactSum::from_parts(&parts).expect("the parts of a sum");
        prop_assert!(same(back.value(), sum.value()));
        prop_assert_eq!(back.to_parts().unwrap(), parts);
        // Merged sums compare equal when their values do, whatever the order of the rows.
        let merged = |rows: &mut dyn Iterator<Item = &(f64, i64)>| {
            let mut all = ExactSum::new();
            for row in rows {
                all.merge(&exact(&[*row])).unwrap();
            }
            all
        };
        prop_assert_eq!(merged(&mut xs.iter()), merged(&mut xs.iter().rev()));
    }

    #[test]
    fn many_terms_equal_fsum(xs in prop::collection::vec(mixed_double(), 0..40)) {
        if let Some(want) = fsum(&xs) {
            let pairs: Vec<_> = xs.iter().map(|v| (*v, 1)).collect();
            prop_assert!(same(exact(&pairs).value(), want + 0.0), "{xs:?}");
        }
    }

    /// The acceptance test of P4-T049: a retraction-heavy stream (inserts and deletes, with NaN and
    /// infinities, ±1e300 / 1e-300 mixes) in random order and split over merged partials equals a
    /// fresh accumulator over the net multiset.
    #[test]
    fn incremental_equals_recompute(
        rows in prop::collection::vec((prop_oneof![
            8 => mixed_double(),
            1 => Just(f64::NAN),
            1 => Just(f64::INFINITY),
            1 => Just(f64::NEG_INFINITY),
        ], 1..4_i64), 0..60),
        deletes in prop::collection::vec(any::<bool>(), 60),
        split in 0..60_usize,
    ) {
        // The change stream: every row inserted with its weight; some later deleted in full.
        let mut stream: Vec<(f64, i64)> = rows.clone();
        let mut net: Vec<(f64, i64)> = Vec::new();
        for (i, &(v, w)) in rows.iter().enumerate() {
            if deletes[i] {
                stream.push((v, -w));
            } else {
                net.push((v, w));
            }
        }
        let cut = split.min(stream.len());
        let mut a = exact(&stream[..cut]);
        a.merge(&exact(&stream[cut..])).unwrap();
        let fresh = exact(&net);
        prop_assert!(same(a.value(), fresh.value()));
        prop_assert_eq!(a.rows(), fresh.rows());
        // And against the oracle when nothing special is left.
        if net.iter().all(|(v, _)| v.is_finite()) {
            let flat: Vec<f64> = net.iter().flat_map(|&(v, w)| std::iter::repeat_n(v, usize::try_from(w).unwrap())).collect();
            if let Some(want) = fsum(&flat) {
                prop_assert!(same(fresh.value(), want + 0.0));
            }
        }
    }
}
