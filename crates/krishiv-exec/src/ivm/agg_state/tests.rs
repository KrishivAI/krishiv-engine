// SPDX-License-Identifier: Apache-2.0
//! The invertible aggregate state against Spark 4.2.0 (`tests/fixtures/spark-4.2.0/ivm-sum-order.json`, from
//! `tests/scripts/gen_ivm_sum_order.py`), retraction back into range, and the encoded form.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Float64Type};
use arrow_array::{
    ArrayRef, Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array,
    IntervalYearMonthArray,
};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::{
    AGG_STATE_V1, AGG_STATE_V2, AGG_STATE_V3, AggState, AggStateError, GroupState, IvmAggSpec,
    double, emit_array,
};
use crate::aggregate::{AggregateExpr, AggregateFunction as F, plain};

const FIXTURE: &str = include_str!("../../../../../tests/fixtures/spark-4.2.0/ivm-sum-order.json");

const M: i128 = i64::MAX as i128;
/// 38 nines: `decimal(38,0)`'s largest value.
const D: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
const ARITHMETIC_OVERFLOW: &str = "ARITHMETIC_OVERFLOW";
const OUT_OF_RANGE: &str = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION";

const DEC38: DataType = DataType::Decimal128(38, 0);

#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn spec(function: F, arg: DataType, ansi: bool) -> IvmAggSpec {
    IvmAggSpec::new(&AggregateExpr::new(function, 0, arg, "a"), ansi).expect("an incremental call")
}

/// `n` calls whose state is integers only.
fn integers(n: usize) -> Vec<IvmAggSpec> {
    vec![spec(F::Sum, DataType::Int64, true); n]
}

#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn state(rows: &[i128]) -> AggState {
    let mut s = AggState::default();
    for &x in rows {
        s.apply(Some(x), 1).expect("in range");
    }
    s
}

/// What a call gives: a value as Spark's `CAST(.. AS STRING)` (NULL is `None`) or an error class.
#[derive(Debug, PartialEq)]
enum Outcome {
    Value(Option<String>),
    Error(String),
}

/// The `double` an integral AVG emits as its bits.
#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn bits(v: i128) -> f64 {
    f64::from_bits(u64::try_from(v).expect("the bits of a double"))
}

/// A `double` is written with an exponent, as Spark writes every value of the fixture (all are above `1e7`).
fn outcome(spec: &IvmAggSpec, s: &AggState) -> Outcome {
    match s.emit(spec) {
        Ok(v) => Outcome::Value(v.map(|v| match spec.result_type() {
            DataType::Decimal128(_, scale) | DataType::Decimal64(_, scale) => plain(v, *scale),
            DataType::Float64 => format!("{:E}", bits(v)),
            _ => v.to_string(),
        })),
        Err(e) => Outcome::Error(e.error_class().name().to_owned()),
    }
}

#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn spark(result: &Value) -> Outcome {
    match result.get("error") {
        Some(e) => Outcome::Error(e.as_str().expect("an error class").to_owned()),
        None => Outcome::Value(result["value"].as_str().map(str::to_owned)),
    }
}

/// One fixture case: its rows (all partitions, in order) and, when the range guard counts it, the case that
/// holds the same rows in the prefix-safe order (every running sum in range), whose Spark answer the exact sum
/// must give.
struct Case {
    section: &'static str,
    name: &'static str,
    arg: DataType,
    rows: Vec<i128>,
    safe: Option<&'static str>,
}

fn case(
    section: &'static str,
    name: &'static str,
    arg: &DataType,
    rows: &[i128],
    safe: Option<&'static str>,
) -> Case {
    Case {
        section,
        name,
        arg: arg.clone(),
        rows: rows.to_vec(),
        safe,
    }
}

fn zeros(rows: &[i128]) -> Vec<i128> {
    let mut v = rows.to_vec();
    v.resize(rows.len() + 20_000, 0);
    v
}

/// The generator's cases (`gen_ivm_sum_order.py`), partitions flattened.
fn cases() -> Vec<Case> {
    use DataType::{Int32, Int64};
    let (o, p) = ("ordered", "partitioned");
    let back = Some("long_back_then_overflow");
    let dback = Some("dec38_back_then_overflow");
    let zsafe = Some("dec38z_1p[D,-D,D,0..]");
    vec![
        case(o, "long_overflow_then_back", &Int64, &[M, 1, -1], back),
        case(o, "long_back_then_overflow", &Int64, &[M, -1, 1], None),
        case(o, "long_ends_overflowed", &Int64, &[M, 1], None),
        case(
            o,
            "int_overflow_then_back",
            &Int32,
            &[2_147_483_647, 1, -1],
            None,
        ),
        case(o, "dec38_overflow_then_back", &DEC38, &[D, 1, -1], dback),
        case(o, "dec38_back_then_overflow", &DEC38, &[D, -1, 1], None),
        case(
            o,
            "dec38_two_part_overflow_then_back",
            &DEC38,
            &[D, D, -D],
            None,
        ),
        case(o, "dec38_ends_overflowed", &DEC38, &[D, 1], None),
        case(p, "long_p[M,1][-1]", &Int64, &[M, 1, -1], back),
        case(p, "long_p[M][1,-1]", &Int64, &[M, 1, -1], back),
        case(p, "long_p[M][1][-1]", &Int64, &[M, 1, -1], back),
        case(p, "long_p[M,-1][1]", &Int64, &[M, -1, 1], None),
        case(p, "dec38_p[D,1][-1]", &DEC38, &[D, 1, -1], dback),
        case(p, "dec38_p[D][1,-1]", &DEC38, &[D, 1, -1], dback),
        case(p, "dec38_p[D][1][-1]", &DEC38, &[D, 1, -1], dback),
        case(p, "dec38_p[D,D][-D]", &DEC38, &[D, D, -D], None),
        case(p, "dec38_p[D][D][-D]", &DEC38, &[D, D, -D], None),
        case(p, "dec38_p[D][1]", &DEC38, &[D, 1], None),
        case(
            p,
            "dec38z_1p[D,D,-D,0..]",
            &DEC38,
            &zeros(&[D, D, -D]),
            zsafe,
        ),
        case(
            p,
            "dec38z_1p[D,-D,D,0..]",
            &DEC38,
            &zeros(&[D, -D, D]),
            None,
        ),
        case(
            p,
            "dec38z_p[D,D][-D,0..]",
            &DEC38,
            &zeros(&[D, D, -D]),
            zsafe,
        ),
        case(
            p,
            "dec38z_p[D][D][-D,0..]",
            &DEC38,
            &zeros(&[D, D, -D]),
            zsafe,
        ),
        case(p, "dec38z_1p[D,D,0..]", &DEC38, &zeros(&[D, D]), None),
        case(
            "avg_double",
            "long_[2^53,1,1]",
            &Int64,
            &[1 << 53, 1, 1],
            None,
        ),
        case(
            "avg_double",
            "long_[1,1,2^53]",
            &Int64,
            &[1, 1, 1 << 53],
            None,
        ),
    ]
}

#[expect(
    clippy::panic,
    reason = "a test helper: an unknown fixture function fails the test"
)]
fn function(name: &str) -> F {
    match name {
        "sum(x)" => F::Sum,
        "try_sum(x)" => F::TrySum,
        "avg(x)" => F::Avg,
        "try_avg(x)" => F::TryAvg,
        other => panic!("fixture function {other}"),
    }
}

/// Every fixture result: equal to Spark's where no partial sum leaves the range; where one does (the range
/// guard), equal to Spark's answer for the prefix-safe order, or the exact sum when the fixture has no such
/// order; an integral AVG past 2^53 is the mean of the exact sum. A decimal sum past its type is the one-partition error (`ARITHMETIC_OVERFLOW`); a merged partitioned
/// run gives `NUMERIC_VALUE_OUT_OF_RANGE` there.
#[test]
fn spark_4_2_0_sum_order_fixture() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("fixture JSON");
    assert_eq!(fixture["spark"], "4.2.0");
    let sections = &fixture["sections"];
    let mut checked = 0;
    let mut guarded = 0;
    let mut pinned_guarded = 0;
    let mut guarded_means = 0;
    for c in cases() {
        for ansi in [false, true] {
            let mode = format!("ansi={ansi}");
            let results = sections[c.section][&mode][c.name]
                .as_object()
                .unwrap_or_else(|| panic!("{} {mode} {} in the fixture", c.section, c.name));
            for (name, result) in results {
                let f = function(name);
                let integral = matches!(c.arg, DataType::Int32 | DataType::Int64);
                let mean = integral && matches!(f, F::Avg | F::TryAvg);
                let s = spec(f.clone(), c.arg.clone(), ansi);
                let st = state(&c.rows);
                let ours = outcome(&s, &st);
                let at = format!("{} {mode} {} {name}", c.section, c.name);
                if st.range_guard_hit(&s) {
                    guarded += 1;
                    match c.safe {
                        // Spark's double sum depends on the order past 2^53: 2^53 + 1 + 1 loses both ones, and
                        // 1 + 1 + 2^53 is exact. The exact sum gives the second for both.
                        _ if mean => {
                            let pin = match c.name {
                                "long_[2^53,1,1]" => "long_[1,1,2^53]",
                                name => name,
                            };
                            assert_eq!(ours, spark(&sections[c.section][&mode][pin][name]), "{at}");
                            guarded_means += 1;
                        }
                        Some(safe) => {
                            assert_eq!(
                                ours,
                                spark(
                                    ["ordered", "partitioned"]
                                        .iter()
                                        .map(|sec| &sections[sec][&mode][safe][name])
                                        .find(|r| !r.is_null())
                                        .unwrap_or_else(|| panic!("{safe} in the fixture"))
                                ),
                                "{at}"
                            );
                        }
                        None if matches!(f, F::Sum | F::TrySum) => {
                            assert_eq!(
                                ours,
                                Outcome::Value(Some(plain(st.sum.as_i128(), 0))),
                                "{at}"
                            );
                            // Where Spark's own pin for this order is a non-NULL value, it is that value
                            // too (a NULL or an error there is the partial-sum overflow the guard counts).
                            if let want @ Outcome::Value(Some(_)) = spark(result) {
                                assert_eq!(ours, want, "{at}: Spark's pin");
                                pinned_guarded += 1;
                            }
                        }
                        // The exact sum fits, so AVG can only fail on its mean.
                        None => assert!(
                            matches!(&ours, Outcome::Value(_))
                                || ours == Outcome::Error(OUT_OF_RANGE.to_owned()),
                            "{at}: {ours:?}"
                        ),
                    }
                } else {
                    let want = spark(result);
                    match (&ours, &want) {
                        (Outcome::Error(a), Outcome::Error(b))
                            if c.section == "partitioned" && c.arg == DEC38 =>
                        {
                            for class in [a, b] {
                                assert!(
                                    [ARITHMETIC_OVERFLOW, OUT_OF_RANGE].contains(&class.as_str()),
                                    "{at}: {class}"
                                );
                            }
                        }
                        _ => assert_eq!(ours, want, "{at}"),
                    }
                }
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 200, "every applicable fixture result is checked");
    assert!(guarded > 0);
    assert_eq!(guarded_means, 36, "every mean but the int one is past 2^53");
    assert!(
        pinned_guarded > 0,
        "a guarded case without a safe twin is checked against its own pin"
    );
}

#[test]
fn range_guard_counts_only_order_dependent_groups() {
    let rows = [M, 1, -1];
    // ANSI-off bigint `sum` wraps in every order: nothing to count.
    assert!(!state(&rows).range_guard_hit(&spec(F::Sum, DataType::Int64, false)));
    assert!(state(&rows).range_guard_hit(&spec(F::Sum, DataType::Int64, true)));
    assert!(state(&rows).range_guard_hit(&spec(F::TrySum, DataType::Int64, false)));
    // The guard reads the multiset (pos, neg), not the order: [M, -1, 1] counts as [M, 1, -1] does. Parts in
    // range, or a sum past the range at the end: not a guard group.
    assert!(state(&[M, -1, 1]).range_guard_hit(&spec(F::TrySum, DataType::Int64, false)));
    assert!(!state(&[M, -1]).range_guard_hit(&spec(F::TrySum, DataType::Int64, false)));
    assert!(!state(&[M, 1]).range_guard_hit(&spec(F::TrySum, DataType::Int64, false)));
    assert!(!state(&rows).range_guard_hit(&spec(F::Count, DataType::Int64, true)));
}

#[test]
fn retracting_the_only_value_is_null_again() {
    let sum = spec(F::Sum, DataType::Int64, true);
    let count = spec(F::Count, DataType::Int64, true);
    let mut g = GroupState::new(&integers(2));
    g.apply(&[Some(1), Some(0)], 1).unwrap();
    g.apply(&[None, None], 1).unwrap();
    g.apply(&[Some(1), Some(0)], -1).unwrap();
    assert_eq!(g.rows(), 1, "the NULL row keeps the group");
    assert_eq!(g.calls()[0].emit(&sum).unwrap(), None);
    assert_eq!(g.calls()[1].emit(&count).unwrap(), Some(0));
}

#[test]
fn an_overflow_then_its_retraction_gives_the_batch_answer() {
    for (f, ansi, before) in [
        (F::Sum, true, Outcome::Error(ARITHMETIC_OVERFLOW.to_owned())),
        (F::Sum, false, Outcome::Value(Some(i64::MIN.to_string()))),
        (F::TrySum, true, Outcome::Value(None)),
        (F::TrySum, false, Outcome::Value(None)),
    ] {
        let s = spec(f.clone(), DataType::Int64, ansi);
        let mut st = state(&[M, 1]);
        assert_eq!(outcome(&s, &st), before, "{f:?} ansi={ansi}");
        st.apply(Some(1), -1).unwrap();
        assert_eq!(outcome(&s, &st), Outcome::Value(Some(M.to_string())));
        assert!(!st.range_guard_hit(&s), "pos is back in range");
    }
    for (f, ansi, before) in [
        (F::Sum, true, Outcome::Error(ARITHMETIC_OVERFLOW.to_owned())),
        (F::Sum, false, Outcome::Value(None)),
        (F::TrySum, true, Outcome::Value(None)),
    ] {
        let s = spec(f.clone(), DEC38, ansi);
        let mut st = state(&[D, 1]);
        assert_eq!(outcome(&s, &st), before, "{f:?} ansi={ansi}");
        st.apply(Some(1), -1).unwrap();
        assert_eq!(outcome(&s, &st), Outcome::Value(Some(D.to_string())));
    }
}

#[test]
fn weights_multiply_values_exactly() {
    let s = spec(F::Sum, DEC38, true);
    let mut st = AggState::default();
    st.apply(Some(D), 3).unwrap();
    assert_eq!(st.count(), 3);
    assert_eq!(
        outcome(&s, &st),
        Outcome::Error(ARITHMETIC_OVERFLOW.to_owned())
    );
    st.apply(Some(D), -2).unwrap();
    assert_eq!(outcome(&s, &st), Outcome::Value(Some(D.to_string())));
}

#[test]
fn decimal_avg_divides_as_average_evaluate() {
    // decimal(10,2) [1.00, 2.00, 2.00]: avg is decimal(14,6) 1.666667 (HALF_UP).
    let s = spec(F::Avg, DataType::Decimal128(10, 2), true);
    assert_eq!(s.result_type(), &DataType::Decimal128(14, 6));
    assert_eq!(state(&[100, 200, 200]).emit(&s).unwrap(), Some(1_666_667));
    assert_eq!(
        state(&[-100, -200, -200]).emit(&s).unwrap(),
        Some(-1_666_667)
    );
    // Its sum is decimal(20,2).
    let sum = spec(F::Sum, DataType::Decimal128(10, 2), true);
    assert_eq!(sum.result_type(), &DataType::Decimal128(20, 2));
}

#[test]
fn interval_sums_check_ansi_on_or_off() {
    let ym = DataType::Interval(IntervalUnit::YearMonth);
    let max = i128::from(i32::MAX);
    for ansi in [false, true] {
        let sum = spec(F::Sum, ym.clone(), ansi);
        let mut st = state(&[max, 1]);
        let e = st.emit(&sum).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::IntervalArithmeticOverflowWithSuggestion,
            "{e}"
        );
        assert_eq!(st.emit(&spec(F::TrySum, ym.clone(), ansi)).unwrap(), None);
        assert!(!st.range_guard_hit(&spec(F::TrySum, ym.clone(), ansi)));
        st.apply(Some(1), -1).unwrap();
        assert_eq!(st.emit(&sum).unwrap(), Some(max));
    }
    // Interval avg rounds HALF_UP: 1.5 months -> 2, -1.5 -> -2.
    let avg = spec(F::Avg, ym, true);
    assert_eq!(state(&[1, 2]).emit(&avg).unwrap(), Some(2));
    assert_eq!(state(&[-1, -2]).emit(&avg).unwrap(), Some(-2));
    let dt = spec(F::Avg, DataType::Duration(TimeUnit::Microsecond), true);
    assert_eq!(state(&[10, 20, 31]).emit(&dt).unwrap(), Some(20));
}

#[test]
fn only_invertible_calls_have_a_spec() {
    for (f, t) in [
        (F::StddevSamp, DataType::Float64),
        (F::Max, DataType::Float32),
        (F::Min, DataType::Int64),
    ] {
        let e =
            IvmAggSpec::new(&AggregateExpr::new(f.clone(), 0, t.clone(), "a"), true).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{f:?} {t}"
        );
    }
}

#[test]
fn an_integral_mean_is_exact_and_guarded_from_2_53() {
    const E: i128 = 1 << 53;
    for (f, ansi) in [(F::Avg, true), (F::Avg, false), (F::TryAvg, true)] {
        let s = spec(f, DataType::Int64, ansi);
        assert!(s.keeps_sum());
        let mean = |rows: &[i128]| state(rows).emit(&s).unwrap().map(bits);
        assert_eq!(mean(&[]), None);
        assert_eq!(mean(&[1, 2]), Some(1.5));
        assert_eq!(mean(&[-1, -2, -2]), Some(-5.0 / 3.0));
        assert_eq!(mean(&[i128::from(i64::MIN)]), Some(-(2_f64.powi(63))));
        // A zero sum is +0.0, as Spark's sum that starts from 0.0.
        assert_eq!(mean(&[-3, 3]).map(f64::to_bits), Some(0.0_f64.to_bits()));
        // Each part may reach 2^53, both at once too; one past it is counted, whether the sum is back in range
        // or past it as well.
        for (rows, hit) in [
            (vec![E], false),
            (vec![E - 1, 1, -E], false),
            (vec![E, 1], true),
            (vec![E, 1, -1], true),
            (vec![-E, -1], true),
            (vec![-E, -1, E], true),
        ] {
            assert_eq!(state(&rows).range_guard_hit(&s), hit, "{rows:?}");
        }
    }
}

/// Spark converts each value to `double` before it adds it: 2^53 + 1 counts as 2^53.
#[test]
fn an_integral_mean_adds_its_values_as_doubles() {
    const E: i64 = 1 << 53;
    let s = spec(F::Avg, DataType::Int64, true);
    let mean = |g: &GroupState| g.calls()[0].emit(&s).unwrap().map(bits);
    for values in [[E + 1, -E], [-E, E + 1]] {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let mut g = GroupState::new(&integers(1));
        for row in 0..2 {
            g.apply(&[s.value_at(&column, row).unwrap()], 1).unwrap();
        }
        assert_eq!(mean(&g), Some(0.0), "{values:?}");
        let first = s.value_at(&column, 0).unwrap();
        g.apply(&[first], -1).unwrap();
        let rest = if values[0] < 0 { E } else { -E };
        assert_eq!(mean(&g), Some(double(rest.into())), "{values:?}");
    }
    // The sum of integers stays exact.
    let column: ArrayRef = Arc::new(Int64Array::from(vec![E + 1]));
    let sum = spec(F::Sum, DataType::Int64, true);
    assert_eq!(sum.value_at(&column, 0).unwrap(), Some((E + 1).into()));
}

#[test]
fn an_integral_mean_takes_rows_out() {
    let s = spec(F::Avg, DataType::Int32, true);
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(7)], 1).unwrap();
    g.apply(&[Some(-2)], 2).unwrap();
    g.apply(&[None], 1).unwrap();
    assert_eq!(g.calls()[0].emit(&s).unwrap().map(bits), Some(1.0));
    let specs = [s.clone()];
    let mut encoded = Vec::new();
    g.encode(&specs, &mut encoded).unwrap();
    assert_eq!(GroupState::decode(&specs, &encoded).unwrap(), g);
    g.apply(&[Some(-2)], -2).unwrap();
    assert_eq!(g.calls()[0].emit(&s).unwrap().map(bits), Some(7.0));
    g.apply(&[Some(7)], -1).unwrap();
    assert_eq!(
        g.calls()[0].emit(&s).unwrap(),
        None,
        "only the NULL is left"
    );
}

#[test]
fn value_at_reads_each_argument_family() {
    let s = spec(F::Sum, DataType::Int32, true);
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(-7), None]));
    assert_eq!(s.value_at(&ints, 0).unwrap(), Some(-7));
    assert_eq!(s.value_at(&ints, 1).unwrap(), None);
    let mean = spec(F::Avg, DataType::Int32, true);
    assert_eq!(mean.value_at(&ints, 0).unwrap(), Some(-7));
    assert_eq!(mean.value_at(&ints, 1).unwrap(), None);
    let d = spec(F::Sum, DataType::Decimal128(10, 2), true);
    let decs: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(123)])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    assert_eq!(d.value_at(&decs, 0).unwrap(), Some(123));
    assert!(d.value_at(&ints, 0).is_err(), "a column of another type");
    for f in [F::Count, F::RegrCount] {
        let c = spec(f, DataType::Float64, true);
        assert_eq!(c.value_at(&ints, 0).unwrap(), Some(0));
        assert_eq!(c.value_at(&ints, 1).unwrap(), None);
        assert!(!c.keeps_sum());
    }
}

/// The bits of `x`, as a floating-point call takes them.
fn of(x: f64) -> Option<i128> {
    Some(x.to_bits().into())
}

fn float_specs() -> Vec<IvmAggSpec> {
    vec![
        spec(F::Sum, DataType::Float64, true),
        spec(F::Avg, DataType::Float64, true),
        spec(F::Count, DataType::Float64, true),
    ]
}

/// What the calls of [`float_specs`] give for `g`.
#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn floats(g: &GroupState) -> Vec<Option<f64>> {
    let specs = float_specs();
    let calls = g.calls().iter().zip(&specs).take(2);
    calls
        .map(|(call, spec)| call.emit(spec).expect("a double").map(bits))
        .collect()
}

#[test]
fn a_float_sum_takes_rows_out_exactly() {
    let mut g = GroupState::new(&float_specs());
    let mut change = |x: Option<i128>, w| {
        g.apply(&[x, x, x], w).unwrap();
        floats(&g)
    };
    assert_eq!(change(None, 1), [None, None]);
    assert_eq!(change(of(0.5), 1), [Some(0.5), Some(0.5)]);
    // A sum in doubles would lose the 0.5 here.
    assert_eq!(change(of(1e300), 1), [Some(1e300), Some(5e299)]);
    assert_eq!(change(of(1e300), -1), [Some(0.5), Some(0.5)]);
    assert_eq!(change(of(f64::INFINITY), 1), [Some(f64::INFINITY); 2]);
    assert!(change(of(f64::NEG_INFINITY), 1)[0].unwrap().is_nan());
    assert_eq!(change(of(f64::INFINITY), -1), [Some(f64::NEG_INFINITY); 2]);
    assert_eq!(change(of(f64::NEG_INFINITY), -1), [Some(0.5), Some(0.5)]);
    assert!(change(of(f64::NAN), 1)[1].unwrap().is_nan());
    assert_eq!(change(of(f64::NAN), -1), [Some(0.5), Some(0.5)]);
    assert_eq!(change(of(0.5), -1), [None, None]);
}

#[test]
fn equal_float_groups_are_equal_whatever_their_history() {
    let mut a = GroupState::new(&float_specs());
    let mut b = a.clone();
    for x in [0.1, 0.2, 1e200] {
        a.apply(&[of(x); 3], 1).unwrap();
    }
    a.apply(&[of(1e200); 3], -1).unwrap();
    for x in [0.2, 0.1] {
        b.apply(&[of(x); 3], 1).unwrap();
    }
    assert_eq!(a, b);
}

#[test]
fn a_float_group_round_trips_in_its_own_format() {
    let specs = float_specs();
    let mut g = GroupState::new(&specs);
    for x in [0.1, -3.5, 1e300, f64::INFINITY] {
        // A `count` reads no value: `value_at` gives it 0.
        g.apply(&[of(x), of(x), Some(0)], 2).unwrap();
    }
    g.set_rep(vec![0xa1]);
    let mut bytes = Vec::new();
    g.encode(&specs, &mut bytes).unwrap();
    assert_eq!(bytes[0], AGG_STATE_V3);
    assert_eq!(GroupState::decode(&specs, &bytes).unwrap(), g);
    let mut v2 = bytes;
    v2[0] = AGG_STATE_V2;
    assert!(matches!(
        GroupState::decode(&specs, &v2),
        Err(AggStateError::Corrupt(_))
    ));
}

/// The encoded form of a floating-point call is pinned: a change is a new format byte, not an edit.
#[test]
fn the_encoded_state_v3_is_pinned() {
    let specs = float_specs();
    let mut g = GroupState::new(&specs);
    g.apply(&[of(-2.5); 3], 1).unwrap();
    g.apply(&[of(f64::NAN); 3], 1).unwrap();
    g.set_rep(vec![0xa1]);
    let mut bytes = Vec::new();
    g.encode(&specs, &mut bytes).unwrap();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    insta::assert_snapshot!(hex);
}

#[test]
fn a_float_that_was_never_there_is_a_late_retraction() {
    let specs = float_specs();
    let mut g = GroupState::new(&specs);
    g.apply(&[of(1.5); 3], 1).unwrap();
    let before = g.clone();
    // The rows are gone and a sum is left; an infinite row taken out that never came in.
    assert!(g.apply(&[of(2.5); 3], -1).is_err());
    assert!(g.apply(&[of(f64::INFINITY); 3], -1).is_err());
    assert_eq!(g, before);
}

#[test]
fn value_at_widens_a_float() {
    let f = spec(F::Sum, DataType::Float32, true);
    assert_eq!(f.result_type(), &DataType::Float64);
    let column: ArrayRef = Arc::new(Float32Array::from(vec![Some(0.1), None]));
    assert_eq!(f.value_at(&column, 0).unwrap(), of(f64::from(0.1_f32)));
    assert_eq!(f.value_at(&column, 1).unwrap(), None);
    let d = spec(F::Avg, DataType::Float64, true);
    let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.5]));
    assert_eq!(d.value_at(&column, 0).unwrap(), of(-0.5));
}

#[test]
fn emit_array_builds_the_result_type() {
    let d = spec(F::Sum, DataType::Decimal128(10, 2), true);
    let a = emit_array(&d, &[Some(5), None]).unwrap();
    assert_eq!(a.data_type(), &DataType::Decimal128(20, 2));
    assert_eq!(a.as_primitive::<Decimal128Type>().value(0), 5);
    let l = spec(F::Count, DataType::Int64, true);
    let a = emit_array(&l, &[Some(3)]).unwrap();
    assert_eq!(a.as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
    let mean = spec(F::Avg, DataType::Int8, true);
    let values = [-1.5_f64, 0.0].map(|v| Some(i128::from(v.to_bits())));
    let a = emit_array(&mean, &[values[0], None, values[1]]).unwrap();
    assert_eq!(
        a.as_primitive::<Float64Type>().iter().collect::<Vec<_>>(),
        [Some(-1.5), None, Some(0.0)]
    );
    assert!(
        emit_array(&mean, &[Some(-1)]).is_err(),
        "not the bits of a double"
    );
    let ym = spec(F::Sum, DataType::Interval(IntervalUnit::YearMonth), true);
    let a = emit_array(&ym, &[Some(-4)]).unwrap();
    assert_eq!(
        a.as_any()
            .downcast_ref::<IntervalYearMonthArray>()
            .unwrap()
            .value(0),
        -4
    );
    assert!(emit_array(&ym, &[Some(i128::from(i32::MAX) + 1)]).is_err());
}

#[test]
fn a_failed_update_leaves_the_group_unchanged() {
    let mut g = GroupState::new(&integers(2));
    g.apply(&[Some(1), Some(1)], i64::MAX).unwrap();
    let before = g.clone();
    assert_eq!(
        g.apply(&[None, Some(1)], 1),
        Err(AggStateError::Overflow("row count"))
    );
    assert_eq!(g, before);
    // A call's count past i64 (a group cannot reach it: its row count overflows first, and a count above
    // the row count is refused).
    let mut one = AggState::default();
    one.apply(Some(1), i64::MAX).unwrap();
    let before = one.clone();
    assert_eq!(one.apply(Some(1), 1), Err(AggStateError::Overflow("count")));
    assert_eq!(one, before);
    assert!(matches!(
        g.apply(&[None], 1),
        Err(AggStateError::Calls { .. })
    ));
}

fn specs() -> Vec<IvmAggSpec> {
    vec![
        spec(F::Count, DataType::Utf8, true),
        spec(F::Sum, DataType::Int64, true),
        spec(F::TryAvg, DEC38, false),
        spec(F::Avg, DataType::Duration(TimeUnit::Microsecond), true),
    ]
}

#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn sample() -> GroupState {
    let mut g = GroupState::new(&specs());
    g.apply(&[Some(0), Some(M), Some(D), Some(-5)], 2)
        .expect("in range");
    g.apply(&[None, Some(-3), Some(-D), None], 1)
        .expect("in range");
    g
}

/// [`sample`] with a representative (any bytes: the state does not read them).
fn sample_with_rep() -> GroupState {
    let mut g = sample();
    g.set_rep(vec![0xa1, 0xb2, 0xc3]);
    g
}

/// [`sample`] in format `0x01` (no representative), as engine 4ca467cd3 wrote it.
const SAMPLE_V1: &str = "01030000000000000002000000000000000300000000000000fbffffffffffffff0000000000000000feffffffffffffff0000000000000000fdffffffffffffffffffffffffffffff0300000000000000ffffffff3f228a097ac4865aa84c3b4b00000000000000000000000000000000feffffff7f441413f4880db5509976960000000000000000000000000000000001000000c0dd75f6853b79a557b3c4b4ffffffffffffffffffffffffffffffff0200000000000000f6ffffffffffffffffffffffffffffff00000000000000000000000000000000f6ffffffffffffffffffffffffffffff";

#[expect(clippy::expect_used, reason = "a test helper: a failure is the test's")]
fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect()
}

#[test]
fn the_encoded_state_round_trips() {
    let g = sample_with_rep();
    let mut bytes = Vec::new();
    g.encode(&specs(), &mut bytes).unwrap();
    assert_eq!(bytes[0], AGG_STATE_V2);
    // rows, then count 8 | count 8 + 3 x 16 | count 8 + 3 x 32 | count 8 + 3 x 16, then rep_len 4 + rep 3.
    assert_eq!(bytes.len(), 1 + 8 + 8 + 56 + 104 + 56 + 4 + 3);
    let back = GroupState::decode(&specs(), &bytes).unwrap();
    assert_eq!(back.rep(), [0xa1, 0xb2, 0xc3]);
    assert_eq!(back, g);
    let mut empty = Vec::new();
    GroupState::new(&specs())
        .encode(&specs(), &mut empty)
        .unwrap();
    assert_eq!(
        GroupState::decode(&specs(), &empty).unwrap(),
        GroupState::new(&specs())
    );
}

/// The encoded form of [`sample_with_rep`] is pinned: a change is a new format byte, not an edit (N reads N-1).
#[test]
fn the_encoded_state_v2_is_pinned() {
    let mut bytes = Vec::new();
    sample_with_rep().encode(&specs(), &mut bytes).unwrap();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    insta::assert_snapshot!(hex);
}

/// A `0x01` value (no representative) still reads, with an empty representative, and `0x02` is `0x01` followed
/// by the representative.
#[test]
fn a_v1_state_still_reads() {
    let v1 = unhex(SAMPLE_V1);
    assert_eq!(v1[0], AGG_STATE_V1);
    let g = GroupState::decode(&specs(), &v1).unwrap();
    assert_eq!(g, sample());
    assert!(g.rep().is_empty());
    let mut v2 = Vec::new();
    sample_with_rep().encode(&specs(), &mut v2).unwrap();
    assert_eq!(v2[0], AGG_STATE_V2);
    assert_eq!(v2[1..v1.len()], v1[1..]);
    assert_eq!(v2[v1.len()..], [3, 0, 0, 0, 0xa1, 0xb2, 0xc3]);
    let mut long = v1;
    long.push(0);
    assert_eq!(
        GroupState::decode(&specs(), &long),
        Err(AggStateError::Trailing(1))
    );
}

#[test]
fn an_unreadable_state_is_state_corrupt() {
    let mut bytes = Vec::new();
    sample_with_rep().encode(&specs(), &mut bytes).unwrap();
    let mut v3 = bytes.clone();
    v3[0] = 4;
    assert_eq!(
        GroupState::decode(&specs(), &v3),
        Err(AggStateError::UnknownVersion(4))
    );
    // A representative length past the end.
    let mut short_rep = bytes.clone();
    let at = bytes.len() - 7;
    short_rep[at] = 4;
    assert_eq!(
        GroupState::decode(&specs(), &short_rep),
        Err(AggStateError::Truncated)
    );
    assert_eq!(
        GroupState::decode(&specs(), &bytes[..bytes.len() - 1]),
        Err(AggStateError::Truncated)
    );
    let mut long = bytes.clone();
    long.push(0);
    assert_eq!(
        GroupState::decode(&specs(), &long),
        Err(AggStateError::Trailing(1))
    );
    assert_eq!(
        GroupState::decode(&specs(), &[]),
        Err(AggStateError::Truncated)
    );
    // The SUM call's `sum` (after the format byte, rows and the COUNT call's count, then its own count).
    let mut torn = bytes.clone();
    torn[1 + 8 + 8 + 8] ^= 1;
    assert!(matches!(
        GroupState::decode(&specs(), &torn),
        Err(AggStateError::Corrupt(_))
    ));
    let e = AggStateError::Truncated.into_error(4, "agg", 9);
    assert_eq!(e.error_class(), ErrorClass::KrishivIvmStateCorrupt);
    assert_eq!(e.sql_state(), Some("XX001"));
}

/// Review 4ca467cd3 F1: an update that would leave a value `decode` refuses is refused, and the state is
/// unchanged.
#[test]
fn apply_refuses_invalid_results_and_keeps_the_state() {
    // pos below zero: retract 5 from a group holding 3.
    let mut st = state(&[3]);
    let before = st.clone();
    assert_eq!(
        st.apply(Some(5), -1),
        Err(AggStateError::Invalid("a sum part has the wrong sign"))
    );
    assert_eq!(st, before);
    // neg above zero.
    let mut st = state(&[-3]);
    assert!(matches!(
        st.apply(Some(-5), -1),
        Err(AggStateError::Invalid(_))
    ));
    assert_eq!(st, state(&[-3]));
    // count below zero: a lone retraction on an empty group.
    let mut st = AggState::default();
    assert_eq!(
        st.apply(Some(0), -1),
        Err(AggStateError::Invalid("a non-NULL count is negative"))
    );
    assert_eq!(st, AggState::default());

    let specs = [spec(F::Sum, DataType::Int64, true)];
    // rows below zero (a NULL retracted from an empty group).
    let mut g = GroupState::new(&integers(1));
    assert_eq!(
        g.apply(&[None], -1),
        Err(AggStateError::Invalid("the row count is negative"))
    );
    assert_eq!(g, GroupState::new(&integers(1)));
    // a non-NULL count above the row count: insert 3, retract a NULL row.
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(3)], 1).expect("insert");
    let before = g.clone();
    assert_eq!(
        g.apply(&[None], -1),
        Err(AggStateError::Invalid(
            "a non-NULL count exceeds the row count"
        ))
    );
    assert_eq!(g, before);
    // The reviewer's probe: +3 then -5 is refused, so encode never writes what decode refuses.
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(3)], 1).expect("insert");
    assert!(g.apply(&[Some(5)], -1).is_err());
    let mut out = Vec::new();
    g.encode(&specs, &mut out).expect("encode");
    assert_eq!(GroupState::decode(&specs, &out), Ok(g));
}

/// Review 0f02213b8 F3: an update that breaks an invariant is `IncAggregateOp`'s late retraction, not corrupt
/// state: `+3` then `-5` (only the sign of `pos` breaks) is `KRISHIV_IVM_LATE_RETRACTION`.
#[test]
fn an_invalid_update_is_a_late_retraction() {
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(3)], 1).expect("insert");
    let e = g
        .apply(&[Some(5)], -1)
        .expect_err("refused")
        .into_error(4, "agg", 9);
    assert_eq!(e.error_class(), ErrorClass::KrishivIvmLateRetraction);
    assert_eq!(e.sql_state(), Some("22000"));
    let e = AggStateError::Overflow("pos").into_error(4, "agg", 9);
    assert_eq!(e.error_class(), ErrorClass::KrishivIvmWeightOverflow);
    let e = AggStateError::Truncated.into_error(4, "agg", 9);
    assert_eq!(e.error_class(), ErrorClass::KrishivIvmStateCorrupt);
}

/// A sum part with no non-NULL row left: `+5` then `-3` into an empty group keeps every count at zero or above and
/// `pos` positive, yet the `-3` retracts a row the group never held. Insertions first, a whole Δ that only moves
/// values is fine.
#[test]
fn a_sum_without_a_row_is_a_late_retraction() {
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(5)], 1).expect("insert");
    let before = g.clone();
    assert_eq!(
        g.apply(&[Some(3)], -1),
        Err(AggStateError::Invalid("a sum part without a non-NULL row"))
    );
    assert_eq!(g, before);
    g.apply(&[Some(3)], 1).expect("insert");
    g.apply(&[Some(5)], -1).expect("retract");
    g.apply(&[Some(3)], -1).expect("retract");
    assert_eq!(g, GroupState::new(&integers(1)));
    // decode refuses the same value.
    let specs = [spec(F::Sum, DataType::Int64, true)];
    let mut v = vec![0x01];
    v.extend_from_slice(&1i64.to_le_bytes());
    v.extend_from_slice(&0i64.to_le_bytes());
    for x in [2i128, 2, 0] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    assert_eq!(
        GroupState::decode(&specs, &v),
        Err(AggStateError::Corrupt("a sum part without a non-NULL row"))
    );
}

/// Review c2c204cce nit 5: `apply_delta` applies a group's insertions before its retractions whatever their
/// order, so `-(3)` then `+(3)` into an empty group passes; a Δ that retracts a row never held still fails, and
/// the group is then unchanged.
#[test]
fn apply_delta_applies_insertions_first_all_or_nothing() {
    let mut g = GroupState::new(&integers(1));
    let three: &[Option<i128>] = &[Some(3)];
    let five: &[Option<i128>] = &[Some(5)];
    assert!(
        g.clone().apply(three, -1).is_err(),
        "row by row, -(3) first fails"
    );
    g.apply_delta(&[(three, -1), (three, 1)])
        .expect("nets to zero");
    assert_eq!(g, GroupState::new(&integers(1)));
    g.apply_delta(&[(five, 1)]).expect("insert");
    let before = g.clone();
    assert_eq!(
        g.apply_delta(&[(five, -1), (three, -1), (three, 1), (five, 1), (three, -1)]),
        Err(AggStateError::Invalid("a sum part without a non-NULL row"))
    );
    assert_eq!(g, before, "unchanged on the error");
    g.apply_delta(&[(five, -1), (three, 1)])
        .expect("moves the value");
    assert_eq!(g.rows(), 1);
}

/// Review 4ca467cd3 F1: decode refuses a negative row count, a negative non-NULL count and a non-NULL count
/// above the row count.
#[test]
fn decode_refuses_bad_counts() {
    let specs = [spec(F::Count, DataType::Int64, true)];
    let value = |rows: i64, count: i64| {
        let mut v = vec![0x01];
        v.extend_from_slice(&rows.to_le_bytes());
        v.extend_from_slice(&count.to_le_bytes());
        v
    };
    assert!(GroupState::decode(&specs, &value(2, 1)).is_ok());
    assert_eq!(
        GroupState::decode(&specs, &value(-1, 0)),
        Err(AggStateError::Corrupt("the row count is negative"))
    );
    assert_eq!(
        GroupState::decode(&specs, &value(1, -1)),
        Err(AggStateError::Corrupt("a non-NULL count is negative"))
    );
    assert_eq!(
        GroupState::decode(&specs, &value(1, 2)),
        Err(AggStateError::Corrupt(
            "a non-NULL count exceeds the row count"
        ))
    );
}

/// Review of #1799, finding 16: only the group a Δ leaves has to fit, not a prefix of the Δ.
#[test]
fn a_delta_is_netted_before_the_range_check() {
    let mut g = GroupState::new(&integers(1));
    g.apply(&[Some(1)], i64::MAX).expect("insert");
    let (one, two): ([Option<i128>; 1], [Option<i128>; 1]) = ([Some(1)], [Some(2)]);
    g.apply_delta(&[(&two, 5), (&one, -5)]).expect("nets out");
    assert_eq!(g.rows(), i64::MAX);
    let before = g.clone();
    assert_eq!(
        g.apply_delta(&[(&two, 5), (&one, -4)]),
        Err(AggStateError::Overflow("row count"))
    );
    assert_eq!(g, before);
}

/// Review of #1799, finding 4: a `NullArray` has no validity buffer, yet each of its values is NULL.
#[test]
fn a_void_argument_is_null() {
    let count = spec(F::Count, DataType::Null, true);
    let column: ArrayRef = Arc::new(arrow_array::NullArray::new(2));
    assert_eq!(count.value_at(&column, 1).expect("void"), None);
}

/// A change of the distinct arguments moves only the calls it has values for, and never the row count.
#[test]
fn distinct_changes_do_not_count_as_rows() {
    let mut g = GroupState::new(&integers(2));
    // Three rows, two of them with the same distinct value 7.
    g.apply_deltas(
        &[(&[Some(1), None], 1), (&[Some(2), None], 2)],
        &[(&[None, Some(7)], 1), (&[None, Some(9)], 1)],
    )
    .expect("in range");
    let mut want = GroupState::new(&integers(2));
    want.apply(&[Some(1), Some(7)], 1).expect("in range");
    want.apply(&[Some(2), Some(9)], 1).expect("in range");
    want.apply(&[Some(2), None], 1).expect("in range");
    assert_eq!(g, want);

    // The last row with 9 leaves, one with 7 stays.
    g.apply_deltas(&[(&[Some(2), None], -2)], &[(&[None, Some(9)], -1)])
        .expect("in range");
    let mut want = GroupState::new(&integers(2));
    want.apply(&[Some(1), Some(7)], 1).expect("in range");
    assert_eq!(g, want);

    // More distinct values than rows cannot be.
    let before = g.clone();
    g.apply_deltas(&[], &[(&[None, Some(3)], 1)])
        .expect_err("two values of one row");
    assert_eq!(g, before);
}
