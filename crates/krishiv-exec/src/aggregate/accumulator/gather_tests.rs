// SPDX-License-Identifier: Apache-2.0
//! [`Accumulator::gather_from`] against the state and merge path a widening
//! table took before: equal states, results and decimal bounds per kind.

use super::*;
use arrow_array::{
    DurationMicrosecondArray, Float64Array, Int64Array, IntervalYearMonthArray, StringViewArray,
};
use proptest::prelude::*;

/// Groups folded by the source accumulator.
const GROUPS: u32 = 24;

/// An input column of `t` from `v` (`None`: NULL), scaled so sums of the
/// widest decimals overflow.
fn column(t: &DataType, v: &[Option<i64>]) -> ArrayRef {
    match t {
        DataType::Float64 => Arc::new(Float64Array::from_iter(
            v.iter().map(|x| x.map(|x| x as f64 / 4.0)),
        )),
        DataType::Decimal128(p, _) => {
            // The extreme inputs become the largest values of the precision,
            // the small ones a step of a thirtieth of it.
            let max = 10_i128.pow(u32::from(*p)) - 1;
            let step = if *p == 38 { 10_i128.pow(36) } else { 1 };
            let dec = |x: i64| {
                if x.unsigned_abs() > 1000 {
                    max * i128::from(x.signum())
                } else {
                    i128::from(x) * step
                }
            };
            Arc::new(
                Decimal128Array::from_iter(v.iter().map(|x| x.map(dec))).with_data_type(t.clone()),
            )
        }
        DataType::Interval(IntervalUnit::YearMonth) => Arc::new(IntervalYearMonthArray::from_iter(
            v.iter().map(|x| x.map(|x| (x % 1000) as i32)),
        )),
        DataType::Duration(TimeUnit::Microsecond) => {
            Arc::new(DurationMicrosecondArray::from_iter(v.iter().copied()))
        }
        DataType::Utf8View => Arc::new(StringViewArray::from_iter(
            v.iter().map(|x| x.map(|x| x.to_string())),
        )),
        _ => Arc::new(Int64Array::from_iter(v.iter().copied())),
    }
}

/// The aggregates and argument types the property covers: every kind
/// `gather_from` copies, and one it refuses (string `min`).
fn cases() -> Vec<(AggregateFunction, DataType, bool)> {
    use AggregateFunction as F;
    let dec = DataType::Decimal128(7, 2);
    let wide = DataType::Decimal128(38, 0);
    let ym = DataType::Interval(IntervalUnit::YearMonth);
    let dt = DataType::Duration(TimeUnit::Microsecond);
    vec![
        (F::Count, DataType::Int64, true),
        (F::Sum, DataType::Int64, true),
        (F::TrySum, DataType::Int64, true),
        (F::Sum, DataType::Float64, true),
        (F::Avg, DataType::Float64, true),
        (F::Sum, dec.clone(), true),
        (F::Avg, dec.clone(), true),
        (F::Sum, wide.clone(), true),
        (F::TrySum, wide.clone(), true),
        (F::Avg, wide, true),
        (F::Sum, ym, true),
        (F::TryAvg, dt, true),
        (F::Min, DataType::Int64, true),
        (F::Max, DataType::Float64, true),
        (F::Max, dec, true),
        (F::BitXor, DataType::Int64, true),
        (F::Min, DataType::Utf8View, false),
    ]
}

/// Rows as `(group, value)`, the groups to move, and where the moved ids split.
type Input = (Vec<(u32, Option<i64>)>, Vec<bool>, usize);

fn input() -> impl Strategy<Value = Input> {
    (
        proptest::collection::vec(
            (
                0..GROUPS,
                proptest::option::weighted(
                    0.85,
                    prop_oneof![-50_i64..50, Just(i64::MAX), Just(i64::MIN + 1)],
                ),
            ),
            0..120,
        ),
        proptest::collection::vec(any::<bool>(), GROUPS as usize),
        0..GROUPS as usize,
    )
}

proptest! {
    #[test]
    fn gathered_states_equal_merged_states((rows, pick, cut) in input()) {
        let groups: Vec<u32> = rows.iter().map(|r| r.0).collect();
        let values: Vec<Option<i64>> = rows.iter().map(|r| r.1).collect();
        // A widening table moves a subset of a part's rows, in row order,
        // in one call per old part: two calls here.
        let ids: Vec<u32> = (0..GROUPS).filter(|&g| pick[g as usize]).collect();
        let (first, second) = ids.split_at(cut.min(ids.len()));
        for (f, t, copies) in cases() {
            for ansi in [false, true] {
                let expr = AggregateExpr::new(f.clone(), 0, t.clone(), "x");
                let mut from = Accumulator::new(&expr, ansi).unwrap();
                from.resize(GROUPS as usize);
                // An ANSI overflow raises: those inputs have no states to move.
                if from.update(&groups, &[column(&t, &values)], &Weights::Const(1)).is_err() {
                    continue;
                }
                let mut merged = Accumulator::new(&expr, ansi).unwrap();
                let mut gathered = Accumulator::new(&expr, ansi).unwrap();
                let mut start = 0;
                for part in [first, second] {
                    let to: Vec<u32> = (start..).take(part.len()).collect();
                    merged.resize(to.len() + start as usize);
                    merged.merge(&to, &from.state(part).unwrap()).unwrap();
                    prop_assert_eq!(gathered.gather_from(&from, part).unwrap(), copies, "{:?} {:?}", f, t);
                    if !copies {
                        gathered.resize(to.len() + start as usize);
                        gathered.merge(&to, &from.state(part).unwrap()).unwrap();
                    }
                    start += u32::try_from(part.len()).unwrap();
                }
                let all: Vec<u32> = (0..start).collect();
                let (a, b) = (gathered.state(&all).unwrap(), merged.state(&all).unwrap());
                for (a, b) in a.iter().zip(&b) {
                    prop_assert_eq!(a.to_data(), b.to_data(), "{:?} {:?} ansi {}", f, t, ansi);
                }
                prop_assert_eq!(
                    gathered.evaluate(&all).map(|a| a.to_data()).ok(),
                    merged.evaluate(&all).map(|a| a.to_data()).ok()
                );
                prop_assert_eq!(gathered.max_sum, merged.max_sum, "{:?} {:?}", f, t);
            }
        }
    }
}

/// A source of another aggregate is refused, and an id outside the
/// source's groups is an error, not a panic.
#[test]
fn gather_refuses_a_foreign_source_and_missing_groups() {
    use AggregateFunction as F;
    let sum = AggregateExpr::new(F::Sum, 0, DataType::Int64, "x");
    let count = AggregateExpr::new(F::Count, 0, DataType::Int64, "x");
    let mut from = Accumulator::new(&sum, true).unwrap();
    from.resize(2);
    let mut other = Accumulator::new(&count, true).unwrap();
    assert!(other.gather_from(&from, &[0]).is_err());
    let mut to = Accumulator::new(&sum, true).unwrap();
    assert!(to.gather_from(&from, &[5]).is_err());
}
