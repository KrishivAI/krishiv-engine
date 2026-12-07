// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the accumulator: decimal conversion, running folds and edge cases.

use super::*;

/// A double becomes a decimal through its shortest text, rounded half up
/// (Spark's `BigDecimal.valueOf(d).setScale(scale, HALF_UP)`).
#[test]
fn a_double_becomes_a_decimal_through_its_text() {
    for (v, scale, want) in [
        (1.15, 2, 115),
        (-1.15, 2, -115),
        // 1.005 is below 1.005 in binary, but its text rounds up.
        (1.005, 2, 101),
        (2.5, 0, 3),
        (-2.5, 0, -3),
        (0.0, 2, 0),
        (123.456, 1, 1235),
        (0.000_001, 2, 0),
        (1e20, 2, 10_i128.pow(22)),
    ] {
        assert_eq!(decimal_unscaled(v, scale), want, "{v} at scale {scale}");
    }
    assert_eq!(decimal_unscaled(f64::INFINITY, 2), i128::MAX);
    assert_eq!(decimal_unscaled(f64::NEG_INFINITY, 2), i128::MIN);
}

/// `compact_views` reaches the views inside a `LargeList` of strings: its values are copied
/// into buffers of their own, with the same content.
#[test]
fn compact_views_walks_a_large_list() {
    use arrow_array::{LargeListArray, StringViewArray};
    use arrow_schema::Field;
    let values = StringViewArray::from(vec![
        Some("a string longer than twelve bytes, in the first row"),
        Some("another string longer than twelve bytes, in the second"),
    ]);
    let field = Arc::new(Field::new("item", DataType::Utf8View, true));
    let list = LargeListArray::try_new(
        field,
        arrow_buffer::OffsetBuffer::new(vec![0_i64, 1, 2].into()),
        Arc::new(values),
        None,
    )
    .unwrap();
    let before: ArrayRef = Arc::new(list);
    let compacted = compact_views(Arc::clone(&before));
    let buffer =
        |a: &ArrayRef| a.as_list::<i64>().values().as_string_view().data_buffers()[0].as_ptr();
    assert_ne!(buffer(&compacted), buffer(&before), "the views were copied");
    assert_eq!(
        compacted
            .as_list::<i64>()
            .value(1)
            .as_string_view()
            .value(0),
        "another string longer than twelve bytes, in the second"
    );
}

/// `compact_views` reaches the views inside a `FixedSizeList` of strings, keeping its size and
/// its null rows.
#[test]
fn compact_views_walks_a_fixed_size_list() {
    use arrow_array::{FixedSizeListArray, StringViewArray};
    use arrow_schema::Field;
    let values = StringViewArray::from(vec![
        Some("a string longer than twelve bytes, row one, item one"),
        Some("a string longer than twelve bytes, row one, item two"),
        None,
        None,
    ]);
    let field = Arc::new(Field::new("item", DataType::Utf8View, true));
    let list = FixedSizeListArray::try_new(
        field,
        2,
        Arc::new(values),
        Some(arrow_buffer::NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let before: ArrayRef = Arc::new(list);
    let compacted = compact_views(Arc::clone(&before));
    assert_eq!(compacted.data_type(), before.data_type());
    let buffer = |a: &ArrayRef| {
        a.as_fixed_size_list()
            .values()
            .as_string_view()
            .data_buffers()[0]
            .as_ptr()
    };
    assert_ne!(buffer(&compacted), buffer(&before), "the views were copied");
    let l = compacted.as_fixed_size_list();
    assert!(l.is_null(1));
    assert_eq!(
        l.value(0).as_string_view().value(1),
        "a string longer than twelve bytes, row one, item two"
    );
}

/// A map of strings taken out of a batch no longer shares the batch's buffers, so a `first` over
/// many groups is not charged the whole batch once per group.
#[test]
fn a_picked_map_does_not_keep_its_batch() {
    use AggregateFunction as F;
    use arrow_array::builder::{MapBuilder, StringViewBuilder};
    let mut b = MapBuilder::new(None, StringViewBuilder::new(), StringViewBuilder::new());
    let groups: Vec<u32> = (0..500).collect();
    for i in 0..500 {
        b.keys()
            .append_value(format!("a key longer than twelve bytes {i}"));
        b.values()
            .append_value(format!("a value longer than twelve bytes {i}"));
        b.append(true).unwrap();
    }
    let col: ArrayRef = Arc::new(b.finish());
    let input = col.get_array_memory_size();
    let t = col.data_type().clone();
    let expr = AggregateExpr::new(
        F::First {
            ignore_nulls: false,
        },
        0,
        t,
        "x",
    );
    let mut acc = Accumulator::new(&expr, true).unwrap();
    acc.resize(500);
    acc.update(&groups, &[Arc::clone(&col)], &Weights::Const(1))
        .unwrap();
    assert!(
        acc.size() < input * 4,
        "accounted {} for an input of {input}",
        acc.size()
    );
}

/// `last` over many rows of one group keeps the final row (taken once per batch).
#[test]
fn last_nested_takes_the_final_row_of_a_batch() {
    use AggregateFunction as F;
    use arrow_array::builder::{Int32Builder, ListBuilder};
    let mut b = ListBuilder::new(Int32Builder::new());
    for i in 0..1000 {
        b.values().append_value(i);
        b.append(true);
    }
    let col: ArrayRef = Arc::new(b.finish());
    let expr = AggregateExpr::new(
        F::Last {
            ignore_nulls: false,
        },
        0,
        col.data_type().clone(),
        "x",
    );
    let mut acc = Accumulator::new(&expr, true).unwrap();
    acc.resize(1);
    acc.update(&vec![0_u32; 1000], &[col], &Weights::Const(1))
        .unwrap();
    let out = acc.evaluate(&[0]).unwrap();
    let row = out.as_list::<i32>().value(0);
    assert_eq!(row.as_primitive::<Int32Type>().values().to_vec(), vec![999]);
}

/// A grouped `max_by`/`min_by` of nested values outside a window: the keys pick each group's winner,
/// only that row is kept, and a null key never wins.
#[test]
fn grouped_nested_max_by_keeps_each_groups_winning_row() {
    use AggregateFunction as F;
    use arrow_array::builder::{Int32Builder, ListBuilder};
    let mut b = ListBuilder::new(Int32Builder::new());
    for i in 0..6 {
        b.values().append_value(i);
        b.append(true);
    }
    let col: ArrayRef = Arc::new(b.finish());
    // Groups 0,1,0,1,0,1; keys 5,1,9,null,9,4.
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(5),
        Some(1),
        Some(9),
        None,
        Some(9),
        Some(4),
    ]));
    let groups = [0_u32, 1, 0, 1, 0, 1];
    let t = col.data_type().clone();
    // (aggregate, group 0's winner, group 1's winner): a tie on 9 keeps the first row for
    // `MaxByKeyFirst` and takes the later one for `MaxBy`.
    for (f, want) in [
        (F::MaxBy, [4, 5]),
        (F::MaxByKeyFirst, [2, 5]),
        (F::MinBy, [0, 1]),
    ] {
        let name = format!("{f:?}");
        let expr = AggregateExpr::by(f, (0, 1), (t.clone(), DataType::Int64), "x");
        let mut acc = Accumulator::new(&expr, true).unwrap();
        acc.resize(2);
        let empty = acc.size();
        acc.update(
            &groups,
            &[Arc::clone(&col), Arc::clone(&keys)],
            &Weights::Const(1),
        )
        .unwrap();
        assert!(acc.size() > empty, "{name}: the winners are counted");
        let out = acc.evaluate(&[0, 1]).unwrap();
        let got: Vec<i32> = (0..2)
            .map(|g| {
                out.as_list::<i32>()
                    .value(g)
                    .as_primitive::<Int32Type>()
                    .value(0)
            })
            .collect();
        assert_eq!(got, want.to_vec(), "{name}");
    }
}

#[test]
fn avg_decimal_rounds_like_spark() {
    // 5 / 3 at decimal(38,22) (Spark: 1.6666666666666666666667).
    let (v, _) = avg_decimal(5_000_000_000_000_000_000, 18, 3, 38, 22);
    assert_eq!(plain(v.unwrap(), 22), "1.6666666666666666666667");
    let (v, _) = avg_decimal(-5, 0, 3, 38, 4);
    assert_eq!(plain(v.unwrap(), 4), "-1.6667");
    // Spark: avg of 1e20 - 1e-18 and 1 does not fit decimal(38,22).
    let sum = 100_000_000_000_000_000_000_999_999_999_999_999_999i128;
    let (v, text) = avg_decimal(sum, 18, 2, 38, 22);
    assert_eq!(v, None);
    assert_eq!(
        text,
        "50000000000000000000.499999999999999999500000000000000000000"
    );
    let big = 10i128.pow(38) - 1;
    let (v, text) = avg_decimal(big, 0, 1, 38, 4);
    assert_eq!(v, None);
    assert!(text.starts_with("99999999999999999999999999999999999999.000"));
    // Half-up carry through every digit.
    let (v, _) = avg_decimal(2, 0, 3, 10, 0);
    assert_eq!(v, Some(1));
    assert!(round_up(&mut [9, 9]));
    let long = "x".repeat(100);
    let all: ArrayRef = Arc::new(StringArray::from(vec![long.as_str(), "ab"]));
    assert_eq!(value_bytes(&all.slice(1, 1)), 2);
    let views: ArrayRef = Arc::new(StringViewArray::from(vec![long.as_str(), "ab"]));
    assert_eq!(value_bytes(&views.slice(1, 1)), 2);
    let bin: ArrayRef = Arc::new(BinaryArray::from(vec![&b"abc"[..]]));
    assert_eq!(value_bytes(&bin), 3);
    let bv: ArrayRef = Arc::new(BinaryViewArray::from(vec![&b"abcd"[..]]));
    assert_eq!(value_bytes(&bv), 4);
    assert_eq!(plain(-5, 3), "-0.005");
    assert!(float_lt(1.0, f64::NAN) && !float_lt(f64::NAN, f64::NAN) && !float_lt(-0.0, 0.0));
}

/// Beyond `i128`, the exact average rounds as Spark's (`HALF_UP` to
/// scale 39, then to the result's scale; expected values from Python's
/// `decimal`), and reports the scale-39 quotient when it does not fit.
#[test]
fn wide_averages_round_as_spark() {
    let wide = |v: i128, mul: i128| {
        i256::from_i128(v)
            .checked_mul(i256::from_i128(mul))
            .unwrap()
    };
    let three = wide(3, 10_i128.pow(38));
    assert_eq!(
        avg_decimal_wide(three, 0, 7, 38, 0).0,
        Some(42_857_142_857_142_857_142_857_142_857_142_857_143)
    );
    let (none, text) = avg_decimal_wide(three, 0, 7, 38, 2);
    assert_eq!(none, None);
    assert_eq!(
        text,
        "42857142857142857142857142857142857142.857142857142857142857142857142857142857"
    );
    let negative = wide(-5, 10_i128.pow(38)).wrapping_add(i256::from_i128(3));
    assert_eq!(
        avg_decimal_wide(negative, 0, 9, 38, 0).0,
        Some(-55_555_555_555_555_555_555_555_555_555_555_555_555)
    );
    let half = wide(2, 10_i128.pow(38)).wrapping_add(i256::ONE);
    assert_eq!(
        avg_decimal_wide(half, 0, 4, 38, 0).0,
        Some(50_000_000_000_000_000_000_000_000_000_000_000_000)
    );
    // Within `i128` it is `avg_decimal` itself.
    assert_eq!(
        avg_decimal_wide(i256::from_i128(15), 1, 2, 10, 5),
        (Some(75_000), String::new())
    );
    assert_eq!(
        avg_decimal_wide(i256::from_i128(10_i128.pow(38) - 1), 0, 1, 38, 4).0,
        None
    );
}

#[test]
fn wide_sums_are_checked_when_evaluated() {
    let big = i256::from_i128(10_i128.pow(38));
    assert_eq!(wide_sum_value(None, 38, 0, true).unwrap(), None);
    assert_eq!(
        wide_sum_value(Some(i256::from_i128(-7)), 3, 1, true).unwrap(),
        Some(-7)
    );
    assert_eq!(wide_sum_value(Some(big), 38, 0, false).unwrap(), None);
    let e = wide_sum_value(Some(big.wrapping_neg()), 38, 2, true).unwrap_err();
    assert!(
        e.to_string()
            .contains("-1000000000000000000000000000000000000.00"),
        "{e}"
    );
}

/// A running fold keeps, after each row, the state the row-by-row fold
/// of its partition has: every snapshot evaluates as the aggregate of
/// the rows folded so far (NULLs and unfolded rows included), for every
/// kind a window evaluates this way; the rest are refused.
#[test]
fn running_snapshots_equal_row_by_row_folds() {
    use AggregateFunction as F;
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(3),
        None,
        Some(-7),
        Some(5),
        None,
        Some(2),
        Some(9),
    ]));
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(0.5),
        None,
        Some(-1.25),
        Some(2.0),
        None,
        Some(8.0),
        Some(-3.5),
    ]));
    // Partition 0: rows 0..4, partition 1: rows 4..7; group 2 takes rows
    // the filter drops (rows 3 and 6); a snapshot after every row.
    let (n, parts_of) = (7, [0_u32, 0, 0, 0, 1, 1, 1]);
    let groups = [0_u32, 0, 0, 2, 1, 1, 2];
    let snapshots: Vec<u32> = (3..3 + 7).collect();
    for (col, t) in [(&ints, DataType::Int64), (&floats, DataType::Float64)] {
        for f in [
            &F::Count,
            &F::Sum,
            &F::Avg,
            &F::Min,
            &F::Max,
            &F::First {
                ignore_nulls: false,
            },
            &F::First { ignore_nulls: true },
            &F::Last {
                ignore_nulls: false,
            },
            &F::Last { ignore_nulls: true },
            &F::Mode,
            &F::ModeMin,
            &F::ModeMax,
        ] {
            let expr = AggregateExpr::new(f.clone(), 0, t.clone(), "x");
            let mut fast = Accumulator::new(&expr, true).unwrap();
            fast.resize(3 + n);
            // Two calls: a snapshot never needs rows of the same call.
            for (lo, hi) in [(0, 3), (3, 7)] {
                fast.update_running(
                    &groups[lo..hi],
                    &[col.slice(lo, hi - lo)],
                    &Running {
                        parts: &parts_of[lo..hi],
                        snapshots: &snapshots[lo..hi],
                    },
                )
                .unwrap();
            }
            let ids: Vec<u32> = snapshots.clone();
            let got = fast.evaluate(&ids).unwrap();
            // The same rows, one at a time, evaluated after each.
            let mut slow = Accumulator::new(&expr, true).unwrap();
            slow.resize(3);
            for row in 0..n {
                slow.update(&[groups[row]], &[col.slice(row, 1)], &Weights::Const(1))
                    .unwrap();
                let want = slow.evaluate(&[parts_of[row]]).unwrap();
                assert_eq!(
                    got.slice(row, 1).to_data(),
                    want.to_data(),
                    "{f:?} over {t:?}, row {row}"
                );
            }
        }
    }
    // Rows without a snapshot only fold.
    let expr = AggregateExpr::new(F::Sum, 0, DataType::Int64, "x");
    let mut a = Accumulator::new(&expr, true).unwrap();
    a.resize(2);
    a.update_running(
        &[0, 0],
        &[ints.slice(0, 2)],
        &Running {
            parts: &[0, 0],
            snapshots: &[Running::NONE, Running::NONE],
        },
    )
    .unwrap();
    assert_eq!(
        a.evaluate(&[0])
            .unwrap()
            .as_primitive::<Int64Type>()
            .value(0),
        3
    );
    // Kinds a window evaluates elsewhere, and bad shapes, are errors.
    for (f, t) in [
        (&F::Sum, DataType::Decimal128(10, 2)),
        (&F::Max, DataType::Utf8View),
    ] {
        let mut a =
            Accumulator::new(&AggregateExpr::new(f.clone(), 0, t.clone(), "x"), true).unwrap();
        a.resize(2);
        let col: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let run = Running {
            parts: &[0],
            snapshots: &[1],
        };
        let e = a.update_running(&[0], &[col], &run).unwrap_err();
        assert!(
            e.to_string().contains("no running fold"),
            "{f:?} {t:?}: {e}"
        );
    }
    let mut a = Accumulator::new(&expr, true).unwrap();
    a.resize(2);
    let short = Running {
        parts: &[0],
        snapshots: &[],
    };
    let e = a
        .update_running(&[0, 0], &[ints.slice(0, 2)], &short)
        .unwrap_err();
    assert!(e.to_string().contains("different lengths"), "{e}");
}

/// `count`'s dense path (`fold.rs`: no NULL in the batch, no mask, one
/// weight) against a per-row reference: a slice whose validity buffer has no
/// NULL inside it, the same column with one NULL, two arguments where one has
/// a NULL, `count(*)`, `count(NULL)`, weights other than 1 and one, few and
/// many groups.
#[test]
fn count_dense_path_matches_the_row_loop() {
    let full: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(1),
        None,
        Some(2),
        Some(3),
        Some(4),
        None,
        Some(5),
        Some(6),
    ]));
    let other: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(9),
        Some(8),
        Some(7),
        None,
        Some(6),
        Some(5),
        Some(4),
        Some(3),
    ]));
    // (first row, length): no NULL in the slice (but a validity buffer), one
    // NULL, the whole column.
    for (lo, len) in [(2_usize, 3_usize), (1, 4), (0, 8)] {
        let a = full.slice(lo, len);
        let b = other.slice(lo, len);
        let nulls: ArrayRef = Arc::new(arrow_array::NullArray::new(len));
        let cases: [(Vec<usize>, Vec<ArrayRef>); 4] = [
            (vec![0], vec![Arc::clone(&a)]),
            (vec![0, 1], vec![Arc::clone(&a), Arc::clone(&b)]),
            (vec![], vec![Arc::clone(&a)]),
            (vec![0], vec![nulls]),
        ];
        for (args, cols) in &cases {
            for w in [1_i64, 3, -2, i64::MAX] {
                for n_groups in [1_usize, 3, 9] {
                    let groups: Vec<u32> = (0..len)
                        .map(|i| u32::try_from(i % n_groups).unwrap_or(0))
                        .collect();
                    let mut expr =
                        AggregateExpr::new(AggregateFunction::Count, 0, DataType::Int64, "c");
                    expr.args.clone_from(args);
                    let mut acc = Accumulator::new(&expr, true).unwrap();
                    acc.resize(n_groups);
                    acc.update(&groups, cols, &Weights::Const(w)).unwrap();
                    let Kind::Count(got) = &acc.kind else {
                        panic!("not a count");
                    };
                    let mut want = vec![0_i64; n_groups];
                    for (i, &g) in groups.iter().enumerate() {
                        if args
                            .iter()
                            .all(|&c| cols[c].logical_nulls().is_none_or(|n| n.is_valid(i)))
                        {
                            want[g as usize] = want[g as usize].wrapping_add(w);
                        }
                    }
                    assert_eq!(
                        got, &want,
                        "rows {lo}+{len}, args {args:?}, weight {w}, {n_groups} groups"
                    );
                }
            }
        }
    }
}

#[test]
fn pow10_table_equals_the_computed_powers() {
    for p in 0..=38_u8 {
        assert_eq!(pow10(p), 10_i128.pow(u32::from(p)), "10^{p}");
    }
    assert_eq!(pow10(39), pow10(38));
    assert_eq!(pow10(u8::MAX), pow10(38));
}

/// `max_by` over small nested values in many groups: every winner is an owned one-row array, and
/// the projection bounds what the batch makes the accumulator hold (CodeRabbit on #1128).
#[test]
fn max_by_nested_values_stay_within_the_projection() {
    use arrow_array::types::Int32Type;
    use arrow_schema::Field;
    let n = 4096;
    let values: ArrayRef = Arc::new(
        arrow_array::ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..n).map(|i| Some(vec![Some(i32::try_from(i).unwrap())])),
        ),
    );
    let inner = Arc::new(Field::new("x", DataType::Int64, true));
    let structs: ArrayRef = Arc::new(arrow_array::StructArray::from(vec![(
        Arc::clone(&inner),
        Arc::new(arrow_array::Int64Array::from_iter_values(0..4096_i64)) as ArrayRef,
    )]));
    let keys: ArrayRef = Arc::new(arrow_array::Int64Array::from_iter_values(0..4096_i64));
    let groups: Vec<u32> = (0..u32::try_from(n).unwrap()).collect();
    for value in [values, structs] {
        let expr = AggregateExpr::by(
            AggregateFunction::MaxBy,
            (0, 1),
            (value.data_type().clone(), DataType::Int64),
            "x",
        );
        let mut a = Accumulator::new(&expr, true).unwrap();
        let projected = a.projected(n, Some(&value), Some(&keys), false);
        a.resize(n);
        a.update(
            &groups,
            &[Arc::clone(&value), Arc::clone(&keys)],
            &Weights::Const(1),
        )
        .unwrap();
        assert!(
            a.size() <= projected,
            "{}: held {} > projected {projected}",
            value.data_type(),
            a.size()
        );
    }
}

/// `max_by` over nested values takes only each group's last winner of a batch (CodeRabbit on
/// #1128): with keys rising in two interleaved groups the result is each group's last row, and a
/// NULL value of the last winner is NULL.
#[test]
fn max_by_nested_takes_the_last_winner_of_each_group() {
    use arrow_array::types::Int32Type;
    let values: ArrayRef = Arc::new(
        arrow_array::ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(0)]),
            Some(vec![Some(1)]),
            Some(vec![Some(2)]),
            None,
            Some(vec![Some(4)]),
            Some(vec![Some(5)]),
        ]),
    );
    // Group 0 rows 0, 2, 4 (keys 1, 3, 2: row 2 wins); group 1 rows 1, 3, 5 (keys 2, 4, 0: row 3).
    let keys: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3, 4, 2, 0]));
    let groups = [0_u32, 1, 0, 1, 0, 1];
    let expr = AggregateExpr::by(
        AggregateFunction::MaxBy,
        (0, 1),
        (values.data_type().clone(), DataType::Int64),
        "x",
    );
    let mut a = Accumulator::new(&expr, true).unwrap();
    a.resize(2);
    a.update(&groups, &[values, keys], &Weights::Const(1))
        .unwrap();
    let out = a.evaluate(&[0, 1]).unwrap();
    let out = out
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    assert_eq!(
        out.value(0)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap()
            .values(),
        &[2]
    );
    assert!(out.is_null(1));
}

/// `first`, `last` and `any_value` take nested values and keep the whole row (QA3-22): per group
/// the first (or last) row, NULL rows skipped under `ignore_nulls`, partial states merging.
#[test]
fn first_and_last_take_nested_values() {
    use AggregateFunction as F;
    use arrow_array::builder::{Int32Builder, ListBuilder};
    let mut b = ListBuilder::new(Int32Builder::new());
    for row in [Some(vec![1, 2]), None, Some(vec![3]), Some(vec![4, 5, 6])] {
        match row {
            Some(items) => {
                b.values().append_slice(&items);
                b.append(true);
            }
            None => b.append(false),
        }
    }
    let col: ArrayRef = Arc::new(b.finish());
    let t = col.data_type().clone();
    // Group 0: row 0; group 1: row 3; and a NULL-first group 2: rows 1, 2.
    let groups = [0_u32, 2, 2, 1];
    let run = |f: F| {
        let expr = AggregateExpr::new(f, 0, t.clone(), "x");
        let mut acc = Accumulator::new(&expr, true).unwrap();
        acc.resize(3);
        acc.update(&groups, &[Arc::clone(&col)], &Weights::Const(1))
            .unwrap();
        // Through the partial state, as the final phase reads it.
        let state = acc.state(&[0, 1, 2]).unwrap();
        let mut merged = Accumulator::new(&expr, true).unwrap();
        merged.resize(3);
        merged.merge(&[0, 1, 2], &state).unwrap();
        let direct = acc.evaluate(&[0, 1, 2]).unwrap();
        let via = merged.evaluate(&[0, 1, 2]).unwrap();
        assert_eq!(direct.to_data(), via.to_data());
        direct
    };
    let lists = |a: &ArrayRef| -> Vec<Option<Vec<i32>>> {
        a.as_list::<i32>()
            .iter()
            .map(|v| v.map(|v| v.as_primitive::<Int32Type>().values().to_vec()))
            .collect()
    };
    let first = run(F::First {
        ignore_nulls: false,
    });
    assert_eq!(
        lists(&first),
        vec![Some(vec![1, 2]), Some(vec![4, 5, 6]), None]
    );
    let first_skip = run(F::First { ignore_nulls: true });
    assert_eq!(
        lists(&first_skip),
        vec![Some(vec![1, 2]), Some(vec![4, 5, 6]), Some(vec![3])]
    );
    let last = run(F::Last {
        ignore_nulls: false,
    });
    assert_eq!(
        lists(&last),
        vec![Some(vec![1, 2]), Some(vec![4, 5, 6]), Some(vec![3])]
    );
    let any = run(F::AnyValue { ignore_nulls: true });
    assert_eq!(lists(&any)[0], Some(vec![1, 2]));
}

/// `compact_views` keeps the length of a width-0 `FixedSizeList` with no null
/// buffer (`try_new` would rebuild it with no rows).
#[test]
fn compact_views_keeps_a_width_zero_fixed_size_list() {
    use arrow_array::{FixedSizeListArray, StringViewArray};
    use arrow_schema::Field;
    let field = Arc::new(Field::new("item", DataType::Utf8View, true));
    let list = FixedSizeListArray::try_new_with_length(
        field,
        0,
        Arc::new(StringViewArray::from(Vec::<Option<&str>>::new())),
        None,
        3,
    )
    .unwrap();
    let compacted = compact_views(Arc::new(list));
    assert_eq!(compacted.len(), 3);
    assert_eq!(compacted.null_count(), 0);
}

/// The per-row object overhead of a nested value does not grow with the
/// payload the rows share: 1,024 lists (or maps) of 1,024 values each count
/// the same as 1,024 lists of one value.
#[test]
fn nested_overhead_does_not_count_shared_buffers() {
    use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder};
    let lists = |per: i64| -> ArrayRef {
        let mut b = ListBuilder::new(Int64Builder::new());
        for _ in 0..1024 {
            for v in 0..per {
                b.values().append_value(v);
            }
            b.append(true);
        }
        Arc::new(b.finish())
    };
    let maps = |per: i64| -> ArrayRef {
        let mut b = MapBuilder::new(None, Int64Builder::new(), Int64Builder::new());
        for _ in 0..1024 {
            for v in 0..per {
                b.keys().append_value(v);
                b.values().append_value(v);
            }
            b.append(true).unwrap();
        }
        Arc::new(b.finish())
    };
    for (small, big) in [(lists(1), lists(1024)), (maps(1), maps(1024))] {
        assert_eq!(nested_overhead(&big), nested_overhead(&small));
        // Far below the 8 MiB (16 MiB for maps) of values the rows share.
        assert!(
            nested_overhead(&big) < big.get_array_memory_size(),
            "{}",
            nested_overhead(&big)
        );
    }
}

/// A running frame over a nested `first`/`last`/`max_by`/`min`: the snapshots share the group's row (one `Arc`),
/// which is counted once, and a row the group gave up stays counted while snapshots hold it. Shrinking the slots
/// (a streamed window's next batch) stops counting what they held.
#[test]
fn running_snapshots_count_a_shared_nested_row_once() {
    use AggregateFunction as F;
    use arrow_array::builder::{Int32Builder, ListBuilder};
    const ROWS: usize = 200;
    // Row `i`: a list of 1,000 values starting at `i`.
    let mut b = ListBuilder::new(Int32Builder::new());
    for i in 0..ROWS {
        let start = i32::try_from(i).unwrap();
        b.values()
            .append_slice(&(start..start + 1000).collect::<Vec<_>>());
        b.append(true);
    }
    let col: ArrayRef = Arc::new(b.finish());
    let row = arrow_select::take::take(&col, &UInt32Array::from(vec![0_u32]), None)
        .unwrap()
        .get_array_memory_size();
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![7_i64; ROWS]));
    let t = col.data_type().clone();
    let parts = vec![0_u32; ROWS];
    let snaps: Vec<u32> = (1..=u32::try_from(ROWS).unwrap()).collect();
    let run = Running {
        parts: &parts,
        snapshots: &snaps,
    };
    // (aggregate, columns, whether each row replaces the winner)
    let cases: Vec<(AggregateExpr, Vec<ArrayRef>, bool)> = vec![
        (
            AggregateExpr::new(
                F::First {
                    ignore_nulls: false,
                },
                0,
                t.clone(),
                "x",
            ),
            vec![Arc::clone(&col)],
            false,
        ),
        (
            AggregateExpr::new(
                F::Last {
                    ignore_nulls: false,
                },
                0,
                t.clone(),
                "x",
            ),
            vec![Arc::clone(&col)],
            true,
        ),
        // Equal keys: `max_by` keeps the first row... or takes each new one on a tie.
        (
            AggregateExpr::by(F::MaxByKeyFirst, (0, 1), (t.clone(), DataType::Int64), "x"),
            vec![Arc::clone(&col), Arc::clone(&keys)],
            false,
        ),
        (
            AggregateExpr::by(F::MaxBy, (0, 1), (t, DataType::Int64), "x"),
            vec![Arc::clone(&col), Arc::clone(&keys)],
            true,
        ),
    ];
    // A struct `min` of rows ordered by their first field: the first row wins throughout; `max` takes each.
    let text: Vec<String> = (0..ROWS)
        .map(|i| format!("{i:05}{}", "x".repeat(4000)))
        .collect();
    let structs: ArrayRef = Arc::new(arrow_array::StructArray::from(vec![(
        Arc::new(arrow_schema::Field::new("s", DataType::Utf8, false)),
        Arc::new(StringArray::from(text)) as ArrayRef,
    )]));
    let st = structs.data_type().clone();
    let struct_row = arrow_select::take::take(&structs, &UInt32Array::from(vec![0_u32]), None)
        .unwrap()
        .get_buffer_memory_size();
    let mut cases = cases;
    cases.push((
        AggregateExpr::new(F::Min, 0, st.clone(), "x"),
        vec![Arc::clone(&structs)],
        false,
    ));
    cases.push((AggregateExpr::new(F::Max, 0, st, "x"), vec![structs], true));
    for (expr, cols, replaces) in cases {
        let is_struct = matches!(expr.function, F::Min | F::Max);
        let row = if is_struct { struct_row } else { row };
        let name = format!("{:?}", expr.function);
        let mut acc = Accumulator::new(&expr, true).unwrap();
        acc.resize(ROWS + 1);
        let empty = acc.size();
        acc.update_running(&parts, &cols, &run).unwrap();
        let held = acc.size() - empty;
        if replaces {
            // Every snapshot holds a row of its own: all are counted.
            // And counted once: charging the retired rows twice would pass the lower bound.
            assert!(
                held >= ROWS * row && held < ROWS * row * 3 / 2,
                "{name}: {held} for {ROWS} rows of {row}"
            );
        } else {
            assert!(held < 2 * row, "{name}: {held} for one shared row of {row}");
        }
        // Each snapshot still reads its row.
        let out = acc.evaluate(&snaps).unwrap();
        let firsts: Vec<i32> = (0..ROWS)
            .map(|i| {
                if is_struct {
                    let s = out.as_struct().column(0).as_string::<i32>().value(i);
                    s[..5].parse().unwrap()
                } else {
                    out.as_list::<i32>()
                        .value(i)
                        .as_primitive::<Int32Type>()
                        .value(0)
                }
            })
            .collect();
        let want: Vec<i32> = (0..ROWS)
            .map(|i| {
                if replaces {
                    i32::try_from(i).unwrap()
                } else {
                    0
                }
            })
            .collect();
        assert_eq!(firsts, want, "{name}");
        // A streamed window drops its snapshot slots: only the partition's row is left.
        // (`size` counts the vectors' capacity, which shrinking keeps.)
        drop(out);
        let mut fresh = Accumulator::new(&expr, true).unwrap();
        fresh.resize(ROWS + 1);
        fresh.resize(0);
        acc.resize(1);
        let left = acc.size() - fresh.size();
        assert!(
            (row..2 * row).contains(&left),
            "{name}: {left} left for one row of {row}"
        );
        acc.resize(0);
        assert_eq!(acc.size(), fresh.size(), "{name}");
    }
}

/// A nested `first`/`last` that keeps one row per group holds a one-row
/// array per group whose buffers each take at least Arrow's 64-byte
/// allocation: `projected` covers that retained size.
#[test]
fn projected_covers_nested_values_kept_one_row_per_group() {
    use AggregateFunction as F;
    use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder};
    let rows = 1024_usize;
    let mut lists = ListBuilder::new(Int64Builder::new());
    let mut maps = MapBuilder::new(None, Int64Builder::new(), Int64Builder::new());
    for v in 0..i64::try_from(rows).unwrap() {
        lists.values().append_value(v);
        lists.append(true);
        maps.keys().append_value(v);
        maps.values().append_value(v);
        maps.append(true).unwrap();
    }
    let lists: ArrayRef = Arc::new(lists.finish());
    let maps: ArrayRef = Arc::new(maps.finish());
    let groups: Vec<u32> = (0..u32::try_from(rows).unwrap()).collect();
    for col in [lists, maps] {
        for f in [
            F::First {
                ignore_nulls: false,
            },
            F::Last {
                ignore_nulls: false,
            },
        ] {
            let expr = AggregateExpr::new(f, 0, col.data_type().clone(), "x");
            let mut acc = Accumulator::new(&expr, true).unwrap();
            let projected = acc.projected(rows, Some(&col), None, false);
            acc.resize(rows);
            acc.update(&groups, std::slice::from_ref(&col), &Weights::Const(1))
                .unwrap();
            assert!(
                projected >= acc.size(),
                "{}: projected {projected} < retained {}",
                col.data_type(),
                acc.size()
            );
        }
    }
}
