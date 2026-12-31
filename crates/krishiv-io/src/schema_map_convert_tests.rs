// SPDX-License-Identifier: Apache-2.0
//! The value conversions a file batch goes through ([`super::convert`], [`super::cast_leaf`]) and
//! the re-typing of a pushed literal ([`super::retype`]).

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
use arrow_array::types::Float64Type;
use arrow_array::{
    Date32Array, Decimal128Array, DurationMicrosecondArray, FixedSizeListArray, Float32Array,
    Int8Array, Int16Array, Int32Array, Int64Array, IntervalYearMonthArray, TimestampSecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};

use super::*;
use crate::request::CmpOp;

fn cast(array: impl Array + 'static, to: &DataType) -> Result<ArrayRef> {
    cast_leaf(&(Arc::new(array) as ArrayRef), to)
}

fn ints(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn item(dt: DataType) -> FieldRef {
    Arc::new(Field::new("item", dt, true))
}

/// What `retype` made of a literal, as text.
fn typed(value: &ScalarValue, t: &DataType, f: &DataType, op: CmpOp) -> String {
    match retype(value, t, f, op) {
        Some(Retyped::Exact(v)) => format!("{v:?}"),
        Some(Retyped::Always) => "always".to_owned(),
        Some(Retyped::Never) => "never".to_owned(),
        None => "not pushed".to_owned(),
    }
}

#[test]
fn an_integer_literal_outside_the_file_type_makes_the_comparison_constant() {
    let (t, f) = (DataType::Int64, DataType::Int8);
    for (op, below, above) in [
        (CmpOp::Eq, "never", "never"),
        (CmpOp::NotEq, "always", "always"),
        (CmpOp::Lt, "never", "always"),
        (CmpOp::LtEq, "never", "always"),
        (CmpOp::Gt, "always", "never"),
        (CmpOp::GtEq, "always", "never"),
    ] {
        assert_eq!(
            typed(&ScalarValue::Int64(-200), &t, &f, op),
            below,
            "{op:?}"
        );
        assert_eq!(typed(&ScalarValue::Int64(200), &t, &f, op), above, "{op:?}");
    }
    for (value, want) in [
        (ScalarValue::Int8(7), "Int8(7)"),
        (ScalarValue::Int16(7), "Int8(7)"),
        (ScalarValue::Int32(7), "Int8(7)"),
    ] {
        assert_eq!(typed(&value, &t, &f, CmpOp::Eq), want);
    }
}

#[test]
fn a_double_literal_is_pushed_only_as_far_as_the_file_type_can_say() {
    let t = DataType::Float64;
    let x = ScalarValue::Float64;
    let float = DataType::Float32;
    assert_eq!(typed(&x(0.5), &t, &float, CmpOp::Eq), "Float32(0.5)");
    assert_eq!(typed(&x(0.1), &t, &float, CmpOp::Eq), "never");
    assert_eq!(typed(&x(0.1), &t, &float, CmpOp::NotEq), "always");
    assert_eq!(typed(&x(0.1), &t, &float, CmpOp::Lt), "not pushed");
    assert_eq!(typed(&x(f64::NAN), &t, &float, CmpOp::Eq), "not pushed");
    let int = DataType::Int32;
    assert_eq!(typed(&x(3.0), &t, &int, CmpOp::Eq), "Int32(3)");
    assert_eq!(typed(&x(3.5), &t, &int, CmpOp::Eq), "never");
    assert_eq!(typed(&x(f64::INFINITY), &t, &int, CmpOp::Lt), "not pushed");
}

#[test]
fn a_decimal_literal_is_rescaled_to_the_file_type() {
    let t = DataType::Decimal128(20, 4);
    let d = |unscaled: i128| ScalarValue::Decimal128 {
        unscaled,
        precision: 20,
        scale: 4,
    };
    let f = DataType::Decimal128(5, 2);
    assert!(typed(&d(12_300), &t, &f, CmpOp::Eq).contains("123"));
    assert_eq!(typed(&d(12_301), &t, &f, CmpOp::Eq), "never");
    assert_eq!(typed(&d(100_000_000), &t, &f, CmpOp::Lt), "always");
    assert_eq!(typed(&d(-100_000_000), &t, &f, CmpOp::Lt), "never");
    assert_eq!(
        typed(&d(30_000), &t, &DataType::Int32, CmpOp::Eq),
        "Int32(3)"
    );
    assert_eq!(
        typed(&d(30_000), &t, &DataType::Utf8, CmpOp::Eq),
        "not pushed"
    );
}

#[test]
fn a_timestamp_literal_is_a_date_only_at_midnight() {
    let t = DataType::Timestamp(TimeUnit::Microsecond, None);
    let f = DataType::Date32;
    let at = ScalarValue::TimestampMicros;
    assert_eq!(typed(&at(172_800_000_000), &t, &f, CmpOp::Eq), "Date32(2)");
    assert_eq!(typed(&at(1), &t, &f, CmpOp::Eq), "never");
    assert_eq!(
        typed(&ScalarValue::Int32(1), &t, &f, CmpOp::Eq),
        "not pushed"
    );
}

#[test]
fn a_stored_interval_reads_as_its_integer_and_back() {
    let months = DataType::Interval(IntervalUnit::YearMonth);
    let micros = DataType::Duration(TimeUnit::Microsecond);
    let got = cast(IntervalYearMonthArray::from(vec![14]), &DataType::Int32).unwrap();
    assert_eq!(got.as_primitive::<Int32Type>().value(0), 14);
    let got = cast(DurationMicrosecondArray::from(vec![5]), &DataType::Int64).unwrap();
    assert_eq!(got.as_primitive::<Int64Type>().value(0), 5);
    for source in [
        Arc::new(Int8Array::from(vec![14])) as ArrayRef,
        Arc::new(Int16Array::from(vec![14])),
        Arc::new(Int32Array::from(vec![14])),
    ] {
        let got = cast_leaf(&source, &months).unwrap();
        assert_eq!(got.as_primitive::<IntervalYearMonthType>().value(0), 14);
    }
    let got = cast(Int64Array::from(vec![5]), &micros).unwrap();
    assert_eq!(got.as_primitive::<DurationMicrosecondType>().value(0), 5);
}

#[test]
fn strings_and_binaries_move_between_their_representations() {
    let strings: [ArrayRef; 3] = [
        Arc::new(StringArray::from(vec![Some("a"), None])),
        Arc::new(LargeStringArray::from(vec![Some("a"), None])),
        Arc::new(StringViewArray::from(vec![Some("a"), None])),
    ];
    let binaries: [ArrayRef; 3] = [
        Arc::new(BinaryArray::from(vec![Some(&b"a"[..]), None])),
        Arc::new(LargeBinaryArray::from(vec![Some(&b"a"[..]), None])),
        Arc::new(BinaryViewArray::from(vec![Some(&b"a"[..]), None])),
    ];
    for family in [&strings, &binaries] {
        for from in family {
            for to in family {
                let got = cast_leaf(from, to.data_type()).unwrap();
                assert_eq!(got.to_data(), to.to_data());
            }
            assert!(cast_leaf(from, &DataType::Int32).is_err());
        }
    }
}

#[test]
fn a_timestamp_takes_the_tables_zone_label_in_every_unit() {
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        let seconds: ArrayRef = Arc::new(TimestampSecondArray::from(vec![1]));
        let source = arrow_array::make_array(
            seconds
                .to_data()
                .into_builder()
                .data_type(DataType::Timestamp(unit, None))
                .build()
                .unwrap(),
        );
        let to = DataType::Timestamp(unit, Some("UTC".into()));
        let got = cast_leaf(&source, &to).unwrap();
        assert_eq!(got.data_type(), &to);
    }
}

#[test]
fn dates_floats_and_decimals_widen_or_overflow() {
    let ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
    let got = cast(Date32Array::from(vec![Some(1), None]), &ntz).unwrap();
    let got = got.as_primitive::<TimestampMicrosecondType>();
    assert_eq!((got.value(0), got.is_null(1)), (86_400_000_000, true));
    let err = cast(Date32Array::from(vec![i32::MAX]), &ntz).unwrap_err();
    assert!(err.to_string().contains("CAST_OVERFLOW"), "{err}");
    let got = cast(Float32Array::from(vec![0.5]), &DataType::Float64).unwrap();
    assert!((got.as_primitive::<Float64Type>().value(0) - 0.5).abs() < f64::EPSILON);

    let decimal = |v: i128| {
        Decimal128Array::from(vec![Some(v), None])
            .with_precision_and_scale(10, 2)
            .unwrap()
    };
    for to in [DataType::Decimal64(18, 4), DataType::Decimal128(20, 4)] {
        let got = cast(decimal(125), &to).unwrap();
        assert_eq!(got.data_type(), &to);
        assert!(got.is_null(1));
    }
    for to in [DataType::Decimal64(18, 4), DataType::Decimal128(38, 4)] {
        let err = cast(decimal(i128::MAX / 2), &to).unwrap_err();
        assert!(err.to_string().contains("CAST_OVERFLOW"), "{err}");
    }
    // A decimal reads as an integer only as Parquet's INT32 or INT64 carried
    // form; the rules refuse it everywhere else, before `cast_leaf` runs.
    let file = DataType::Decimal128(10, 2);
    assert!(!widening(&file, &DataType::Int32));
    for carrier in [None, Some(CARRIER_INT64), Some(CARRIER_BYTES)] {
        assert!(!parquet_castable(&file, carrier, &DataType::Int32));
    }
}

#[test]
fn an_integer_widens_or_is_checked_as_it_narrows() {
    let got = cast(Int32Array::from(vec![Some(3), None]), &DataType::Int16).unwrap();
    assert_eq!(got.as_primitive::<Int16Type>().value(0), 3);
    assert!(got.is_null(1));
    let got = cast(Int64Array::from(vec![3]), &DataType::Int32).unwrap();
    assert_eq!(got.as_primitive::<Int32Type>().value(0), 3);
    for to in [
        DataType::Int64,
        DataType::Float64,
        DataType::Decimal64(12, 2),
        DataType::Decimal128(30, 2),
    ] {
        for source in [
            Arc::new(Int8Array::from(vec![3])) as ArrayRef,
            Arc::new(Int16Array::from(vec![3])),
        ] {
            assert_eq!(cast_leaf(&source, &to).unwrap().data_type(), &to);
        }
    }
    let err = cast(Int32Array::from(vec![1000]), &DataType::Int8).unwrap_err();
    assert!(err.to_string().contains("CAST_OVERFLOW"), "{err}");
    assert!(cast(Int32Array::from(vec![1]), &DataType::Boolean).is_err());
    assert!(cast(Float32Array::from(vec![1.0]), &DataType::Int32).is_err());
}

#[test]
fn a_vector_column_reads_as_a_list_with_empty_null_rows() {
    let vectors = |nulls: Option<NullBuffer>| {
        Arc::new(FixedSizeListArray::new(
            item(DataType::Int32),
            2,
            ints(&[Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)]),
            nulls,
        )) as ArrayRef
    };
    let to = DataType::List(item(DataType::Int64));
    let conv = Conv::List(Box::new(Conv::Cast));
    let got = convert(&vectors(None), &conv, &to).unwrap();
    assert_eq!(got.as_list::<i32>().value_offsets(), [0, 2, 4, 6]);
    let nulls = NullBuffer::from(vec![true, false, true]);
    let got = convert(&vectors(Some(nulls)), &conv, &to).unwrap();
    let got = got.as_list::<i32>();
    assert_eq!(got.value_offsets(), [0, 2, 2, 4]);
    assert!(got.is_null(1));
    let values = got.values().as_primitive::<Int64Type>();
    assert_eq!(values.values().to_vec(), [1, 2, 5, 6]);
}

#[test]
fn nested_values_are_rebuilt_with_the_tables_field_types() {
    let list: ArrayRef = Arc::new(ListArray::new(
        item(DataType::Int32),
        OffsetBuffer::from_lengths([2]),
        ints(&[Some(1), None]),
        None,
    ));
    let large: ArrayRef = Arc::new(LargeListArray::new(
        item(DataType::Int32),
        OffsetBuffer::from_lengths([2]),
        ints(&[Some(1), None]),
        None,
    ));
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_value(1);
    map.append(true).unwrap();
    let map: ArrayRef = Arc::new(map.finish());
    let fields = Fields::from(vec![
        Field::new("l", list.data_type().clone(), true),
        Field::new("m", map.data_type().clone(), true),
    ]);
    let both: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::clone(&list), Arc::clone(&map)],
        None,
    ));
    // The identity conversion of each nested type, taken when the types differ only by name.
    for (array, to) in [
        (
            &list,
            DataType::List(Arc::new(Field::new("e", DataType::Int32, true))),
        ),
        (
            &large,
            DataType::LargeList(Arc::new(Field::new("e", DataType::Int32, true))),
        ),
    ] {
        let got = convert(array, &Conv::Same, &to).unwrap();
        assert_eq!(got.data_type(), &to);
    }
    for array in [&map, &both] {
        let got = convert(array, &same_conv(array.data_type()), array.data_type()).unwrap();
        assert_eq!(got.to_data(), array.to_data());
    }

    // A conversion that does not fit the array or the target is an internal error, not a panic.
    let plain = ints(&[Some(1)]);
    let elem = Conv::List(Box::new(Conv::Same));
    let kv = Conv::Map(Box::new(Conv::Same), Box::new(Conv::Same));
    let ts = DataType::Timestamp(TimeUnit::Nanosecond, None);
    for (conv, to) in [
        (Conv::FloorNanos(10), DataType::Int32),
        (Conv::FloorNanos(10), ts),
        (Conv::Struct(vec![]), DataType::Int32),
        (Conv::Struct(vec![]), both.data_type().clone()),
        (elem.clone(), DataType::Int32),
        (elem.clone(), list.data_type().clone()),
        (elem, large.data_type().clone()),
        (kv.clone(), DataType::Int32),
        (kv, map.data_type().clone()),
    ] {
        assert!(convert(&plain, &conv, &to).is_err(), "{conv:?} to {to}");
    }
}

#[test]
fn a_long_read_as_int_is_null_out_of_range() {
    let longs: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), Some(1 << 32 | 1), None]));
    let out = convert(&longs, &Conv::LongAsInt, &DataType::Int32).expect("converts");
    assert_eq!(&out, &ints(&[Some(5), None, None]));
}
