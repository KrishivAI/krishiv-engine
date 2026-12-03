// SPDX-License-Identifier: Apache-2.0
//! `cast_leaf` over every carrier of the type changes a Parquet read accepts: the values keep
//! their physical meaning whichever Arrow width holds them.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, DurationMicrosecondType, Int64Type, IntervalYearMonthType};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Decimal32Array, Decimal64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray,
};
use arrow_schema::{DataType as D, IntervalUnit, TimeUnit};

use super::{binary_of, cast_leaf, physical};

#[test]
fn integers_read_as_intervals_and_dates() {
    let ym = D::Interval(IntervalUnit::YearMonth);
    let ints: [ArrayRef; 3] = [
        Arc::new(Int8Array::from(vec![Some(14), None])),
        Arc::new(Int16Array::from(vec![Some(14), None])),
        Arc::new(Int32Array::from(vec![Some(14), None])),
    ];
    for a in ints {
        let months = cast_leaf(&a, &ym).unwrap();
        let months = months.as_primitive::<IntervalYearMonthType>();
        assert_eq!(
            (months.value(0), months.is_null(1)),
            (14, true),
            "{}",
            a.data_type()
        );
        let days = cast_leaf(&a, &D::Date32).unwrap();
        assert_eq!(days.as_primitive::<Date32Type>().value(0), 14);
    }
    let micros: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let out = cast_leaf(&micros, &D::Duration(TimeUnit::Microsecond)).unwrap();
    assert_eq!(out.as_primitive::<DurationMicrosecondType>().value(0), 7);
}

#[test]
fn strings_and_binaries_read_as_each_other_at_every_width() {
    let texts: [ArrayRef; 3] = [
        Arc::new(StringArray::from(vec![Some("a"), None])),
        Arc::new(LargeStringArray::from(vec![Some("a"), None])),
        Arc::new(StringViewArray::from(vec![Some("a"), None])),
    ];
    let binaries: [ArrayRef; 3] = [
        Arc::new(BinaryArray::from(vec![Some(&b"a"[..]), None])),
        Arc::new(LargeBinaryArray::from(vec![Some(&b"a"[..]), None])),
        Arc::new(BinaryViewArray::from(vec![Some(&b"a"[..]), None])),
    ];
    for text in &texts {
        for binary in &binaries {
            let as_binary = cast_leaf(text, binary.data_type()).unwrap();
            assert_eq!(&as_binary, binary, "{}", text.data_type());
            let as_text = cast_leaf(binary, text.data_type()).unwrap();
            assert_eq!(&as_text, text, "{}", binary.data_type());
        }
    }
    let bad: ArrayRef = Arc::new(BinaryArray::from(vec![&[0xff_u8][..]]));
    let err = cast_leaf(&bad, &D::Utf8View).unwrap_err();
    assert_eq!(err.error_class().name(), "INVALID_UTF8_STRING", "{err}");
}

#[test]
fn a_narrow_decimal_reads_as_its_unscaled_digits() {
    let decimals: [ArrayRef; 2] = [
        Arc::new(
            Decimal32Array::from(vec![Some(1234), None])
                .with_precision_and_scale(9, 2)
                .unwrap(),
        ),
        Arc::new(
            Decimal64Array::from(vec![Some(1234), None])
                .with_precision_and_scale(18, 2)
                .unwrap(),
        ),
    ];
    for a in decimals {
        let out = cast_leaf(&a, &D::Int64).unwrap();
        let out = out.as_primitive::<Int64Type>();
        assert_eq!(
            (out.value(0), out.is_null(1)),
            (1234, true),
            "{}",
            a.data_type()
        );
    }
}

#[test]
fn a_target_the_helpers_cannot_build_is_an_internal_error() {
    assert!(binary_of(vec![None], &D::Int32).is_err());
    assert!(physical([None].into_iter(), &D::Utf8).is_err());
}
