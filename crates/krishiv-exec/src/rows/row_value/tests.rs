// SPDX-License-Identifier: Apache-2.0
//! `RowValue v1` goldens (design `0.4-M1-incrementalization.md` §3.1): fixed bytes for small rows, a snapshot of
//! one row per Arrow type the engine maps, and round trips.

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::types::{Int32Type, IntervalMonthDayNanoType};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array,
    DurationMicrosecondArray, FixedSizeListArray, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, IntervalYearMonthArray,
    LargeStringArray, ListArray, NullArray, StringArray, StringViewArray, StructArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Fields};
use krishiv_types::DataType as SparkType;

use super::*;

fn encode(columns: &[ArrayRef], row: usize) -> Vec<u8> {
    let mut out = Vec::new();
    encode_row(columns, row, &mut out).expect("encodes");
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn fields_of(columns: &[ArrayRef]) -> Fields {
    columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
        .collect()
}

/// Every row of `columns` encoded, decoded and compared with the input.
fn assert_round_trip(columns: &[ArrayRef]) {
    let rows = columns.first().map_or(0, Array::len);
    let encoded: Vec<Vec<u8>> = (0..rows).map(|r| encode(columns, r)).collect();
    let slices: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
    let fields = fields_of(columns);
    let decoded = decode_rows(&fields, &slices).expect("decodes");
    // The body is the row without its format byte.
    let bodies: Vec<Vec<u8>> = (0..rows)
        .map(|row| {
            let mut body = Vec::new();
            encode_row_body(columns, row, &mut body).expect("encodes");
            assert_eq!(body, encoded[row][1..]);
            body
        })
        .collect();
    let bodies: Vec<&[u8]> = bodies.iter().map(Vec::as_slice).collect();
    let from_bodies = decode_row_bodies(&fields, &bodies).expect("decodes");
    for (one, other) in decoded.iter().zip(&from_bodies) {
        assert_eq!(one.to_data(), other.to_data());
    }
    for (index, (want, got)) in columns.iter().zip(&decoded).enumerate() {
        assert_eq!(
            want.to_data(),
            got.to_data(),
            "column {index} ({})",
            want.data_type()
        );
    }
}

#[test]
fn small_rows_have_fixed_bytes() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(7), None])),
        Arc::new(StringArray::from(vec![Some("ab"), Some("")])),
        Arc::new(BooleanArray::from(vec![Some(true), None])),
    ];
    // 01 | bitmap 00 | i32 7 LE | len 2 "ab" | bool 1
    assert_eq!(
        hex(&encode(&columns, 0)),
        "0100070000000200000061620".to_owned() + "1"
    );
    // 01 | bitmap 0b101 (c0, c2 NULL) | len 0 ""
    assert_eq!(hex(&encode(&columns, 1)), "010500000000");
    assert_round_trip(&columns);
}

#[test]
fn floats_keep_their_bits() {
    let nan_payload = f64::from_bits(0x7ff8_0000_dead_beef);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::from(vec![-0.0, nan_payload])),
        Arc::new(Float32Array::from(vec![
            -0.0_f32,
            f32::from_bits(0x7fc0_0001),
        ])),
    ];
    assert_eq!(
        hex(&encode(&columns, 0)),
        "01000000000000000080".to_owned() + "00000080"
    );
    assert_eq!(
        hex(&encode(&columns, 1)),
        "0100efbeadde0000f87f".to_owned() + "0100c07f"
    );
    assert_round_trip(&columns);
}

#[test]
fn nested_values_have_fixed_bytes() {
    // array<int> [1, NULL], then [] , then NULL
    let mut list = ListBuilder::new(Int32Builder::new());
    list.append_value([Some(1), None]);
    list.append_value(std::iter::empty::<Option<i32>>());
    list.append_null();
    let list: ArrayRef = Arc::new(list.finish());
    // 01 | 00 | count 2 | bitmap 0b10 | 1
    assert_eq!(
        hex(&encode(std::slice::from_ref(&list), 0)),
        "01000200000002".to_owned() + "01000000"
    );
    assert_eq!(hex(&encode(std::slice::from_ref(&list), 1)), "010000000000");
    assert_eq!(hex(&encode(std::slice::from_ref(&list), 2)), "0101");

    // map<string,int> {"k": NULL}
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_null();
    map.append(true).expect("map row");
    let map: ArrayRef = Arc::new(map.finish());
    // 01 | 00 | count 1 | keys: bitmap 00, len 1 "k" | values: bitmap 01
    assert_eq!(
        hex(&encode(std::slice::from_ref(&map), 0)),
        "010001000000000100000".to_owned() + "06b01"
    );

    // struct<a:int, b:string> {a: NULL, b: "x"}
    let strukt: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![None])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("b", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
        ),
    ]));
    // 01 | 00 | struct bitmap 01 | len 1 "x"
    assert_eq!(
        hex(&encode(std::slice::from_ref(&strukt), 0)),
        "0100010100000078"
    );
    assert_round_trip(&[list]);
    assert_round_trip(&[map]);
    assert_round_trip(&[strukt]);
}

/// One column per Arrow type `krishiv_types::DataType::to_arrow` produces, three rows: values, NULLs, edge values.
fn every_mapped_type() -> Vec<ArrayRef> {
    let spark = |t: SparkType| t.to_arrow();
    let ts_tz = spark(SparkType::Timestamp);
    let ts_nanos = spark(SparkType::TimestampNanos { precision: 9 });
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(NullArray::new(3)),
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        Arc::new(Int8Array::from(vec![Some(-1), None, Some(i8::MIN)])),
        Arc::new(Int16Array::from(vec![Some(-2), None, Some(i16::MAX)])),
        Arc::new(Int32Array::from(vec![Some(-3), None, Some(i32::MIN)])),
        Arc::new(Int64Array::from(vec![Some(-4), None, Some(i64::MAX)])),
        Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-0.0)])),
        Arc::new(Float64Array::from(vec![Some(2.5), None, Some(f64::NAN)])),
        Arc::new(StringViewArray::from(vec![
            Some("a string longer than twelve"),
            None,
            Some(""),
        ])),
        Arc::new(BinaryViewArray::from(vec![
            Some(&b"\x00\xff"[..]),
            None,
            Some(&b""[..]),
        ])),
        Arc::new(
            Decimal64Array::from(vec![Some(12_345), None, Some(-1)])
                .with_precision_and_scale(10, 2)
                .expect("decimal64"),
        ),
        Arc::new(
            Decimal128Array::from(vec![Some(i128::MAX / 3), None, Some(-1)])
                .with_precision_and_scale(38, 10)
                .expect("decimal128"),
        ),
        Arc::new(Date32Array::from(vec![Some(19_000), None, Some(-1)])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), None, Some(-1)])
                .with_data_type(ts_tz),
        ),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(1),
            None,
            Some(i64::MIN),
        ])),
        Arc::new(
            TimestampNanosecondArray::from(vec![Some(1), None, Some(-1)]).with_data_type(ts_nanos),
        ),
        Arc::new(TimestampNanosecondArray::from(vec![Some(2), None, Some(0)])),
        Arc::new(Time64NanosecondArray::from(vec![
            Some(86_399_999_999_999),
            None,
            Some(0),
        ])),
        Arc::new(IntervalYearMonthArray::from(vec![Some(14), None, Some(-1)])),
        Arc::new(DurationMicrosecondArray::from(vec![
            Some(90_000_000),
            None,
            Some(-1),
        ])),
        Arc::new(IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNanoType::make_value(1, 2, 3)),
            None,
            Some(IntervalMonthDayNanoType::make_value(-1, 0, i64::MIN)),
        ])),
        Arc::new(LargeStringArray::from(vec![Some("large"), None, Some("")])),
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            None,
            Some(vec![]),
        ])),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2)]),
                None,
                Some(vec![None, Some(3)]),
            ],
            2,
        )),
    ];
    // The struct carriers: calendar interval, spatial, variant, and a user struct.
    for spark_type in [SparkType::CalendarInterval, SparkType::Variant] {
        let DataType::Struct(fields) = spark_type.to_arrow() else {
            panic!("{spark_type:?} is an Arrow struct");
        };
        columns.push(struct_of(&fields));
    }
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("a");
    map.values().append_value(1);
    map.keys().append_value("b");
    map.values().append_null();
    map.append(true).expect("map row");
    map.append(false).expect("map row");
    map.append(true).expect("map row");
    columns.push(Arc::new(map.finish()));
    columns
}

/// Three rows of a struct whose fields are binary, integer or interval typed (the struct carriers), the middle
/// row NULL.
fn struct_of(fields: &Fields) -> ArrayRef {
    let children: Vec<ArrayRef> = fields
        .iter()
        .map(|f| -> ArrayRef {
            match f.data_type() {
                DataType::Int32 => Arc::new(Int32Array::from(vec![1, 0, -1])),
                DataType::Int64 => Arc::new(Int64Array::from(vec![1, 0, -1])),
                DataType::Binary => Arc::new(arrow_array::BinaryArray::from(vec![
                    &b"\x01\x02"[..],
                    b"",
                    b"",
                ])),
                DataType::BinaryView => {
                    Arc::new(BinaryViewArray::from(vec![&b"\x01\x02"[..], b"", b""]))
                }
                other => panic!("struct carrier field type {other} not covered by the test"),
            }
        })
        .collect();
    let nulls = arrow_buffer::NullBuffer::from(vec![true, false, true]);
    Arc::new(StructArray::try_new(fields.clone(), children, Some(nulls)).expect("struct"))
}

#[test]
fn every_mapped_type_round_trips() {
    assert_round_trip(&every_mapped_type());
}

#[test]
fn every_mapped_type_golden() {
    let columns = every_mapped_type();
    let rows: Vec<String> = (0..3)
        .map(|row| {
            let types: Vec<String> = columns.iter().map(|c| c.data_type().to_string()).collect();
            format!(
                "row {row} [{}]\n{}",
                types.len(),
                hex(&encode(&columns, row))
            )
        })
        .collect();
    insta::assert_snapshot!(rows.join("\n"));
}

#[test]
fn every_column_null_is_bitmap_only() {
    let columns: Vec<ArrayRef> = (0..9)
        .map(|_| Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef)
        .collect();
    assert_eq!(hex(&encode(&columns, 0)), "01ff01");
    assert_round_trip(&columns);
}

#[test]
fn sliced_arrays_encode_their_own_rows() {
    let full: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1)]),
        Some(vec![Some(2), Some(3)]),
    ]));
    assert_eq!(encode(&[full.slice(1, 2)], 0), encode(&[full], 1));
    assert_eq!(encode(&[list.slice(1, 1)], 0), encode(&[list], 1));
}

#[test]
fn bad_values_are_errors_not_panics() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![7])),
        Arc::new(StringArray::from(vec!["ab"])),
    ];
    let good = encode(&columns, 0);
    let fields = fields_of(&columns);
    for cut in 0..good.len() {
        assert!(
            matches!(
                decode_rows(&fields, &[&good[..cut]]),
                Err(RowValueError::Truncated)
            ),
            "cut at {cut}"
        );
    }
    let mut trailing = good.clone();
    trailing.push(0);
    assert!(matches!(
        decode_rows(&fields, &[&trailing]),
        Err(RowValueError::Trailing(1))
    ));
    let mut version = good.clone();
    version[0] = 0x02;
    assert!(matches!(
        decode_rows(&fields, &[&version]),
        Err(RowValueError::UnknownVersion(2))
    ));
    let mut not_utf8 = good;
    let last = not_utf8.len() - 1;
    not_utf8[last] = 0xff;
    assert!(matches!(
        decode_rows(&fields, &[&not_utf8]),
        Err(RowValueError::NotUtf8)
    ));
    let null_field: Fields = vec![Field::new("n", DataType::Null, true)].into();
    assert!(matches!(
        decode_rows(&null_field, &[&[1, 0]]),
        Err(RowValueError::Corrupt(_))
    ));
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let dict_field: Fields = vec![Field::new("d", dictionary, true)].into();
    assert!(matches!(
        decode_rows(&dict_field, &[]),
        Err(RowValueError::Unsupported(_))
    ));
}

#[test]
fn fixed_size_list_counts_that_cancel_out_are_corrupt() {
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let fields: Fields = vec![Field::new("l", DataType::FixedSizeList(item, 2), true)].into();
    // Two rows of `[1 ..]` and `[3 ..]` elements: 4 in all, as two rows of 2 would have.
    let one: &[u8] = &[0x01, 0, 1, 0, 0, 0, 0, 7, 0, 0, 0];
    let three: &[u8] = &[0x01, 0, 3, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0];
    assert!(matches!(
        decode_rows(&fields, &[one, three]),
        Err(RowValueError::Corrupt(_))
    ));
}

#[test]
fn a_set_padding_bit_is_corrupt() {
    // One int column: bitmap byte 0x00 is a valid row, 0x02 sets padding bit 1 (only bit 0 is a column).
    let fields: Fields = vec![Field::new("i", DataType::Int32, true)].into();
    assert!(decode_rows(&fields, &[&[0x01, 0x00, 7, 0, 0, 0]]).is_ok());
    for padding in [0x02_u8, 0x80] {
        assert!(
            matches!(
                decode_rows(&fields, &[&[0x01, padding, 7, 0, 0, 0]]),
                Err(RowValueError::Corrupt(_))
            ),
            "row bitmap {padding:#04x}"
        );
    }
    // A list of three NULL elements: element bitmap 0x07; 0x0f sets padding bit 3.
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let list: Fields = vec![Field::new("l", DataType::List(item), true)].into();
    assert!(decode_rows(&list, &[&[0x01, 0x00, 3, 0, 0, 0, 0x07]]).is_ok());
    assert!(matches!(
        decode_rows(&list, &[&[0x01, 0x00, 3, 0, 0, 0, 0x0f]]),
        Err(RowValueError::Corrupt(_))
    ));
    // Eight columns fill the byte: no padding to check.
    let eight: Fields = (0..8)
        .map(|i| Field::new(format!("c{i}"), DataType::Int32, true))
        .collect();
    assert!(decode_rows(&eight, &[&[0x01, 0xff]]).is_ok());
}

#[test]
fn an_undecodable_value_is_state_corrupt() {
    let error = RowValueError::UnknownVersion(2).into_state_corrupt(3, "out", 17);
    assert_eq!(
        error.error_class(),
        krishiv_common::error::ErrorClass::KrishivIvmStateCorrupt
    );
    assert_eq!(error.sql_state(), Some("XX001"));
    let text = error.to_string();
    for part in ["out", "operator 3", "key group 17", "0x02"] {
        assert!(text.contains(part), "{part} in {text}");
    }
}
