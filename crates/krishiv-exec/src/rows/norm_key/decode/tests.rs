// SPDX-License-Identifier: Apache-2.0
//! Every key type reads back from its `norm v1` bytes, and damaged bytes are an error.

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, MapBuilder, MapFieldNames, StringViewBuilder};
use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal64Array, Decimal128Array,
    DurationMicrosecondArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, IntervalYearMonthArray, ListArray, StringViewArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use krishiv_types::{DataType, parse_data_type};

use super::*;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

/// `values` as a list column of `t`, cut at `lengths`, with NULL where `valid` is false.
fn list(t: &DataType, values: ArrayRef, lengths: &[usize], valid: &[bool]) -> ArrayRef {
    let ArrowType::List(element) = t.to_arrow() else {
        panic!("{t} is no array");
    };
    let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());
    let nulls = Some(NullBuffer::from(valid.to_vec()));
    Arc::new(ListArray::new(element, offsets, values, nulls))
}

/// A struct column of `t`, with NULL where `valid` is false.
fn structs(t: &DataType, parts: Vec<ArrayRef>, valid: &[bool]) -> ArrayRef {
    let ArrowType::Struct(fields) = t.to_arrow() else {
        panic!("{t} is no struct");
    };
    let nulls = Some(NullBuffer::from(valid.to_vec()));
    Arc::new(StructArray::new(fields, parts, nulls))
}

/// A column of four rows, one of them NULL, of every type a key can have.
fn columns() -> Vec<(DataType, ArrayRef)> {
    let text = StringViewArray::from(vec![
        Some(""),
        Some("a\0b"),
        None,
        Some("a longer text, \u{e9}"),
    ]);
    let text: ArrayRef = Arc::new(text);
    let bytes: [Option<&[u8]>; 4] = [Some(b""), Some(b"\0\xff\0\x01"), None, Some(b"\0")];
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(i32::MIN),
        None,
        Some(-1),
        Some(i32::MAX),
    ]));
    let times = vec![Some(-1), None, Some(0), Some(1_800_000_000_000_001)];
    let zoned =
        TimestampMicrosecondArray::from(times.clone()).with_data_type(ty("timestamp").to_arrow());
    let small = Decimal64Array::from(vec![Some(-1_234_567_890), Some(1), None, Some(0)])
        .with_data_type(ty("decimal(10,2)").to_arrow());
    let most = 10_i128.pow(38) - 1;
    let large = Decimal128Array::from(vec![Some(-most), Some(most), None, Some(0)])
        .with_data_type(ty("decimal(38,0)").to_arrow());

    let pair = ty("struct<a:int,b:string>");
    let pairs = structs(
        &pair,
        vec![Arc::clone(&ints), Arc::clone(&text)],
        &[true, true, true, true],
    );
    let row = ty("struct<p:struct<a:int,b:string>,n:int>");
    let gone = new_null_array(&pair.to_arrow(), 1);
    let inner = arrow_select::concat::concat(&[&pairs.slice(0, 3), &gone]).unwrap();
    let n: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), None]));
    let rows = structs(&row, vec![inner, n], &[true, true, true, false]);

    // Over eight elements, so the null bitmap has two bytes; an empty list; a NULL one.
    let numbers = ty("array<int>");
    let many: ArrayRef = Arc::new(
        (0..11)
            .map(|n| (n % 4 != 3).then_some(n))
            .collect::<Int32Array>(),
    );
    let number_lists = list(&numbers, many, &[10, 0, 0, 1], &[true, true, false, true]);
    let nested = ty("array<array<int>>");
    let nested_lists = list(
        &nested,
        Arc::clone(&number_lists),
        &[3, 0, 0, 1],
        &[true, true, false, true],
    );
    let pair_lists = list(
        &ty("array<struct<a:int,b:string>>"),
        Arc::clone(&pairs),
        &[1, 2, 0, 1],
        &[true, true, false, true],
    );

    let map = ty("map<string,int>");
    let ArrowType::Map(entries, _) = map.to_arrow() else {
        panic!("a map");
    };
    let ArrowType::Struct(entry) = entries.data_type() else {
        panic!("entries");
    };
    let names = MapFieldNames {
        entry: entries.name().clone(),
        key: entry[0].name().clone(),
        value: entry[1].name().clone(),
    };
    let mut maps = MapBuilder::new(Some(names), StringViewBuilder::new(), Int32Builder::new())
        .with_keys_field(Arc::clone(&entry[0]))
        .with_values_field(Arc::clone(&entry[1]));
    for (k, v) in [("a", Some(1)), ("b", None)] {
        maps.keys().append_value(k);
        maps.values().append_option(v);
    }
    maps.append(true).unwrap();
    maps.append(true).unwrap();
    maps.append(false).unwrap();
    maps.keys().append_value("");
    maps.values().append_value(-5);
    maps.append(true).unwrap();

    vec![
        (
            ty("boolean"),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
        ),
        (
            ty("tinyint"),
            Arc::new(Int8Array::from(vec![
                Some(i8::MIN),
                Some(0),
                None,
                Some(i8::MAX),
            ])),
        ),
        (
            ty("smallint"),
            Arc::new(Int16Array::from(vec![
                Some(i16::MIN),
                Some(0),
                None,
                Some(i16::MAX),
            ])),
        ),
        (ty("int"), ints),
        (
            ty("bigint"),
            Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                Some(0),
                None,
                Some(i64::MAX),
            ])),
        ),
        (
            ty("float"),
            Arc::new(Float32Array::from(vec![
                Some(-1.5),
                Some(0.0),
                None,
                Some(f32::MAX),
            ])),
        ),
        (
            ty("double"),
            Arc::new(Float64Array::from(vec![
                Some(f64::NEG_INFINITY),
                Some(-1e-300),
                None,
                Some(0.1),
            ])),
        ),
        (ty("decimal(10,2)"), Arc::new(small)),
        (ty("decimal(38,0)"), Arc::new(large)),
        (ty("string"), text),
        (
            ty("binary"),
            Arc::new(BinaryViewArray::from(bytes.to_vec())),
        ),
        (
            ty("date"),
            Arc::new(Date32Array::from(vec![
                Some(-1),
                None,
                Some(0),
                Some(20_000),
            ])),
        ),
        (ty("timestamp"), Arc::new(zoned)),
        (
            ty("timestamp_ntz"),
            Arc::new(TimestampMicrosecondArray::from(times)),
        ),
        (pair, pairs),
        (row, rows),
        (numbers, number_lists),
        (nested, nested_lists),
        (ty("array<struct<a:int,b:string>>"), pair_lists),
        (map, Arc::new(maps.finish())),
    ]
}

fn round_trip(types: &[DataType], columns: &[ArrayRef]) {
    let encoder = NormKeyEncoder::new(types).expect("an encoder");
    let keys = encoder.encode(columns, columns[0].len()).expect("encodes");
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let back = encoder.decode(&keys).expect("decodes");
    assert_eq!(back, columns, "{types:?}");
    let first = keys[0];
    for end in 0..first.len() {
        assert!(encoder.decode(&[&first[..end]]).is_err(), "{types:?} {end}");
    }
    assert!(encoder.decode(&[&[first, &[0]].concat()]).is_err());
}

#[test]
fn every_type_reads_back_alone_and_next_to_another() {
    let number: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
    for (t, c) in columns() {
        round_trip(std::slice::from_ref(&t), &[Arc::clone(&c)]);
        let keys = [t.clone(), DataType::Integer, t];
        round_trip(&keys, &[Arc::clone(&c), Arc::clone(&number), c]);
    }
}

#[test]
fn intervals_void_and_the_empty_key_read_back() {
    let months: ArrayRef = Arc::new(IntervalYearMonthArray::from(vec![Some(-14), None]));
    let micros: ArrayRef = Arc::new(DurationMicrosecondArray::from(vec![Some(-1), Some(5)]));
    let void = new_null_array(&ArrowType::Null, 2);
    let types = ["interval year to month", "interval day to second", "void"].map(ty);
    round_trip(&types, &[months, micros, void]);

    let calendar = DataType::CalendarInterval;
    let ArrowType::Struct(fields) = calendar.to_arrow() else {
        panic!("a struct");
    };
    let parts: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1, -2])),
        Arc::new(Int32Array::from(vec![-3, 4])),
        Arc::new(Int64Array::from(vec![5, -6])),
    ];
    let c: ArrayRef = Arc::new(StructArray::new(fields, parts, None));
    round_trip(&[calendar], &[c]);

    let none = NormKeyEncoder::new(&[]).unwrap();
    assert!(none.decode(&[b"", b""]).unwrap().is_empty());
    assert!(none.decode(&[b"\0"]).is_err());
}

#[test]
fn floats_read_back_normalized() {
    let t = DataType::Double;
    let nan = f64::from_bits(0xfff8_0000_0000_0001);
    let c: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, nan, f64::INFINITY]));
    let encoder = NormKeyEncoder::new(&[t]).unwrap();
    let keys = encoder.encode(&[c], 3).unwrap();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let back = encoder.decode(&keys).unwrap();
    let wanted = Float64Array::from(vec![0.0, f64::NAN, f64::INFINITY]);
    assert_eq!(back[0].as_ref(), &wanted as &dyn Array);
}

#[test]
fn a_collated_key_and_damaged_bytes_are_refused() {
    let collated = NormKeyEncoder::new(&[ty("string collate UTF8_LCASE")]).unwrap();
    let refused = collated.decode(&[b"\0"]).unwrap_err().to_string();
    assert!(refused.contains("collated"), "{refused}");

    let refused = |t: &str, key: &[u8]| {
        let encoder = NormKeyEncoder::new(&[ty(t)]).unwrap();
        assert!(encoder.decode(&[key]).is_err(), "{t} {key:?}");
    };
    refused("int", b"\x02\x80\0\0\0");
    refused("boolean", b"\x01\x02");
    refused("string", b"\x01a\0\x02");
    refused("string", b"\x01\xff\0\x01");
    refused("void", b"\x01");
    // More digits than 64 bits hold, in a decimal that has 64.
    let mut wide = vec![1, 0x81];
    wide.resize(17, 0);
    refused("decimal(10,2)", &wide);
}
