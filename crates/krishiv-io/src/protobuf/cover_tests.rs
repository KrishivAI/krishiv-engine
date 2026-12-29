// SPDX-License-Identifier: Apache-2.0
//! The encoder's value paths (enums, repeated and map fields, well-known types, required fields) and the proto2
//! `[default = ..]` texts of every scalar kind, byte for byte; the Spark results themselves are checked by
//! `krishiv-session/tests/protobuf_goldens.rs`.

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Decimal128Array, DurationMicrosecondArray,
    Float32Array, Float64Array, Int32Array, Int64Array, ListArray, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType as ArrowType, Field, Fields};
use krishiv_common::error::KrishivError;

use super::DescriptorSet;

const P2: &[u8] = include_bytes!(
    "../../../../tests/spark-golden/functions/from_to_protobuf/fixtures/krishiv_golden_p2.desc"
);
const TYPES: &[u8] = include_bytes!(
    "../../../../tests/spark-golden/functions/from_to_protobuf/fixtures/krishiv_golden_types.desc"
);

/// One struct row per array row, encoded as `message` of `desc`.
fn encode(
    desc: &[u8],
    message: &str,
    columns: Vec<(&str, ArrayRef)>,
) -> Result<Vec<Option<Vec<u8>>>, KrishivError> {
    let fields: Fields = columns
        .iter()
        .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    let input = super::encode::spark_type_of(&ArrowType::Struct(fields.clone()), false)?;
    let set = DescriptorSet::parse(desc)?;
    let encoder = super::Encoder::new(&set, message, &input)?;
    let array: ArrayRef = Arc::new(StructArray::new(fields, arrays, None));
    encoder.encode(&array)
}

fn one(desc: &[u8], message: &str, columns: Vec<(&str, ArrayRef)>) -> Vec<u8> {
    let mut rows = encode(desc, message, columns).unwrap();
    assert_eq!(rows.len(), 1);
    rows.remove(0).unwrap()
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringViewArray::from(values.to_vec()))
}

fn ints(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn list(values: ArrayRef) -> ArrayRef {
    let field = Arc::new(Field::new("item", values.data_type().clone(), true));
    let offsets = arrow_buffer::OffsetBuffer::from_lengths([values.len()]);
    Arc::new(ListArray::new(field, offsets, values, None))
}

#[test]
fn an_enum_is_written_from_its_name_or_its_number_and_an_unknown_one_is_an_error() {
    // Kinds.shade = 2 (proto3, no presence), Kinds.oshade = 22 (optional).
    let bytes = one(
        TYPES,
        "Kinds",
        vec![
            ("shade", strings(&[Some("DARK")])),
            ("oshade", ints(&[Some(1)])),
        ],
    );
    assert_eq!(bytes, [0x10, 0x02, 0xb0, 0x01, 0x01]);
    for column in [
        ("shade", strings(&[Some("PURPLE")])),
        ("shade", ints(&[Some(9)])),
    ] {
        let err = encode(TYPES, "Kinds", vec![column]).unwrap_err();
        assert_eq!(
            err.error_class().name(),
            "CANNOT_CONVERT_SQL_VALUE_TO_PROTOBUF_ENUM_TYPE"
        );
    }
}

#[test]
fn repeated_fields_are_packed_where_the_field_is_and_strings_never() {
    let decimals = Decimal128Array::from(vec![5_i128])
        .with_precision_and_scale(20, 0)
        .unwrap();
    let bytes = one(
        TYPES,
        "Kinds",
        vec![
            ("strs", list(strings(&[Some("a"), Some("b")]))),
            ("flts", list(Arc::new(Float32Array::from(vec![1.5_f32])))),
            ("dbls", list(Arc::new(Float64Array::from(vec![2.5_f64])))),
            (
                "bools",
                list(Arc::new(BooleanArray::from(vec![true, false]))),
            ),
            ("s64s", list(Arc::new(Int64Array::from(vec![-1_i64])))),
            (
                "u32s",
                list(Arc::new(Int64Array::from(vec![4_294_967_295_i64]))),
            ),
            ("u64s", list(Arc::new(decimals))),
            ("unpacked_nums", list(ints(&[Some(1), Some(2)]))),
        ],
    );
    let want: &[&[u8]] = &[
        &[0x22, 0x01, b'a', 0x22, 0x01, b'b'],
        &[0x2a, 0x04, 0x00, 0x00, 0xc0, 0x3f],
        &[0x32, 0x08, 0, 0, 0, 0, 0, 0, 0x04, 0x40],
        &[0x3a, 0x02, 0x01, 0x00],
        &[0x42, 0x01, 0x01],
        &[0x4a, 0x05, 0xff, 0xff, 0xff, 0xff, 0x0f],
        &[0x52, 0x01, 0x05],
        &[0xd0, 0x01, 0x01, 0xd0, 0x01, 0x02],
    ];
    assert_eq!(bytes, want.concat());
}

#[test]
fn an_empty_list_writes_nothing_and_a_null_element_is_an_error() {
    let empty = one(TYPES, "Kinds", vec![("strs", list(strings(&[])))]);
    assert_eq!(empty, [0_u8; 0]);
    let err = encode(TYPES, "Kinds", vec![("strs", list(strings(&[None])))]).unwrap_err();
    assert!(err.to_string().contains("NULL element"), "{err}");
}

#[test]
fn a_map_entry_writes_key_and_value_and_a_null_value_its_default() {
    let mut map = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
    map.keys().append_value(7);
    map.values().append_value("x");
    map.keys().append_value(8);
    map.values().append_null();
    map.append(true).unwrap();
    let bytes = one(TYPES, "Kinds", vec![("i2s", Arc::new(map.finish()))]);
    let want: &[&[u8]] = &[
        &[0x5a, 0x05, 0x08, 0x07, 0x12, 0x01, b'x'],
        &[0x5a, 0x04, 0x08, 0x08, 0x12, 0x00],
    ];
    assert_eq!(bytes, want.concat());
}

#[test]
fn timestamps_durations_and_wrappers_are_written_as_their_messages() {
    let ts = TimestampMicrosecondArray::from(vec![1_500_000_i64]).with_timezone("UTC");
    let bytes = one(
        TYPES,
        "Wkt",
        vec![
            ("ts", Arc::new(ts)),
            (
                "dur",
                Arc::new(DurationMicrosecondArray::from(vec![-1_500_000_i64])),
            ),
            ("i32v", ints(&[Some(0)])),
            ("u32v", ints(&[Some(-1)])),
            ("i64v", Arc::new(Int64Array::from(vec![3_i64]))),
            ("u64v", Arc::new(Int64Array::from(vec![4_i64]))),
            ("strv", strings(&[Some("s")])),
            (
                "binv",
                Arc::new(BinaryViewArray::from(vec![&b"\x00\x01"[..]])),
            ),
            ("boolv", Arc::new(BooleanArray::from(vec![true]))),
            ("fltv", Arc::new(Float32Array::from(vec![1.5_f32]))),
            ("dblv", Arc::new(Float64Array::from(vec![2.5_f64]))),
        ],
    );
    let want: &[&[u8]] = &[
        // 1 s and 500,000,000 ns.
        &[0x0a, 0x08, 0x08, 0x01, 0x10, 0x80, 0xca, 0xb5, 0xee, 0x01],
        // -1 s and -500,000,000 ns: both parts carry the sign.
        &[
            0x12, 0x16, 0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ],
        &[
            0x10, 0x80, 0xb6, 0xca, 0x91, 0xfe, 0xff, 0xff, 0xff, 0xff, 0x01,
        ],
        // A wrapper of a zero is an empty message, still written.
        &[0x22, 0x00],
        &[0x2a, 0x06, 0x08, 0xff, 0xff, 0xff, 0xff, 0x0f],
        &[0x32, 0x02, 0x08, 0x03],
        &[0x3a, 0x02, 0x08, 0x04],
        &[0x42, 0x03, 0x0a, 0x01, b's'],
        &[0x4a, 0x04, 0x0a, 0x02, 0x00, 0x01],
        &[0x52, 0x02, 0x08, 0x01],
        &[0x5a, 0x05, 0x0d, 0x00, 0x00, 0xc0, 0x3f],
        &[0x62, 0x09, 0x09, 0, 0, 0, 0, 0, 0, 0x04, 0x40],
    ];
    assert_eq!(bytes, want.concat());
}

#[test]
fn a_null_required_scalar_writes_its_default_and_a_null_required_message_fails() {
    // P2.req is `required int32`.
    assert_eq!(one(P2, "P2", vec![("req", ints(&[None]))]), [0x08, 0x00]);
    let label: ArrayRef = strings(&[Some("x")]);
    let item_fields: Fields = vec![Field::new("label", ArrowType::Utf8View, true)].into();
    let item = |valid: bool| -> ArrayRef {
        let nulls = arrow_buffer::NullBuffer::from(vec![valid]);
        Arc::new(StructArray::new(
            item_fields.clone(),
            vec![Arc::clone(&label)],
            Some(nulls),
        ))
    };
    let bytes = one(
        P2,
        "P2Required",
        vec![("a", strings(&[None])), ("b", item(true))],
    );
    assert_eq!(bytes, [0x0a, 0x00, 0x12, 0x03, 0x0a, 0x01, b'x']);
    let err = encode(
        P2,
        "P2Required",
        vec![("a", strings(&[Some("a")])), ("b", item(false))],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Message missing required fields: b"),
        "{err}"
    );
    // A struct without a required field does not fit the message.
    let err = encode(P2, "P2Required", vec![("a", strings(&[Some("a")]))]).unwrap_err();
    assert_eq!(
        err.error_class().name(),
        "UNABLE_TO_CONVERT_TO_PROTOBUF_MESSAGE_TYPE"
    );
}

#[test]
fn a_group_is_written_between_its_start_and_end_tags() {
    // P2.grp = 9: `optional group Grp { optional int32 x = 1; }`.
    let fields: Fields = vec![Field::new("x", ArrowType::Int32, true)].into();
    let grp: ArrayRef = Arc::new(StructArray::new(fields, vec![ints(&[Some(5)])], None));
    let bytes = one(P2, "P2", vec![("req", ints(&[Some(1)])), ("grp", grp)]);
    assert_eq!(bytes, [0x08, 0x01, 0x4b, 0x08, 0x05, 0x4c]);
}

/// A one-file proto2 `FileDescriptorSet`: message `t.D` of optional fields `(name, type, default)`, numbered from 1.
fn defaults_file(fields: &[(&str, u8, &str)]) -> Vec<u8> {
    /// A length-delimited field.
    fn len(number: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![number << 3 | 2];
        let mut n = body.len();
        while n >= 0x80 {
            out.push((n & 0x7f) as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
        out.extend_from_slice(body);
        out
    }
    let mut message = len(1, b"D");
    for (i, (name, ty, default)) in fields.iter().enumerate() {
        let mut f = len(1, name.as_bytes());
        f.extend([3 << 3, u8::try_from(i + 1).unwrap(), 4 << 3, 1, 5 << 3, *ty]);
        f.extend(len(7, default.as_bytes()));
        message.extend(len(2, &f));
    }
    let mut file = len(1, b"d.proto");
    file.extend(len(2, b"t"));
    file.extend(len(4, &message));
    len(1, &file)
}

#[test]
fn an_absent_proto2_field_reads_as_its_default_for_every_scalar_kind() {
    let set = defaults_file(&[
        ("flag", 8, "true"),
        ("i32", 5, "-5"),
        ("i64", 3, "-6"),
        ("u32", 13, "7"),
        ("u64", 4, "8"),
        ("s32", 17, "-3"),
        ("s64", 18, "-4"),
        ("f32", 7, "9"),
        ("sf32", 15, "-2"),
        ("f64", 6, "10"),
        ("sf64", 16, "-11"),
        ("flt", 2, "1.5"),
        ("dbl", 1, "-inf"),
        ("nan", 1, "nan"),
        ("bin", 12, "a\\n\\x41\\101\\q\\t"),
        ("str", 9, "dflt"),
    ]);
    let set = DescriptorSet::parse(&set).unwrap();
    let decoder = super::Decoder::new(&set, "D", std::iter::empty()).unwrap();
    let out = decoder.decode(&[Some(&[])]).unwrap();
    let st = out.as_struct();
    assert_eq!(st.len(), 1);
    assert!(st.is_valid(0));
    for (i, column) in st.columns().iter().enumerate() {
        assert!(column.is_valid(0), "column {i} is null");
    }
    let i32_at = |c: usize| st.column(c).as_primitive::<Int32Type>().value(0);
    let i64_at = |c: usize| st.column(c).as_primitive::<Int64Type>().value(0);
    assert!(st.column(0).as_boolean().value(0));
    assert_eq!(
        [i32_at(1), i32_at(3), i32_at(5), i32_at(7), i32_at(8)],
        [-5, 7, -3, 9, -2]
    );
    assert_eq!(
        [i64_at(2), i64_at(4), i64_at(6), i64_at(9), i64_at(10)],
        [-6, 8, -4, 10, -11]
    );
    assert_eq!(st.column(11).as_primitive::<Float32Type>().value(0), 1.5);
    let doubles = |c: usize| st.column(c).as_primitive::<Float64Type>().value(0);
    assert_eq!(doubles(12), f64::NEG_INFINITY);
    assert!(doubles(13).is_nan());
    assert_eq!(st.column(14).as_binary_view().value(0), b"a\nAAq\t");
    assert_eq!(st.column(15).as_string_view().value(0), "dflt");
}
