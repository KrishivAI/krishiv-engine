// SPDX-License-Identifier: Apache-2.0
//! The masks against the examples and rules of the REST spec's text (Iceberg 1.12.0); the digests against
//! `hashlib`.

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{BooleanArray, Date32Array, Decimal128Array, TimestampMicrosecondArray};
use arrow_schema::{Field, Fields};
use krishiv_types::{DecimalType, StructField, StructType};

use super::*;

fn strings(action: &MaskAction, v: &[Option<&str>]) -> Vec<Option<String>> {
    let col = StringArray::from(v.to_vec());
    let out = mask(action, &col, Some(b"salt-salt-salt-!")).unwrap();
    out.as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect()
}

fn one(action: &MaskAction, v: &str) -> String {
    strings(action, &[Some(v), None])[0].clone().unwrap()
}

#[test]
fn the_string_masks_give_the_examples_of_the_spec() {
    let mail = "iceberg16112018@apache.org";
    assert_eq!(
        one(&MaskAction::Alphanum, mail),
        "xxxxxxxnnnnnnnn@xxxxxx.xxx"
    );
    assert_eq!(
        one(&MaskAction::ShowFirst4, mail),
        "icebxxxnnnnnnnn@xxxxxx.xxx"
    );
    assert_eq!(
        one(&MaskAction::ShowLast4, "4111-1111-1111-4444"),
        "nnnn-nnnn-nnnn-4444"
    );
}

#[test]
fn the_string_masks_work_by_code_point_and_keep_null() {
    // Only ASCII digits are digits; whitespace and other punctuation become `x`.
    assert_eq!(
        one(&MaskAction::Alphanum, "é٣ 7_(a),b.c-d@"),
        "xxxnx(x),x.x-x@"
    );
    assert_eq!(one(&MaskAction::ShowFirst4, "éüß€9ä"), "éüß€nx");
    assert_eq!(one(&MaskAction::ShowLast4, "9äéüß€"), "nxéüß€");
    for a in [MaskAction::ShowFirst4, MaskAction::ShowLast4] {
        for short in ["", "a", "éüß€", "1234"] {
            assert_eq!(one(&a, short), short);
        }
        assert_eq!(strings(&a, &[None]), [None]);
    }
    assert_eq!(strings(&MaskAction::Alphanum, &[None]), [None]);
}

#[test]
fn truncation_goes_to_the_start_of_the_period_also_before_the_epoch() {
    // 2024-07-15, 1969-12-31, NULL.
    let days = Date32Array::from(vec![Some(19_919), Some(-1), None]);
    let year = mask(&MaskAction::TruncateToYear, &days, None).unwrap();
    let month = mask(&MaskAction::TruncateToMonth, &days, None).unwrap();
    // 2024-01-01 and 1969-01-01; 2024-07-01 and 1969-12-01.
    assert_eq!(
        year.as_primitive::<Date32Type>(),
        &Date32Array::from(vec![Some(19_723), Some(-365), None])
    );
    assert_eq!(
        month.as_primitive::<Date32Type>(),
        &Date32Array::from(vec![Some(19_905), Some(-31), None])
    );

    let ts =
        TimestampMicrosecondArray::from(vec![Some(19_919 * MICROS_PER_DAY + 5), Some(-1), None])
            .with_timezone("UTC");
    let out = mask(&MaskAction::TruncateToMonth, &ts, None).unwrap();
    assert_eq!(out.data_type(), ts.data_type());
    assert_eq!(
        out.as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect::<Vec<_>>(),
        [
            Some(19_905 * MICROS_PER_DAY),
            Some(-31 * MICROS_PER_DAY),
            None
        ]
    );
    let first = TimestampMicrosecondArray::from(vec![None, Some(i64::MIN)]);
    let e = mask(&MaskAction::TruncateToYear, &first, None).unwrap_err();
    assert_eq!(e.row(), Some(1));
}

#[test]
fn the_digests_encode_values_as_the_spec_says() {
    let global = MaskAction::Sha256Global;
    let hex = "3df2151b4a7a502b64c48670c9b276cd1a5008f09c5864bb902ef38626e5ddba";
    assert_eq!(one(&global, "iceberg"), hex);
    let ints = mask(&global, &Int32Array::from(vec![Some(34), None]), None).unwrap();
    assert_eq!(
        ints.as_primitive::<Int32Type>(),
        &Int32Array::from(vec![Some(-30_108_901), None])
    );
    let longs = mask(&global, &Int64Array::from(vec![Some(34), None]), None).unwrap();
    assert_eq!(
        longs.as_primitive::<Int64Type>(),
        &Int64Array::from(vec![Some(-4_280_289_564_294_970_840), None])
    );
    let bin = BinaryArray::from(vec![Some(b"iceberg".as_slice()), None]);
    let out = mask(&global, &bin, None).unwrap();
    let out = out.as_binary::<i32>();
    assert_eq!(hex_lower(out.value(0)), hex);
    assert!(out.is_null(1));
}

#[test]
fn a_query_local_digest_puts_the_salt_first_and_needs_one() {
    let local = MaskAction::Sha256QueryLocal;
    assert_eq!(
        one(&local, "iceberg"),
        "8efda42dbb287ec87b8b26f41102b8aca6fc5e66f81ed29b2ffe53151b41ec1e"
    );
    let col = StringArray::from(vec!["iceberg"]);
    assert!(mask(&local, &col, None).is_err());
    assert!(mask(&local, &col, Some(&[])).is_err());
}

#[test]
fn a_fixed_value_replaces_null_too() {
    let fixed = MaskAction::FixedValue(FixedShape::Default);
    assert_eq!(
        strings(&fixed, &[Some("a"), None]),
        [Some(FIXED_STRING.to_owned()), Some(FIXED_STRING.to_owned())]
    );
    let cols: Vec<(ArrayRef, ArrayRef)> = vec![
        (
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(BooleanArray::from(vec![false, false])),
        ),
        (
            Arc::new(Int64Array::from(vec![Some(7), None])),
            Arc::new(Int64Array::from(vec![0, 0])),
        ),
        (
            Arc::new(Decimal128Array::from(vec![Some(7), None])),
            Arc::new(Decimal128Array::from(vec![0, 0])),
        ),
        (
            Arc::new(Date32Array::from(vec![Some(7), None])),
            Arc::new(Date32Array::from(vec![0, 0])),
        ),
        (
            Arc::new(BinaryArray::from(vec![Some(b"ab".as_slice()), None])),
            Arc::new(BinaryArray::from(vec![b"".as_slice(), b""])),
        ),
    ];
    for (input, want) in cols {
        let out = mask(&fixed, &input, None).unwrap();
        assert_eq!(&out, &want);
        assert_eq!(out.null_count(), 0);
    }
}

#[test]
fn a_fixed_list_or_map_is_empty() {
    let mut list = ListBuilder::new(Int32Builder::new());
    list.append_value([Some(1), Some(2)]);
    list.append_null();
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_value(1);
    map.append(true).unwrap();
    map.append(false).unwrap();
    for ty in [
        list.finish().data_type().clone(),
        map.finish().data_type().clone(),
    ] {
        let out = fixed_value(&FixedShape::Default, &ty, 2).unwrap();
        assert_eq!(out.null_count(), 0);
        for row in 0..2 {
            let len = match &ty {
                ArrowType::List(_) => out.as_list::<i32>().value_length(row),
                _ => out.as_map().value_length(row),
            };
            assert_eq!(len, 0);
        }
    }
}

#[test]
fn a_fixed_struct_takes_each_fields_value_by_its_iceberg_type() {
    let fields: Fields = vec![
        Field::new("id", ArrowType::Utf8View, true),
        Field::new("name", ArrowType::Utf8View, true),
        Field::new(
            "in",
            ArrowType::Struct(vec![Field::new("f", ArrowType::BinaryView, true)].into()),
            true,
        ),
        Field::new("v", DataType::Variant.to_arrow(), true),
    ]
    .into();
    let shape = FixedShape::Struct(vec![
        FixedShape::Uuid,
        FixedShape::Default,
        FixedShape::Struct(vec![FixedShape::Fixed(3)]),
        FixedShape::Variant,
    ]);
    let out = fixed_value(&shape, &ArrowType::Struct(fields.clone()), 2).unwrap();
    let out = out.as_struct();
    assert_eq!(out.column(0).as_string_view().value(1), FIXED_UUID);
    assert_eq!(out.column(1).as_string_view().value(1), FIXED_STRING);
    let inner = out.column(2).as_struct();
    assert_eq!(inner.column(0).as_binary_view().value(1), [0, 0, 0]);
    let v = crate::variant::VariantColumn::new(out.column(3)).unwrap();
    assert!(v.get(1).unwrap().is_some());
    // The bytes are those of a written empty object.
    let empty = StructArray::new_empty_fields(1, None);
    let none = DataType::Struct(StructType::new(vec![]));
    let written = crate::variant::cast_to_variant(&empty, &none).unwrap();
    let written = crate::variant::VariantColumn::new(&written).unwrap();
    assert_eq!(v.raw(1), written.raw(0));
    // A struct without fields, and no rows.
    let empty = ArrowType::Struct(Fields::empty());
    assert_eq!(
        fixed_value(&FixedShape::Default, &empty, 3).unwrap().len(),
        3
    );
    let out = fixed_value(&shape, &ArrowType::Struct(fields), 0).unwrap();
    assert_eq!(out.len(), 0);
}

#[test]
fn an_action_reads_back_from_its_text() {
    let shapes = FixedShape::Struct(vec![
        FixedShape::Default,
        FixedShape::Struct(vec![FixedShape::Fixed(16), FixedShape::Uuid]),
        FixedShape::Struct(vec![]),
        FixedShape::Variant,
    ]);
    for a in [
        MaskAction::Alphanum,
        MaskAction::ShowFirst4,
        MaskAction::ShowLast4,
        MaskAction::TruncateToYear,
        MaskAction::TruncateToMonth,
        MaskAction::Sha256Global,
        MaskAction::Sha256QueryLocal,
        MaskAction::FixedValue(FixedShape::Default),
        MaskAction::FixedValue(shapes),
    ] {
        assert_eq!(MaskAction::parse(&a.text()), Some(a));
    }
    let deep = format!("mask-to-fixed-value:{}", "{".repeat(100_000));
    for bad in [
        "",
        "mask",
        "MASK-ALPHANUM",
        "mask-to-fixed-value",
        "mask-to-fixed-value:",
        "mask-to-fixed-value:{_",
        "mask-to-fixed-value:{_,}",
        "mask-to-fixed-value:__",
        "mask-to-fixed-value:f",
        "mask-to-fixed-value:f99999999999",
        &deep,
    ] {
        assert_eq!(MaskAction::parse(bad), None, "{bad:.40}");
    }
}

#[test]
fn an_action_takes_the_types_the_spec_lists() {
    let decimal = DataType::Decimal(DecimalType::try_new(10, 2).unwrap());
    let list = [
        (DataType::String, [true, false, true]),
        (DataType::Binary, [false, false, true]),
        (DataType::Integer, [false, false, true]),
        (DataType::Long, [false, false, true]),
        (DataType::Date, [false, true, false]),
        (DataType::Timestamp, [false, true, false]),
        (DataType::TimestampNtz, [false, true, false]),
        (DataType::Double, [false, false, false]),
        (decimal, [false, false, false]),
    ];
    let fixed = MaskAction::FixedValue(FixedShape::Default);
    for (t, want) in list {
        let got = [
            MaskAction::Alphanum.takes(&t),
            MaskAction::TruncateToYear.takes(&t),
            MaskAction::Sha256QueryLocal.takes(&t),
        ];
        assert_eq!(got, want, "{}", t.sql());
        assert!(fixed.takes(&t));
    }
    // The shape must fit the type: a variant is never the default of its Arrow struct.
    assert!(!fixed.takes(&DataType::Variant));
    let s = DataType::Struct(StructType::new(vec![StructField::new(
        "v",
        DataType::Variant,
        true,
    )]));
    assert!(!fixed.takes(&s));
    assert!(MaskAction::FixedValue(FixedShape::Struct(vec![FixedShape::Variant])).takes(&s));
    assert!(!MaskAction::FixedValue(FixedShape::Struct(vec![])).takes(&s));
}
