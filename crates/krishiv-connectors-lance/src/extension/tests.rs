// SPDX-License-Identifier: Apache-2.0
//! Tests of the extension columns: which are mapped, and their values both ways at any depth.

use std::collections::HashMap;

use arrow_array::{LargeBinaryArray, ListArray, StringArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Fields;
use krishiv_common::error::ErrorClass;

use super::*;

fn extension(name: &str, storage: ArrowType, kind: &str, metadata: &str) -> Field {
    Field::new(name, storage, true).with_metadata(HashMap::from([
        (EXTENSION_NAME.to_owned(), kind.to_owned()),
        (EXTENSION_METADATA.to_owned(), metadata.to_owned()),
    ]))
}

fn json(name: &str) -> Field {
    extension(name, ArrowType::LargeBinary, "lance.json", "")
}

fn wkb_field(metadata: &str) -> Field {
    extension("g", ArrowType::Binary, "geoarrow.wkb", metadata)
}

/// `texts` as Lance stores them.
fn jsonb_of(texts: &[Option<&str>]) -> ArrayRef {
    let values: Vec<_> = texts
        .iter()
        .map(|t| t.map(|t| jsonb::encode(t).unwrap()))
        .collect();
    Arc::new(LargeBinaryArray::from_iter(values))
}

/// The little-endian WKB of a point.
fn point(x: f64, y: f64) -> Vec<u8> {
    [
        &[1][..],
        &1_u32.to_le_bytes(),
        &x.to_le_bytes(),
        &y.to_le_bytes(),
    ]
    .concat()
}

fn texts(array: &ArrayRef) -> Vec<Option<String>> {
    let array = arrow_cast::cast(array, &ArrowType::Utf8).unwrap();
    let array = array.as_string::<i32>();
    array.iter().map(|t| t.map(str::to_owned)).collect()
}

#[test]
fn wkb_metadata_gives_the_srid_and_the_edges() {
    let kind = |metadata: &str| Kind::of(&wkb_field(metadata));
    let planar = |srid| {
        Ok(Some(Kind::Wkb {
            geography: false,
            srid,
        }))
    };
    let spherical = Ok(Some(Kind::Wkb {
        geography: true,
        srid: 4326,
    }));
    assert_eq!(kind(""), planar(0));
    assert_eq!(kind("{}"), planar(0));
    assert_eq!(kind(r#"{"crs":"EPSG:3857"}"#), planar(3857));
    let projjson = r#"{"crs":{"type":"ProjectedCRS","id":{"authority":"EPSG","code":3857}}}"#;
    assert_eq!(kind(projjson), planar(3857));
    assert_eq!(kind(r#"{"edges":"spherical"}"#), spherical);
    assert_eq!(
        kind(r#"{"crs":"OGC:CRS84","edges":"spherical"}"#),
        spherical
    );
    for unmapped in [
        r#"{"crs":"NOBODY:1"}"#,
        r#"{"crs":{"type":"ProjectedCRS"}}"#,
        r#"{"edges":"vincenty"}"#,
        "not json",
    ] {
        assert!(kind(unmapped).is_err(), "{unmapped}");
    }
}

#[test]
fn only_known_storage_is_mapped() {
    assert_eq!(Kind::of(&json("j")), Ok(Some(Kind::Jsonb)));
    let text = extension("j", ArrowType::Utf8, "arrow.json", "");
    assert_eq!(Kind::of(&text), Ok(Some(Kind::JsonText)));
    let odd = extension("j", ArrowType::Int32, "lance.json", "");
    assert!(Kind::of(&odd).is_err());
    let native = extension("p", ArrowType::Float64, "geoarrow.point", "");
    assert_eq!(Kind::of(&native), Ok(None));
}

#[test]
fn json_goes_both_ways() {
    let rows = [Some(r#"{"a":[1,null]}"#), None, Some("1.5")];
    let read = decode(&jsonb_of(&rows), &json("j")).unwrap();
    assert_eq!(read.data_type(), &ArrowType::Utf8View);
    let owned: Vec<_> = rows.iter().map(|t| t.map(str::to_owned)).collect();
    assert_eq!(texts(&read), owned);
    let written = encode(&read, &json("j")).unwrap();
    let again = decode(&written, &json("j")).unwrap();
    assert_eq!(texts(&again), owned);
}

#[test]
fn json_inside_lists_and_structs_is_reached() {
    let fields = Fields::from(vec![Field::new("n", ArrowType::Int32, true), json("j")]);
    let item = Arc::new(Field::new("item", ArrowType::Struct(fields.clone()), true));
    let column = Field::new("l", ArrowType::List(Arc::clone(&item)), true);
    let numbers: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let values = vec![numbers, jsonb_of(&[Some("[1]"), None, Some("true")])];
    let structs = StructArray::try_new(fields, values, None).unwrap();
    let offsets = OffsetBuffer::from_lengths([2, 0, 1]);
    let nulls = Some(NullBuffer::from(vec![true, false, true]));
    let list: ArrayRef =
        Arc::new(ListArray::try_new(item, offsets, Arc::new(structs), nulls).unwrap());

    let inner = |list: &ArrayRef| {
        let values = Arc::clone(list.as_list::<i32>().values());
        Arc::clone(values.as_struct().column(1))
    };
    let expected = [Some("[1]".to_owned()), None, Some("true".to_owned())];
    let read = decode(&list, &column).unwrap();
    assert_eq!(texts(&inner(&read)), expected);
    assert!(read.is_null(1));
    let again = decode(&encode(&read, &column).unwrap(), &column).unwrap();
    assert_eq!(texts(&inner(&again)), expected);
}

#[test]
fn a_value_below_a_null_is_not_looked_at() {
    let field = json("j");
    let outer = Field::new("s", ArrowType::Struct(vec![field.clone()].into()), true);
    let below = |values: ArrayRef, live: bool| -> ArrayRef {
        let own = field.clone().with_data_type(values.data_type().clone());
        let nulls = Some(NullBuffer::from(vec![live]));
        Arc::new(StructArray::try_new(vec![own].into(), vec![values], nulls).unwrap())
    };
    let broken: ArrayRef = Arc::new(LargeBinaryArray::from(vec![&b"xx"[..]]));
    assert!(
        decode(&below(Arc::clone(&broken), false), &outer)
            .unwrap()
            .is_null(0)
    );
    assert!(decode(&below(broken, true), &outer).is_err());
    let text: ArrayRef = Arc::new(StringArray::from(vec!["{"]));
    assert!(
        encode(&below(Arc::clone(&text), false), &outer)
            .unwrap()
            .is_null(0)
    );
    assert!(encode(&below(text, true), &outer).is_err());
}

#[test]
fn text_that_is_not_json_is_not_written() {
    let text: ArrayRef = Arc::new(StringArray::from(vec!["{secret"]));
    for field in [json("j"), extension("j", ArrowType::Utf8, "arrow.json", "")] {
        let error = encode(&text, &field).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
        assert!(!error.to_string().contains("secret"), "{error}");
    }
}

#[test]
fn wkb_goes_both_ways() {
    let column = wkb_field(r#"{"crs":"EPSG:3857"}"#);
    let bytes = point(1.0, -2.0);
    let stored: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(&bytes[..]), None]));
    let read = decode(&stored, &column).unwrap();
    let kind = Kind::of(&column).unwrap().unwrap();
    assert_eq!(read.data_type(), &kind.spark().to_arrow());
    let spatial = read.as_struct();
    assert_eq!(spatial.column(0).as_primitive::<Int32Type>().value(0), 3857);
    assert_eq!(spatial.column(1).as_binary_view().value(0), bytes);
    assert!(read.is_null(1));

    let written = encode(&read, &column).unwrap();
    assert_eq!(written.as_binary_view().value(0), bytes);
    assert!(written.is_null(1));

    let other = wkb_field(r#"{"crs":"OGC:CRS84"}"#);
    let error = encode(&read, &other).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
}

#[test]
fn broken_wkb_is_spark_s_error() {
    let stored: ArrayRef = Arc::new(LargeBinaryArray::from(vec![&b"\x01\x01"[..]]));
    let error = decode(&stored, &wkb_field("")).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::WkbParseError);
}

#[test]
fn a_rewritten_row_may_not_lose_digits_of_a_json_number() {
    let long = r#"{"a":0.1234567890123456789}"#;
    let column: ArrayRef = Arc::new(StringArray::from(vec![Some(long), Some("0.5"), None]));
    let check = |rewritten: &[bool]| check_rewritten(&column, &json("j"), rewritten);
    let error = check(&[true, true, true]).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
    assert!(error.to_string().contains("`j`"), "{error}");
    // A row that is only inserted, or not written, is not a stored one.
    check(&[false, true, true]).unwrap();
    // Text is stored as it is.
    let text = extension("j", ArrowType::Utf8, "arrow.json", "");
    check_rewritten(&column, &text, &[true, true, true]).unwrap();
}
