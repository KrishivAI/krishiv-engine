// SPDX-License-Identifier: Apache-2.0
//! `norm v1` goldens (design `0.4-M1-incrementalization.md` §3 r7 O1): exact bytes for `'a'`, `'ab'`, `''`, NULL,
//! a two-column key, a string over 32 bytes, a string holding `0x00`, a struct, an array, a map, floats, a decimal
//! and a calendar interval; prefix scans that return only their own key's entries; byte order = value order; float
//! and collation normalization; key groups (`H_kg` v1) and the key size cap.
//!
//! **These bytes are persisted state.** A golden that fails means the change needs a new `KEY_FORMAT`
//! (`super::KEY_FORMAT`), never a re-blessed golden.

use std::collections::BTreeMap;
use std::ops::Bound;

use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
use arrow_array::types::Float64Type;
use arrow_array::{
    Decimal64Array, Float64Array, Int32Array, Int64Array, ListArray, StringArray, StructArray,
};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_kernels::hash::routing::{KEY_GROUPS, hash_columns, key_group};
use krishiv_types::parse_data_type;

use super::*;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn rows(types: &[DataType], columns: &[ArrayRef]) -> Vec<Vec<u8>> {
    let encoder = NormKeyEncoder::new(types).expect("encoder");
    encoder.encode(columns).expect("encodes")
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn doubles(values: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

#[test]
fn string_key_bytes_are_fixed() {
    let keys = [Some("a"), Some("ab"), Some(""), None];
    let got: Vec<String> = rows(&[ty("string")], &[strings(&keys)])
        .iter()
        .map(|r| hex(r))
        .collect();
    assert_eq!(got, GOLDEN_STRINGS);
}

// 0x01 valid, the bytes, the terminator 00 01; 0x00 NULL.
const GOLDEN_STRINGS: [&str; 4] = ["01610001", "0161620001", "010001", "00"];

#[test]
fn two_column_key_bytes_are_fixed() {
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), Some(1), None]));
    let names = strings(&[Some("x"), None, Some("")]);
    let got: Vec<String> = rows(&[ty("int"), ty("string")], &[ints, names])
        .iter()
        .map(|r| hex(r))
        .collect();
    assert_eq!(got, GOLDEN_TWO_COLUMNS);
}

// (-1, 'x'), (1, NULL), (NULL, ''): an int is 0x01 then big-endian with the sign bit flipped; NULL is 0x00 alone.
const GOLDEN_TWO_COLUMNS: [&str; 3] = ["017fffffff01780001", "018000000100", "00010001"];

#[test]
fn no_key_is_a_prefix_of_another() {
    let keys = [
        Some("a"),
        Some("ab"),
        Some(""),
        None,
        Some("a\u{0}"),
        Some("b"),
    ];
    let encoded = rows(&[ty("string")], &[strings(&keys)]);
    for (i, a) in encoded.iter().enumerate() {
        for (j, b) in encoded.iter().enumerate() {
            if i != j {
                assert!(
                    !b.starts_with(a),
                    "{:?} is a prefix of {:?}",
                    keys[i],
                    keys[j]
                );
            }
        }
    }
}

#[test]
fn prefix_scan_returns_only_its_own_entries() {
    let keys = [Some("a"), Some("ab"), Some(""), None];
    let prefixes = rows(&[ty("string")], &[strings(&keys)]);
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), Some(1), None]));
    let two = rows(
        &[ty("int"), ty("string")],
        &[ints, strings(&[Some("x"), None, Some("")])],
    );
    let long = "abcdefghijklmnopqrstuvwxyz0123456789";
    let more = rows(
        &[ty("string")],
        &[strings(&[
            Some(long),
            Some("a\u{0}b"),
            Some("a\u{0}"),
            Some("abcdefghijklmnopqrstuvwxyz"),
        ])],
    );
    let arrays = rows(
        &[ty("array<int>")],
        &[Arc::new(ListArray::from_iter_primitive::<
            arrow_array::types::Int32Type,
            _,
            _,
        >(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
        ])) as ArrayRef],
    );
    for prefixes in [prefixes, two, more, arrays] {
        // Each key's entries: the prefix followed by row suffixes, including all-0x00 and all-0xFF ones.
        let mut state = BTreeMap::new();
        for (owner, p) in prefixes.iter().enumerate() {
            for suffix in [
                &[][..],
                &[0x00],
                &[0x00, 0x00],
                &[0x7F, 0x01],
                &[0xFF],
                &[0xFF, 0xFF],
            ] {
                let mut k = p.clone();
                k.extend_from_slice(suffix);
                state.insert(k, owner);
            }
        }
        for (owner, p) in prefixes.iter().enumerate() {
            let end = prefix_successor(p).map_or(Bound::Unbounded, Bound::Excluded);
            let found: Vec<usize> = state
                .range::<Vec<u8>, _>((Bound::Included(p.clone()), end))
                .map(|(_, o)| *o)
                .collect();
            assert_eq!(found, vec![owner; 6], "scan of key {owner}");
        }
    }
}

#[test]
fn prefix_successor_increments_the_last_byte_below_ff() {
    assert_eq!(prefix_successor(&[0x01, 0x02]), Some(vec![0x01, 0x03]));
    assert_eq!(prefix_successor(&[0x01, 0xFF, 0xFF]), Some(vec![0x02]));
    assert_eq!(prefix_successor(&[0xFE]), Some(vec![0xFF]));
    assert_eq!(prefix_successor(&[0xFF, 0xFF]), None);
    assert_eq!(prefix_successor(&[]), None);
}

#[test]
fn floats_are_normalized_at_every_depth() {
    let payload_nan = f64::from_bits(0x7ff0_0000_0000_0123);
    let top = rows(
        &[ty("double")],
        &[doubles(&[-0.0, 0.0, payload_nan, f64::NAN, 1.5])],
    );
    assert_eq!(top[0], top[1], "-0.0 and 0.0 are one key");
    assert_eq!(top[2], top[3], "every NaN is one key");
    assert_ne!(top[1], top[4]);

    let field = Arc::new(Field::new("d", A::Float64, true));
    let s: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![Arc::clone(&field)]),
        vec![doubles(&[-0.0, 0.0, payload_nan, f64::NAN])],
        None,
    ));
    let nested = rows(&[ty("struct<d:double>")], &[s]);
    assert_eq!(nested[0], nested[1], "a struct's -0.0 field is 0.0");
    assert_eq!(nested[2], nested[3]);

    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
        Some(vec![Some(-0.0), Some(payload_nan)]),
        Some(vec![Some(0.0), Some(f64::NAN)]),
    ]));
    let lists = rows(&[ty("array<double>")], &[list]);
    assert_eq!(lists[0], lists[1], "array elements are normalized");
}

#[test]
fn collated_strings_key_by_collation() {
    let values = strings(&[Some("A"), Some("a"), Some("b")]);
    let lcase = rows(&[ty("string collate utf8_lcase")], &[Arc::clone(&values)]);
    assert_eq!(lcase[0], lcase[1], "UTF8_LCASE: 'A' and 'a' are one key");
    assert_ne!(lcase[1], lcase[2]);
    let binary = rows(&[ty("string")], &[values]);
    assert_ne!(binary[0], binary[1], "UTF8_BINARY keeps case");
}

#[test]
fn column_count_must_match_the_key_types() {
    let encoder = NormKeyEncoder::new(&[ty("int"), ty("string")]).expect("encoder");
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let error = encoder
        .encode(&[ints])
        .expect_err("one column for two types");
    assert_eq!(error.error_class(), ErrorClass::InternalError);
}

#[test]
fn state_key_cap_is_one_mib() {
    assert!(check_state_key_len(MAX_STATE_KEY_BYTES, 3, "agg_keys").is_ok());
    let error =
        check_state_key_len(MAX_STATE_KEY_BYTES + 1, 3, "agg_keys").expect_err("over the cap");
    assert_eq!(error.error_class(), ErrorClass::KrishivIvmStateKeyTooLarge);
    assert_eq!(error.sql_state(), Some("54000"));
    let message = error.to_string();
    for part in ["1048577", "1048576", "agg_keys", "operator 3"] {
        assert!(message.contains(part), "{message} names {part}");
    }
}

fn ints(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

#[test]
fn long_and_zero_byte_strings_are_fixed() {
    let long = "abcdefghijklmnopqrstuvwxyz0123456789";
    let got = rows(&[ty("string")], &[strings(&[Some(long), Some("a\u{0}b")])]);
    assert_eq!(
        hex(&got[0]),
        format!("01{}0001", hex(long.as_bytes())),
        "a string over 32 bytes is written whole, no blocks"
    );
    assert_eq!(hex(&got[1]), "016100ff620001", "0x00 is written 00 ff");
}

#[test]
fn struct_bytes_are_fixed() {
    let fields = Fields::from(vec![
        Field::new("i", A::Int32, true),
        Field::new("s", A::Utf8View, true),
    ]);
    let s: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            ints(&[Some(1), None, Some(2)]),
            Arc::new(arrow_array::StringViewArray::from(vec![
                Some("a"),
                Some("a"),
                Some("b"),
            ])),
        ],
        Some(vec![true, true, false].into()),
    ));
    let got: Vec<String> = rows(&[ty("struct<i:int,s:string>")], &[s])
        .iter()
        .map(|r| hex(r))
        .collect();
    // {1, 'a'}: 01 ‖ int ‖ string; {NULL, 'a'}: the field's own NULL; a NULL struct is 00 alone.
    assert_eq!(got, ["01018000000101610001", "010001610001", "00"]);
}

#[test]
fn array_bytes_are_fixed() {
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<
        arrow_array::types::Int32Type,
        _,
        _,
    >(vec![Some(vec![Some(1), None]), Some(vec![]), None]));
    let got: Vec<String> = rows(&[ty("array<int>")], &[list])
        .iter()
        .map(|r| hex(r))
        .collect();
    // per element 01 ‖ the element's code, then 00.
    assert_eq!(
        got,
        [
            "0101018000000101".to_owned() + "0000",
            "0100".to_owned(),
            "00".to_owned()
        ]
    );
}

#[test]
fn map_entries_are_sorted_by_their_key_bytes() {
    let mut b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    for (k, v) in [("b", 2), ("a", 1)] {
        b.keys().append_value(k);
        b.values().append_value(v);
    }
    b.append(true).expect("map");
    for (k, v) in [("a", 1), ("b", 2)] {
        b.keys().append_value(k);
        b.values().append_value(v);
    }
    b.append(true).expect("map");
    b.append(false).expect("map");
    let m: ArrayRef = Arc::new(b.finish());
    let got: Vec<String> = rows(&[ty("map<string,int>")], &[m])
        .iter()
        .map(|r| hex(r))
        .collect();
    let sorted = "01".to_owned()
        + "01"
        + "01610001"
        + "0180000001"
        + "01"
        + "01620001"
        + "0180000002"
        + "00";
    assert_eq!(got, [sorted.clone(), sorted, "00".to_owned()]);
}

#[test]
fn float_decimal_and_interval_bytes_are_fixed() {
    let got: Vec<String> = rows(&[ty("double")], &[doubles(&[1.5, -1.5, -0.0])])
        .iter()
        .map(|r| hex(r))
        .collect();
    // positive: sign bit flipped; negative: all bits flipped; -0.0 is 0.0.
    assert_eq!(
        got,
        [
            "01bff8000000000000",
            "014007ffffffffffff",
            "018000000000000000"
        ]
    );

    let dec: ArrayRef = Arc::new(
        Decimal64Array::from(vec![123, -1])
            .with_precision_and_scale(10, 2)
            .expect("decimal"),
    );
    let got: Vec<String> = rows(&[ty("decimal(10,2)")], &[dec])
        .iter()
        .map(|r| hex(r))
        .collect();
    // the unscaled value as i128 whatever the carrier.
    assert_eq!(
        got,
        [
            "0180".to_owned() + &"00".repeat(14) + "7b",
            "017f".to_owned() + &"ff".repeat(15)
        ]
    );

    let A::Struct(fields) = krishiv_types::arrow::calendar_struct() else {
        panic!("calendar carrier is a struct");
    };
    let interval: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            ints(&[Some(1)]),
            ints(&[Some(2)]),
            Arc::new(Int64Array::from(vec![3])),
        ],
        None,
    ));
    let got = rows(&[ty("interval")], &[interval]);
    // months i32, days i32, microseconds i64, no per-field sentinels.
    assert_eq!(
        hex(&got[0]),
        "018000000180000002".to_owned() + "8000000000000003"
    );
}

#[test]
fn byte_order_is_ascending_nulls_first_value_order() {
    let keys = [
        None,
        Some(i32::MIN),
        Some(-1),
        Some(0),
        Some(1),
        Some(i32::MAX),
    ];
    let enc = rows(&[ty("int")], &[ints(&keys)]);
    assert!(enc.windows(2).all(|w| w[0] < w[1]), "ints");

    let d = rows(
        &[ty("double")],
        &[doubles(&[
            f64::NEG_INFINITY,
            -2.0,
            -1.0,
            0.0,
            1.0,
            f64::INFINITY,
            f64::NAN,
        ])],
    );
    assert!(
        d.windows(2).all(|w| w[0] < w[1]),
        "doubles, NaN last as Spark"
    );

    let s = rows(
        &[ty("string")],
        &[strings(&[
            None,
            Some(""),
            Some("a"),
            Some("a\u{0}"),
            Some("ab"),
            Some("b"),
        ])],
    );
    assert!(s.windows(2).all(|w| w[0] < w[1]), "strings");
}

#[test]
fn key_groups_are_the_routing_function_over_normalized_columns() {
    let encoder = NormKeyEncoder::new(&[ty("double")]).expect("encoder");
    let kg = encoder
        .key_groups(&[doubles(&[
            -0.0,
            0.0,
            f64::from_bits(0x7ff0_0000_0000_0123),
            f64::NAN,
            2.5,
        ])])
        .expect("routes");
    assert_eq!(kg[0], kg[1], "-0.0 and 0.0 are one key group");
    assert_eq!(kg[2], kg[3], "every NaN is one key group");
    let mut h = Vec::new();
    hash_columns(&[&Float64Array::from(vec![0.0, 2.5])], &mut h).expect("hash");
    assert_eq!(u32::from(kg[1]), key_group(h[0]));
    assert_eq!(u32::from(kg[4]), key_group(h[1]));
    assert!(kg.iter().all(|&g| u32::from(g) < KEY_GROUPS));

    let lcase =
        NormKeyEncoder::new(&[ty("string collate utf8_lcase"), ty("int")]).expect("encoder");
    let kg = lcase
        .key_groups(&[strings(&[Some("A"), Some("a")]), ints(&[Some(1), Some(1)])])
        .expect("routes");
    assert_eq!(kg[0], kg[1], "a collated key groups by its collation key");

    let nested = NormKeyEncoder::new(&[ty("array<int>")]).expect("encoder");
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<
        arrow_array::types::Int32Type,
        _,
        _,
    >(vec![Some(vec![Some(1)])]));
    let error = nested
        .key_groups(&[list])
        .expect_err("H_kg v1 routes no nested key");
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn key_format_is_one() {
    assert_eq!(
        KEY_FORMAT, 1,
        "a new norm or key-group encoding is a new KEY_FORMAT"
    );
}

#[test]
fn variant_is_not_a_key_type() {
    let error = NormKeyEncoder::new(&[ty("variant")]).expect_err("variant");
    assert_eq!(error.error_class(), ErrorClass::InternalError);
}
