// SPDX-License-Identifier: Apache-2.0
//! `norm()` goldens (design `0.4-M1-incrementalization.md` §3 r6 R5): fixed bytes for `'a'`, `'ab'`, `''`, NULL and
//! a two-column key, prefix scans that return only their own key's entries, float and collation normalization, and
//! the key size cap.

use std::collections::BTreeMap;
use std::ops::Bound;

use arrow_array::types::Float64Type;
use arrow_array::{Float64Array, Int32Array, ListArray, StringArray, StructArray};
use arrow_schema::{DataType as A, Field, Fields};
use krishiv_common::error::ErrorClass;
use krishiv_types::parse_data_type;

use super::*;

fn ty(s: &str) -> DataType {
    parse_data_type(s).expect("type parses")
}

fn rows(types: &[DataType], columns: &[ArrayRef]) -> Vec<Vec<u8>> {
    let encoder = NormKeyEncoder::new(types).expect("encoder");
    let rows = encoder.encode(columns).expect("encodes");
    rows.iter().map(|r| r.as_ref().to_vec()).collect()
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

// arrow-row: 0x02 valid non-empty, 8-byte mini blocks, then the length of the last block; 0x01 empty; 0x00 NULL.
const GOLDEN_STRINGS: [&str; 4] = ["02610000000000000001", "02616200000000000002", "01", "00"];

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

// (-1, 'x'), (1, NULL), (NULL, ''): an int is 0x01 then big-endian with the sign bit flipped; NULL is 0x00 and zeros.
const GOLDEN_TWO_COLUMNS: [&str; 3] = [
    "017fffffff02780000000000000001",
    "018000000100",
    "000000000001",
];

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
    for prefixes in [prefixes, two] {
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
