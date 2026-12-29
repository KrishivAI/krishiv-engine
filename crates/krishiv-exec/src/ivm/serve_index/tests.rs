// SPDX-License-Identifier: Apache-2.0
//! `ServeIndexOp`'s state (M5 test 7): the index follows the Δ, a retraction carries the stored row, and a
//! duplicate `+1`, a `-1` for an absent key or a repeated key in one Δ is `KRISHIV_MV_TABLE_STATE_MISMATCH` with
//! the state unchanged.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use krishiv_common::error::ErrorClass;
use krishiv_types::parse_data_type;

use super::*;

fn index() -> ServeIndex {
    index_of("bigint")
}

fn index_of(ty: &str) -> ServeIndex {
    ServeIndex::new(3, "mv", &[parse_data_type(ty).expect("type")]).expect("index")
}

fn apply(s: &mut ServeIndex, delta: &[(i64, &str, i64)]) -> Result<Vec<(String, i64)>> {
    let pk: ArrayRef = Arc::new(Int64Array::from(
        delta.iter().map(|d| d.0).collect::<Vec<_>>(),
    ));
    let rows: Vec<Vec<u8>> = delta.iter().map(|d| d.1.as_bytes().to_vec()).collect();
    let w: Vec<i64> = delta.iter().map(|d| d.2).collect();
    Ok(s.apply(&[pk], &rows, &w)?
        .into_iter()
        .map(|o| (String::from_utf8(o.row).expect("utf8"), o.weight))
        .collect())
}

fn class(e: &KrishivError) -> Option<ErrorClass> {
    Some(e.error_class())
}

fn stored(s: &ServeIndex) -> Vec<String> {
    s.entries()
        .map(|(_, v)| String::from_utf8(v.to_vec()).expect("utf8"))
        .collect()
}

#[test]
fn state_name_is_pk() {
    assert_eq!(index().state_name(), "pk.k1");
}

#[test]
fn puts_and_deletes_follow_the_delta() {
    let mut s = index();
    apply(&mut s, &[(1, "a", 1), (2, "b", 1)]).expect("insert");
    assert_eq!(stored(&s), ["a", "b"]);
    apply(&mut s, &[(1, "a", -1)]).expect("delete");
    assert_eq!(stored(&s), ["b"]);
}

#[test]
fn a_retract_and_put_pair_is_one_put() {
    let mut s = index();
    apply(&mut s, &[(1, "old", 1)]).expect("insert");
    let out = apply(&mut s, &[(1, "stale", -1), (1, "new", 1)]).expect("update");
    assert_eq!(stored(&s), ["new"]);
    // The retraction carries the stored row, not the one the plan recomputed.
    assert_eq!(out, [("old".to_owned(), -1), ("new".to_owned(), 1)]);
}

#[test]
fn a_duplicate_plus_is_a_state_mismatch_and_changes_nothing() {
    let mut s = index();
    apply(&mut s, &[(1, "a", 1)]).expect("insert");
    let e = apply(&mut s, &[(2, "x", 1), (1, "dup", 1)]).expect_err("duplicate");
    assert_eq!(class(&e), Some(ErrorClass::KrishivMvTableStateMismatch));
    assert_eq!(stored(&s), ["a"]);
}

#[test]
fn a_retraction_of_an_absent_key_is_a_state_mismatch() {
    let mut s = index();
    let e = apply(&mut s, &[(9, "a", -1)]).expect_err("absent");
    assert_eq!(class(&e), Some(ErrorClass::KrishivMvTableStateMismatch));
}

#[test]
fn two_rows_for_one_key_in_one_delta_are_a_state_mismatch() {
    let mut s = index();
    let e = apply(&mut s, &[(1, "a", 1), (1, "b", 1)]).expect_err("two plus");
    assert_eq!(class(&e), Some(ErrorClass::KrishivMvTableStateMismatch));
    apply(&mut s, &[(1, "a", 1)]).expect("insert");
    let e = apply(&mut s, &[(1, "a", -1), (1, "a", -1)]).expect_err("two minus");
    assert_eq!(class(&e), Some(ErrorClass::KrishivMvTableStateMismatch));
    assert_eq!(stored(&s), ["a"]);
}

#[test]
fn a_weight_other_than_one_is_a_state_mismatch() {
    let mut s = index();
    let e = apply(&mut s, &[(1, "a", 2)]).expect_err("weight");
    assert_eq!(class(&e), Some(ErrorClass::KrishivMvTableStateMismatch));
}

#[test]
fn mismatched_lengths_are_internal() {
    let mut s = index();
    let pk: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let e = s.apply(&[pk], &[], &[1]).expect_err("lengths");
    assert_eq!(class(&e), Some(ErrorClass::InternalError));
}

#[test]
fn an_update_may_put_before_it_retracts() {
    let mut s = index();
    apply(&mut s, &[(1, "old", 1)]).expect("insert");
    let out = apply(&mut s, &[(1, "new", 1), (1, "stale", -1)]).expect("update");
    assert_eq!(stored(&s), ["new"]);
    assert_eq!(out, [("new".to_owned(), 1), ("old".to_owned(), -1)]);
}

/// Applies `+1` rows under a key of one column, and returns the stored count
/// or the error's class.
fn put(ty: &str, key: ArrayRef) -> std::result::Result<usize, Option<ErrorClass>> {
    let mut s = index_of(ty);
    let rows: Vec<Vec<u8>> = (0..key.len()).map(|i| i.to_le_bytes().to_vec()).collect();
    let w = vec![1; key.len()];
    s.apply(&[key], &rows, &w).map_err(|e| class(&e))?;
    Ok(s.entries().count())
}

#[test]
fn a_null_key_is_one_key() {
    let two: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(0)]));
    assert_eq!(put("bigint", two), Ok(2));
    let same: ArrayRef = Arc::new(Int64Array::from(vec![None, None]));
    assert_eq!(
        put("bigint", same),
        Err(Some(ErrorClass::KrishivMvTableStateMismatch))
    );
}

/// Keys are normalized as Spark groups them: `-0.0` is `0.0` and every NaN is
/// one NaN.
#[test]
fn float_keys_are_normalized() {
    for pair in [[0.0, -0.0], [f64::NAN, -f64::NAN]] {
        let key: ArrayRef = Arc::new(Float64Array::from(pair.to_vec()));
        assert_eq!(
            put("double", key),
            Err(Some(ErrorClass::KrishivMvTableStateMismatch)),
            "{pair:?}"
        );
    }
}

#[test]
fn a_collated_key_compares_by_its_collation() {
    let key: ArrayRef = Arc::new(StringArray::from(vec!["a", "A"]));
    assert_eq!(
        put("string collate UTF8_LCASE", key),
        Err(Some(ErrorClass::KrishivMvTableStateMismatch))
    );
    let key: ArrayRef = Arc::new(StringArray::from(vec!["a", "A"]));
    assert_eq!(put("string", key), Ok(2));
}

#[test]
fn a_two_column_key_is_compared_whole() {
    let types = ["bigint", "string"].map(|t| parse_data_type(t).expect("type"));
    let mut s = ServeIndex::new(3, "mv", &types).expect("index");
    let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2]));
    let b: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "x"]));
    let rows = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
    s.apply(&[a, b], &rows, &[1, 1, 1]).expect("three keys");
    assert_eq!(s.entries().count(), 3);
}
