// SPDX-License-Identifier: Apache-2.0
//! `ServeIndexOp`'s state (M5 test 7): the index follows the Δ, a retraction carries the stored row, and a
//! duplicate `+1`, a `-1` for an absent key or a repeated key in one Δ is `KRISHIV_MV_TABLE_STATE_MISMATCH` with
//! the state unchanged.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array};
use krishiv_common::error::ErrorClass;
use krishiv_types::parse_data_type;

use super::*;

fn index() -> ServeIndex {
    ServeIndex::new(3, "mv", &[parse_data_type("bigint").expect("type")]).expect("index")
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
