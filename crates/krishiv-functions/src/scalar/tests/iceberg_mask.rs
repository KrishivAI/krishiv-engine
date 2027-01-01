// SPDX-License-Identifier: Apache-2.0
//! Binding of the column masks of an Iceberg REST catalog's read restrictions; the values themselves are tested in
//! `krishiv_kernels::iceberg_mask`.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;

use super::{BindOptions, bind_scalar, bytes, class, col, lit, owned, strs, text};
use crate::scalar::{BindArg, QuerySalt};

const PLAIN: &str = "__iceberg_mask";
const SALTED: &str = "__iceberg_mask_salted";
const LOCAL: &str = "sha-256-query-local";

fn salted(byte: u8) -> BindOptions {
    BindOptions::new().with_query_salt(Some(QuerySalt::from_bytes(&[byte; 16]).unwrap()))
}

/// `action` over a string column, bound under `name`.
fn masked(name: &str, action: &str, v: &[Option<&str>], opts: &BindOptions) -> Vec<Option<String>> {
    let (action, column) = (strs(&[Some(action)]), strs(v));
    let args = [
        BindArg::Literal(Arc::clone(&action)),
        column.data_type().clone().into(),
    ];
    let f = bind_scalar(name, &args, opts).unwrap();
    text(&f.invoke(&[lit(&action), col(&column)], v.len()).unwrap())
}

fn refusal(name: &str, action: BindArg, opts: &BindOptions) -> ErrorClass {
    let column = strs(&[Some("a")]);
    let args = [action, column.data_type().clone().into()];
    class(&bind_scalar(name, &args, opts).map(|_| ()).unwrap_err())
}

#[test]
fn a_mask_keeps_null_unless_its_value_is_fixed() {
    let v = [Some("Ab-12é"), None];
    let opts = BindOptions::new();
    assert_eq!(
        masked(PLAIN, "mask-alphanum", &v, &opts),
        owned(&[Some("xx-nnx"), None])
    );
    assert_eq!(
        masked(PLAIN, "mask-to-fixed-value:_", &v, &opts),
        owned(&[Some("XXXXXXXX"), Some("XXXXXXXX")])
    );
}

#[test]
fn a_salted_digest_depends_on_the_salt_alone() {
    let v = [Some("a"), Some("a"), Some("b"), None];
    let one = masked(SALTED, LOCAL, &v, &salted(1));
    assert_eq!(one[0], one[1]);
    assert_ne!(one[0], one[2]);
    assert_eq!(one[3], None);
    assert_eq!(one, masked(SALTED, LOCAL, &v, &salted(1)));
    let two = masked(SALTED, LOCAL, &v, &salted(2));
    assert_ne!(one[0], two[0]);
    // The digest without a salt is not the salted one either.
    let global = masked(PLAIN, "sha-256-global", &v, &salted(1));
    assert_ne!(global[0], one[0]);
}

#[test]
fn a_mask_that_cannot_be_applied_does_not_bind() {
    let literal = |s: Option<&str>| BindArg::Literal(strs(&[s]));
    // A salted mask without the query's salt: never a digest without one.
    assert_eq!(
        refusal(SALTED, literal(Some(LOCAL)), &BindOptions::new()),
        ErrorClass::InternalError
    );
    // The salted action under the other name, and the reverse.
    for (name, action) in [(PLAIN, LOCAL), (SALTED, "sha-256-global")] {
        refusal(name, literal(Some(action)), &salted(1));
    }
    // An unknown action, a NULL one, and one that is no constant.
    refusal(PLAIN, literal(Some("mask-everything")), &salted(1));
    refusal(PLAIN, literal(None), &salted(1));
    refusal(PLAIN, strs(&[]).data_type().clone().into(), &salted(1));
}

#[test]
fn a_salt_is_long_enough_and_never_printed() {
    assert!(QuerySalt::from_bytes(&[7; 15]).is_err());
    let salt = QuerySalt::from_bytes(&[7; 16]).unwrap();
    assert_eq!(format!("{salt:?}"), "QuerySalt(..)");
    assert!(!format!("{:?}", salted(7)).contains("7, 7"));
    assert_ne!(
        QuerySalt::random().unwrap().as_bytes(),
        QuerySalt::random().unwrap().as_bytes()
    );
}

#[test]
fn a_binary_column_stays_binary() {
    let (action, column) = (strs(&[Some("sha-256-global")]), bytes(&[Some(b"a"), None]));
    let args = [
        BindArg::Literal(Arc::clone(&action)),
        column.data_type().clone().into(),
    ];
    let f = bind_scalar(PLAIN, &args, &BindOptions::new()).unwrap();
    let out = f.invoke(&[lit(&action), col(&column)], 2).unwrap();
    assert_eq!(out.data_type(), column.data_type());
    assert!(out.is_null(1) && !out.is_null(0));
}
