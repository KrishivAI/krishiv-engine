// SPDX-License-Identifier: Apache-2.0
//! Tests of the partition fields in an option.

use super::*;

fn column(parts: &[&str]) -> TransformArg {
    TransformArg::Column(parts.iter().map(|p| (*p).to_owned()).collect())
}

#[test]
fn columns_and_transforms_are_read() {
    let fields = parse(" days(ts) , bucket( 16, id ),region, a.b").unwrap();
    assert_eq!(
        fields,
        [
            FieldTransform::new("days", vec![column(&["ts"])]),
            FieldTransform::new("bucket", vec![TransformArg::Integer(16), column(&["id"])]),
            FieldTransform::new("identity", vec![column(&["region"])]),
            FieldTransform::new("identity", vec![column(&["a", "b"])]),
        ]
    );
}

#[test]
fn a_quoted_name_may_hold_commas_and_parentheses() {
    let fields = parse("`a,(b`, days(`c``)d`)").unwrap();
    assert_eq!(
        fields,
        [
            FieldTransform::new("identity", vec![column(&["a,(b"])]),
            FieldTransform::new("days", vec![column(&["c`)d"])]),
        ]
    );
}

#[test]
fn anything_else_is_refused() {
    for text in [
        "",
        "a,",
        ",a",
        "a b",
        "days(ts",
        "days ts)",
        "days(ts) x",
        "`a",
        "weeks(ts)",
        "bucket(id)",
        "bucket(0, id)",
        "days()",
        "days(a, b)",
        "days(3)",
    ] {
        assert!(parse(text).is_err(), "{text:?} was read");
    }
}
