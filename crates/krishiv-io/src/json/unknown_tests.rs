// SPDX-License-Identifier: Apache-2.0
//! `with_unknown_fields_error`: which record members count as new fields.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use serde_json::json;

use super::tests::{ddl, options, read, rows_of};
use crate::options::FormatOptions;
use crate::request::{ColumnPath, ScanRequest};

/// The field a refusal names.
fn named_field(message: &str) -> String {
    let from = message.find("field ").expect("field") + "field ".len();
    let to = message.find(" that").expect("that");
    message[from..to].to_owned()
}

/// The unknown field `data` is refused for, or `None` when it reads.
fn unknown_with(data: &str, o: FormatOptions, req: &ScanRequest) -> Option<String> {
    match read(data.as_bytes(), &o.with_unknown_fields_error(true), req) {
        Ok(_) => None,
        Err(e) => {
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnknownFieldInRecord,
                "{e}"
            );
            Some(named_field(&e.to_string()))
        }
    }
}

fn unknown(data: &str, schema: SchemaRef) -> Option<String> {
    unknown_with(data, options(&json!({})), &ScanRequest::all(schema))
}

fn nested() -> SchemaRef {
    let st = || DataType::Struct(Fields::from(vec![Field::new("a", DataType::Utf8, true)]));
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", st(), true),
        ])),
        false,
    );
    Arc::new(Schema::new(vec![
        Field::new("s", st(), true),
        Field::new(
            "l",
            DataType::List(Arc::new(Field::new("element", st(), true))),
            true,
        ),
        Field::new("m", DataType::Map(Arc::new(entries), false), true),
    ]))
}

#[test]
fn the_check_is_off_unless_asked_for() {
    let req = ScanRequest::all(ddl("a bigint"));
    let b = read(br#"{"a":1,"b":2}"#, &options(&json!({})), &req).expect("reads");
    assert_eq!(rows_of(&b).len(), 1);
}

#[test]
fn a_top_level_member_outside_the_schema_is_named() {
    let s = || ddl("a bigint, b string");
    assert_eq!(unknown("{\"a\":1}\n{\"b\":\"x\",\"a\":2}", s()), None);
    assert_eq!(
        unknown("{\"a\":1}\n{\"a\":2,\"c\":3}", s()).as_deref(),
        Some("c")
    );
    // Names match exactly; one that is not plain is quoted.
    assert_eq!(unknown(r#"{"A":1}"#, s()).as_deref(), Some("A"));
    assert_eq!(unknown(r#"{"x.y":1}"#, s()).as_deref(), Some("`x.y`"));
}

#[test]
fn nested_members_are_named_by_path() {
    assert_eq!(
        unknown(
            r#"{"s":{"a":"1"},"l":[{"a":"1"}],"m":{"k":{"a":"1"}}}"#,
            nested()
        ),
        None
    );
    assert_eq!(
        unknown(r#"{"s":{"b":1}}"#, nested()).as_deref(),
        Some("s.b")
    );
    assert_eq!(
        unknown(r#"{"l":[null,{"b":1}]}"#, nested()).as_deref(),
        Some("l.element.b")
    );
    assert_eq!(
        unknown(r#"{"m":{"k":{"b":1}}}"#, nested()).as_deref(),
        Some("m.value.b")
    );
}

#[test]
fn a_value_of_another_shape_is_not_a_new_field() {
    assert_eq!(unknown(r#"{"s":[{"b":1}]}"#, nested()), None);
    // A string column holds the whole object.
    assert_eq!(unknown(r#"{"a":{"b":{"c":1}}}"#, ddl("a string")), None);
}

#[test]
fn columns_not_read_are_known_and_new_ones_are_still_found() {
    for projection in [vec![ColumnPath::new("a")], vec![]] {
        let req = ScanRequest::new(ddl("a bigint, b string"), projection);
        assert_eq!(
            unknown_with(r#"{"a":1,"b":"x"}"#, options(&json!({})), &req),
            None
        );
        let found = unknown_with(r#"{"a":1,"c":1}"#, options(&json!({})), &req);
        assert_eq!(found.as_deref(), Some("c"));
    }
}

#[test]
fn partition_and_corrupt_record_columns_are_known() {
    let mut req = ScanRequest::all(ddl("a bigint"));
    req.partition_columns = vec!["day".to_owned()];
    let data = r#"{"a":1,"day":"x","_corrupt_record":"y"}"#;
    assert_eq!(unknown_with(data, options(&json!({})), &req), None);
}

#[test]
fn every_row_of_a_top_level_array_is_checked() {
    assert_eq!(
        unknown(r#"[{"a":1},{"c":1}]"#, ddl("a bigint")).as_deref(),
        Some("c")
    );
    assert_eq!(unknown(r#"[{"c":1},2]"#, ddl("a bigint")), None);
}

#[test]
fn malformed_records_count_only_when_they_parse() {
    assert_eq!(unknown(r#"{"a":1,"c":"#, ddl("a bigint")), None);
    // Malformed by type alone: its names are readable.
    assert_eq!(
        unknown(r#"{"a":"x","c":1}"#, ddl("a bigint")).as_deref(),
        Some("c")
    );
}

#[test]
fn members_inference_drops_are_not_new_fields() {
    let s = || ddl("a bigint");
    for data in [
        r#"{"":1}"#,
        r#"{"c":{}}"#,
        r#"{"c":{"":1}}"#,
        r#"{"c":[{},null]}"#,
    ] {
        assert_eq!(unknown(data, s()), None, "{data}");
    }
    for data in [
        r#"{"c":null}"#,
        r#"{"c":""}"#,
        r#"{"c":[]}"#,
        r#"{"c":{"d":null}}"#,
    ] {
        assert_eq!(unknown(data, s()).as_deref(), Some("c"), "{data}");
        let o = options(&json!({"dropFieldIfAllNull": "true"}));
        assert_eq!(
            unknown_with(data, o, &ScanRequest::all(s())),
            None,
            "{data}"
        );
    }
}
