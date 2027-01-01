// SPDX-License-Identifier: Apache-2.0

//! Tests of the typed message columns.

use super::*;

#[test]
fn one_document_allows_only_whitespace_after_the_object() {
    for ok in [
        "",
        "  ",
        "{}",
        " {\"a\":1}\r\n\t ",
        r#"{"s":"}]{"}"#,
        r#"{'s':"'}"}"#,
        r#"{"s":"\"}"}"#,
        r#"{"l":[{"m":[]}]}"#,
        // Left for the kernel to refuse.
        "[1] 2",
        "{\"a\":",
    ] {
        assert!(one_document(ok), "{ok:?}");
    }
    for bad in ["{} x", "{}{}", "{}]", "{} \u{a0}", r#"{"s":"\\"} x"#] {
        assert!(!one_document(bad), "{bad:?}");
    }
}

#[test]
fn the_corrupt_record_column_takes_a_name_the_message_lacks() {
    use arrow_schema::{Field, Fields};
    let s = |names: &[&str]| {
        ArrowType::Struct(Fields::from(
            names
                .iter()
                .map(|n| Field::new(*n, ArrowType::Utf8, true))
                .collect::<Vec<_>>(),
        ))
    };
    assert_eq!(unused_field_name(&s(&["a"])), "_corrupt_record");
    assert_eq!(
        unused_field_name(&s(&["_corrupt_record", "_corrupt_record_"])),
        "_corrupt_record__"
    );
}

#[test]
fn json_schemas_map_to_spark_types() {
    let v: Value = serde_json::json!({
        "type": "object",
        "properties": {
            "b": {"type": "boolean"},
            "a": {"type": ["number", "null"]},
            "n": {"type": "integer"},
            "s": {"type": "string", "format": "date-time"},
            "l": {"type": "array", "items": {"type": "integer"}},
            "o": {"type": "object"},
            "u": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
            "w": {"type": "object", "properties": {"x": {"type": "number"}}}
        }
    });
    assert_eq!(
        json_schema_type(&v, 0).sql(),
        "STRUCT<a: DOUBLE, b: BOOLEAN, l: ARRAY<BIGINT>, n: BIGINT, o: MAP<STRING, STRING>, \
         s: STRING, u: STRING, w: STRUCT<x: DOUBLE>>"
    );
    let mut deep = serde_json::json!({"type": "integer"});
    for _ in 0..100 {
        deep = serde_json::json!({"type": "array", "items": deep});
    }
    // An array at each depth up to MAX_DEPTH (32), then STRING.
    let want = format!("{}STRING{}", "ARRAY<".repeat(33), ">".repeat(33));
    assert_eq!(json_schema_type(&deep, 0).sql(), want);
}

#[test]
fn message_schemas_are_structs_or_field_lists() {
    for ddl in ["x DOUBLE, label STRING", "struct<x: double, label: string>"] {
        assert_eq!(
            message_schema(ddl).unwrap().sql(),
            "STRUCT<x: DOUBLE, label: STRING>"
        );
    }
    for bad in ["int", "x", "x NOPE", ""] {
        let e = message_schema(bad).unwrap_err().into_error("f");
        assert_eq!(
            e.error_class(),
            krishiv_common::error::ErrorClass::KrishivInvalidFormatOptionValue,
            "{bad}: {e}"
        );
    }
}
