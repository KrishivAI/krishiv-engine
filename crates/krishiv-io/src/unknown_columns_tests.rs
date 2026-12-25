// SPDX-License-Identifier: Apache-2.0
//! The check for file columns the table schema does not have.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;

use super::check;
use crate::request::{ColumnPath, FieldMapping, ScanRequest};

fn f(name: &str, dt: DataType) -> Field {
    Field::new(name, dt, true)
}

fn int(name: &str) -> Field {
    f(name, DataType::Int32)
}

fn record(name: &str, fields: Vec<Field>) -> Field {
    f(name, DataType::Struct(Fields::from(fields)))
}

fn list(name: &str, item: Field) -> Field {
    f(name, DataType::List(Arc::new(item)))
}

fn map(name: &str, value: Field) -> Field {
    let key = Field::new("key", DataType::Utf8, false);
    let entries = DataType::Struct(Fields::from(vec![key, value]));
    let entries = Field::new("entries", entries, false);
    f(name, DataType::Map(Arc::new(entries), false))
}

fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

/// The field a refusal names.
fn named_field(message: &str) -> String {
    let (_, rest) = message.split_once("has the field ").unwrap();
    rest.split_once(" that is not").unwrap().0.to_owned()
}

/// The field the check names, or `None` when it passes.
fn found(req: &ScanRequest, file: Vec<Field>) -> Option<String> {
    let e = check(req, &Schema::new(file)).err()?;
    assert_eq!(e.error_class(), ErrorClass::KrishivUnknownFieldInRecord);
    Some(named_field(&e.to_string()))
}

fn table(fields: Vec<Field>) -> ScanRequest {
    ScanRequest::all(schema(fields))
}

#[test]
fn a_new_column_is_found_whatever_the_scan_reads() {
    let t = schema(vec![int("a"), int("b")]);
    for projection in [vec![], vec![ColumnPath::new("a")]] {
        let req = ScanRequest::new(Arc::clone(&t), projection);
        assert_eq!(found(&req, vec![int("b"), int("a")]), None);
        assert_eq!(found(&req, vec![int("a")]), None);
        let file = vec![int("a"), int("c"), int("b")];
        assert_eq!(found(&req, file).as_deref(), Some("c"));
    }
}

#[test]
fn new_nested_fields_are_found_by_path() {
    let t = table(vec![
        record("s", vec![int("x")]),
        list("l", record("element", vec![int("x")])),
        map("m", record("value", vec![int("x")])),
    ]);
    let both = || vec![int("x"), int("y.z")];
    let cases = [
        (record("s", both()), "s.`y.z`"),
        (list("l", record("item", both())), "l.element.`y.z`"),
        (map("m", record("value", both())), "m.value.`y.z`"),
    ];
    for (file, path) in cases {
        assert_eq!(found(&t, vec![file]).as_deref(), Some(path));
    }
}

#[test]
fn another_type_is_not_a_new_column() {
    let t = table(vec![int("a"), record("s", vec![int("x")])]);
    let file = vec![record("a", vec![int("n")]), f("s", DataType::Utf8)];
    assert_eq!(found(&t, file), None);
}

#[test]
fn names_match_as_the_mapping_says() {
    let mut t = table(vec![int("Id"), record("S", vec![int("X")])]);
    let file = || vec![int("id"), record("s", vec![int("x")])];
    assert_eq!(found(&t, file()), None);
    t.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    assert_eq!(found(&t, file()).as_deref(), Some("id"));
}

#[test]
fn a_partition_column_in_the_file_is_not_new() {
    let mut t = table(vec![int("a")]);
    t.partition_columns = vec!["Day".to_owned()];
    assert_eq!(found(&t, vec![int("a"), int("day")]), None);
}
