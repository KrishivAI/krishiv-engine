// SPDX-License-Identifier: Apache-2.0
//! What a row may bring as payload and schema, and what happens to a row that is wrong.

use arrow_array::types::{Decimal128Type, Int32Type, Int64Type};
use krishiv_kernels::cast::FixedOffset;
use krishiv_kernels::variant::{VariantColumnBuilder, cast_to_variant};

use super::*;

fn reader_of(kind: PayloadKind, max_columns: usize) -> PayloadReader {
    let rules = evolve::Rules {
        case_sensitive: false,
        max_columns,
    };
    PayloadReader::new(
        kind,
        rules,
        TypeGrammar::default(),
        Arc::new(FixedOffset(0)),
    )
}

fn strings<const N: usize>(values: [Option<&str>; N]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn read_all(reader: &mut PayloadReader, payload: &ArrayRef, schemas: &ArrayRef) -> PayloadRows {
    let rows: Vec<u32> = (0..u32::try_from(payload.len()).unwrap()).collect();
    reader.read(payload, schemas, &rows, 0).unwrap()
}

/// Reads JSON rows that all have `schema`.
fn json(rows: &[&str], schema: &str) -> PayloadRows {
    let payload: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
    let schemas: ArrayRef = Arc::new(StringArray::from(vec![schema; rows.len()]));
    read_all(&mut reader_of(PayloadKind::Json, 100), &payload, &schemas)
}

fn longs(group: &SameSchema, column: usize) -> Vec<Option<i64>> {
    let values = group.values.as_struct().column(column);
    values.as_primitive::<Int64Type>().iter().collect()
}

fn unread(rows: &PayloadRows) -> Vec<u32> {
    rows.unread.iter().map(|u| u.row).collect()
}

/// The reason why the only row was refused.
fn refused(payload: &str, schema: &str) -> String {
    let found = json(&[payload], schema);
    assert!(found.read.is_empty(), "{payload} was read as {schema}");
    let [only] = found.unread.as_slice() else {
        panic!("{:?}", found.unread);
    };
    only.reason.clone()
}

#[test]
fn rows_are_grouped_by_their_schema() {
    let payload = strings([
        Some(r#"{"id": 1}"#),
        Some(r#"{"n": 7, "id": 2}"#),
        Some(r#"{"id": 3}"#),
    ]);
    let schemas = strings([
        Some("id BIGINT"),
        Some("id BIGINT, n INT NOT NULL"),
        Some("id BIGINT"),
    ]);
    let found = read_all(&mut reader_of(PayloadKind::Json, 100), &payload, &schemas);
    assert!(found.unread.is_empty());
    let [one, two] = found.read.as_slice() else {
        panic!("{:?}", found.read);
    };
    assert_eq!(one.rows, [0, 2]);
    assert_eq!(longs(one, 0), [Some(1), Some(3)]);
    assert_eq!(two.rows, [1]);
    assert!(
        two.schema
            .fields()
            .iter()
            .all(krishiv_types::StructField::nullable)
    );
    let n = two.values.as_struct().column(1).as_primitive::<Int32Type>();
    assert_eq!(n.value(0), 7);
}

#[test]
fn only_the_asked_rows_are_read() {
    let payload = strings([Some("no json"), Some(r#"{"id": 2}"#)]);
    let schemas = strings([Some("id BIGINT"), Some("id BIGINT")]);
    let mut reader = reader_of(PayloadKind::Json, 100);
    let found = reader.read(&payload, &schemas, &[1], 0).unwrap();
    assert!(found.unread.is_empty());
    assert_eq!(found.read[0].rows, [1]);
}

#[test]
fn a_bad_row_leaves_the_others() {
    let mut rows = vec![r#"{"id": 5}"#; 9];
    rows[0] = r#"{"id": "x"}"#;
    rows[4] = r#"{"id": "#;
    rows[8] = "";
    let found = json(&rows, "id BIGINT");
    assert_eq!(unread(&found), [0, 4, 8]);
    assert_eq!(found.read.len(), 1);
    assert_eq!(found.read[0].rows, [1, 2, 3, 5, 6, 7]);
    assert_eq!(longs(&found.read[0], 0), vec![Some(5); 6]);
}

#[test]
fn a_batch_of_bad_rows_gives_no_group() {
    let found = json(&["1", "2", "[", "null"], "id BIGINT");
    assert_eq!(unread(&found), [0, 1, 2, 3]);
    assert!(found.read.is_empty());
}

#[test]
fn a_missing_field_is_null_and_an_unknown_one_is_ignored() {
    let found = json(&[r#"{"b": 1, "other": true}"#], "a BIGINT, b BIGINT");
    assert_eq!(longs(&found.read[0], 0), [None]);
    assert_eq!(longs(&found.read[0], 1), [Some(1)]);
}

#[test]
fn an_array_of_objects_is_not_one_row() {
    refused(r#"[{"id": 1}, {"id": 2}]"#, "id BIGINT");
}

#[test]
fn null_columns_are_refused() {
    let payload = strings([None, Some("{}")]);
    let schemas = strings([Some("id BIGINT"), None]);
    let found = read_all(&mut reader_of(PayloadKind::Json, 100), &payload, &schemas);
    assert_eq!(unread(&found), [0, 1]);
    assert!(found.unread[0].reason.contains("payload column is NULL"));
    assert!(found.unread[1].reason.contains("schema column is NULL"));
}

#[test]
fn a_schema_must_be_a_short_list_of_columns() {
    assert!(refused("1", "INT").contains("not a list of columns"));
    assert!(refused("{}", "id NOTATYPE").contains("not valid"));
    assert!(refused("{}", "STRUCT<>").contains("no columns"));
    let long = format!("id BIGINT COMMENT '{}'", "x".repeat(MAX_SCHEMA_BYTES));
    let reason = refused("{}", &long);
    assert!(reason.contains("bytes long"));
    assert!(reason.len() < 200);
}

#[test]
fn a_schema_is_nested_sixteen_levels_at_most() {
    let nested = |levels: usize| format!("a {}INT{}", "ARRAY<".repeat(levels), ">".repeat(levels));
    assert_eq!(json(&["{}"], &nested(MAX_SCHEMA_DEPTH)).read.len(), 1);
    assert!(refused("{}", &nested(MAX_SCHEMA_DEPTH + 1)).contains("levels deep"));
}

#[test]
fn a_schema_has_no_more_columns_than_the_sink_allows() {
    let schemas = strings([Some("a INT, b INT"), Some("a INT, b INT, c INT")]);
    let payload = strings([Some("{}"), Some("{}")]);
    let found = read_all(&mut reader_of(PayloadKind::Json, 2), &payload, &schemas);
    assert_eq!(found.read[0].rows, [0]);
    assert_eq!(unread(&found), [1]);
}

#[test]
fn a_reason_quotes_little_of_the_row() {
    let payload = format!(r#"{{"id": "x", "s": "{}"}}"#, "y".repeat(10_000));
    let reason = refused(&payload, "id BIGINT, s STRING");
    assert!(reason.contains("cannot be read as"), "{reason}");
    assert!(!reason.contains("PERMISSIVE"), "{reason}");
    assert!(reason.chars().count() < 3 * MAX_QUOTED, "{reason}");
}

#[test]
fn the_schemas_are_kept_within_a_limit() {
    let mut reader = reader_of(PayloadKind::Json, 100);
    for i in 0..MAX_CACHED + 5 {
        reader.declared(&format!("c{i} INT")).unwrap();
    }
    assert!(reader.schemas.len() <= MAX_CACHED);
    let kept: usize = reader.schemas.keys().map(String::len).sum();
    assert_eq!(reader.cached, kept);
}

#[test]
fn a_variant_is_cast_and_a_wrong_or_malformed_one_is_refused() {
    let mut rows = VariantColumnBuilder::with_capacity(3);
    let good = json(&[r#"{"d": 1.5}"#], "d DECIMAL(3,1)");
    let good = cast_to_variant(&good.read[0].values, &declared_type("d DECIMAL(3,1)"));
    let good = good.unwrap();
    let good = krishiv_kernels::variant::VariantColumn::new(&good).unwrap();
    let (metadata, value) = good.raw(0).unwrap();
    rows.append(metadata, value);
    // The variant v1 encoding: no names, and the value `true`.
    rows.append(&[1, 0, 0], &[0b0000_0100]);
    rows.append(&[], &[]);
    let payload = rows.finish().unwrap();
    let schemas = strings([Some("d DECIMAL(3,1)"); 3]);
    let found = read_all(
        &mut reader_of(PayloadKind::Variant, 100),
        &payload,
        &schemas,
    );
    assert_eq!(unread(&found), [1, 2]);
    assert!(!found.unread[0].reason.contains("try_variant_get"));
    let values = found.read[0].values.as_struct().column(0);
    assert_eq!(values.as_primitive::<Decimal128Type>().value(0), 15);
}

fn declared_type(schema: &str) -> DataType {
    parse_data_type_in(&format!("struct<{schema}>"), TypeGrammar::default()).unwrap()
}

#[test]
fn the_payload_is_a_string_or_a_variant() {
    assert_eq!(PayloadKind::of(&DataType::String), Some(PayloadKind::Json));
    assert_eq!(
        PayloadKind::of(&DataType::Variant),
        Some(PayloadKind::Variant)
    );
    assert_eq!(PayloadKind::of(&DataType::Binary), None);
}

#[test]
fn the_error_names_the_table_and_the_reason() {
    let row = Unread {
        row: 3,
        reason: "the payload column is NULL".to_owned(),
    };
    let e = row.into_error("lake.raw.orders");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivStreamDynamicPayloadInvalid
    );
    assert!(e.message().contains("lake.raw.orders"));
    assert!(e.message().contains("payload column is NULL"));
}
