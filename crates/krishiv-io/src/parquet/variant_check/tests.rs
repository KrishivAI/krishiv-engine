// SPDX-License-Identifier: Apache-2.0
//! Tests of the `VARIANT` annotation read check against Spark 4.2.0's
//! messages (probe logs of the p4-1 lane, `tests/scripts/variant_parquet_read.scala`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema};
use krishiv_common::error::ErrorClass;
use parquet::basic::{LogicalType, Repetition, Type as PhysicalType, VariantType};
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};

use super::{Step, annotated_groups, check};
use crate::error::FormatError;

fn binary(name: &str) -> TypePtr {
    Arc::new(
        Type::primitive_type_builder(name, PhysicalType::BYTE_ARRAY)
            .with_repetition(Repetition::REQUIRED)
            .build()
            .unwrap(),
    )
}

fn variant(name: &str) -> TypePtr {
    Arc::new(
        Type::group_type_builder(name)
            .with_repetition(Repetition::REQUIRED)
            .with_logical_type(Some(LogicalType::Variant(VariantType {
                specification_version: Some(1),
            })))
            .with_fields(vec![binary("value"), binary("metadata")])
            .build()
            .unwrap(),
    )
}

fn group(name: &str, logical: Option<LogicalType>, fields: Vec<TypePtr>) -> TypePtr {
    Arc::new(
        Type::group_type_builder(name)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical)
            .with_fields(fields)
            .build()
            .unwrap(),
    )
}

/// `k`, `v` (variant), `s.x` (variant), `l` (list of variants), `m` (map
/// to variants), as Spark 4.2 writes them.
fn descr() -> SchemaDescriptor {
    let k = Arc::new(
        Type::primitive_type_builder("k", PhysicalType::INT64)
            .build()
            .unwrap(),
    );
    let list = group(
        "l",
        Some(LogicalType::List),
        vec![Arc::new(
            Type::group_type_builder("list")
                .with_repetition(Repetition::REPEATED)
                .with_fields(vec![variant("element")])
                .build()
                .unwrap(),
        )],
    );
    let key = Arc::new(
        Type::primitive_type_builder("key", PhysicalType::BYTE_ARRAY)
            .with_repetition(Repetition::REQUIRED)
            .with_logical_type(Some(LogicalType::String))
            .build()
            .unwrap(),
    );
    let map = group(
        "m",
        Some(LogicalType::Map),
        vec![Arc::new(
            Type::group_type_builder("key_value")
                .with_repetition(Repetition::REPEATED)
                .with_fields(vec![key, variant("value")])
                .build()
                .unwrap(),
        )],
    );
    let root = Type::group_type_builder("spark_schema")
        .with_fields(vec![
            k,
            variant("v"),
            group("s", None, vec![variant("x")]),
            list,
            map,
        ])
        .build()
        .unwrap();
    SchemaDescriptor::new(Arc::new(root))
}

fn variant_field(name: &str) -> Field {
    krishiv_types::DataType::Variant.to_arrow_field(name, true)
}

fn bin_struct(names: &[&str]) -> DataType {
    DataType::Struct(
        names
            .iter()
            .map(|n| Field::new(*n, DataType::Binary, true))
            .collect(),
    )
}

fn message(e: FormatError) -> String {
    let FormatError::Failed(e) = e else {
        panic!("expected FAILED_READ_FILE.NO_HINT's cause, got {e:?}");
    };
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp3071);
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == "msg")
        .map(|(_, v)| v.clone())
        .unwrap()
}

#[test]
fn finds_annotated_groups_at_every_depth() {
    let paths: Vec<Vec<Step>> = annotated_groups(&descr())
        .into_iter()
        .map(|a| a.path)
        .collect();
    let f = |n: &str| Step::Field(n.to_owned());
    assert_eq!(
        paths,
        vec![
            vec![f("v")],
            vec![f("s"), f("x")],
            vec![f("l"), Step::Element],
            vec![f("m"), Step::Value],
        ]
    );
}

#[test]
fn variant_reads_pass() {
    let requested = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        variant_field("v"),
        Field::new(
            "s",
            DataType::Struct(Fields::from(vec![variant_field("x")])),
            true,
        ),
    ]);
    check(&annotated_groups(&descr()), &requested, false).unwrap();
}

#[test]
fn a_struct_over_a_variant_is_refused_as_spark_prints_it() {
    // Spark 4.2.0: `v struct<value: binary, metadata: binary>`, only
    // `v.value` selected (pruned to `struct<value>`).
    let requested = Schema::new(vec![Field::new("v", bin_struct(&["value"]), true)]);
    let msg = message(check(&annotated_groups(&descr()), &requested, false).unwrap_err());
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group v (VARIANT(1)) {\n  required binary \
         value;\n} to be variant type but found STRUCT<value: BINARY>"
    );
    // Both fields selected (Spark 4.1.0's probe), in the read schema's order.
    let requested = Schema::new(vec![Field::new(
        "V",
        bin_struct(&["metadata", "value"]),
        true,
    )]);
    let msg = message(check(&annotated_groups(&descr()), &requested, false).unwrap_err());
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group v (VARIANT(1)) {\n  required binary \
         metadata;\n  required binary value;\n} to be variant type but found STRUCT<metadata: \
         BINARY, value: BINARY>"
    );
    // Case-sensitive: `V` is not `v`, so nothing is read there.
    check(&annotated_groups(&descr()), &requested, true).unwrap();
}

#[test]
fn a_string_over_a_variant_prints_the_whole_group() {
    let requested = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);
    let msg = message(check(&annotated_groups(&descr()), &requested, false).unwrap_err());
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group v (VARIANT(1)) {\n  required binary \
         value;\n  required binary metadata;\n} to be variant type but found STRING"
    );
}

#[test]
fn nested_list_and_map_variants_are_checked() {
    let nested = Schema::new(vec![Field::new(
        "s",
        DataType::Struct(Fields::from(vec![Field::new(
            "x",
            bin_struct(&["value", "missing"]),
            true,
        )])),
        true,
    )]);
    let msg = message(check(&annotated_groups(&descr()), &nested, false).unwrap_err());
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group x (VARIANT(1)) {\n  required binary \
         value;\n  optional binary missing;\n} to be variant type but found STRUCT<value: \
         BINARY, missing: BINARY>"
    );
    let list = Schema::new(vec![Field::new(
        "l",
        DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
        true,
    )]);
    let msg = message(check(&annotated_groups(&descr()), &list, false).unwrap_err());
    assert!(msg.contains("required group element (VARIANT(1))"), "{msg}");
    let map = Schema::new(vec![Field::new_map(
        "m",
        "key_value",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        false,
        true,
    )]);
    let msg = message(check(&annotated_groups(&descr()), &map, false).unwrap_err());
    assert!(msg.ends_with("but found BIGINT"), "{msg}");
}

#[test]
fn columns_not_read_are_not_checked() {
    let requested = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    check(&annotated_groups(&descr()), &requested, false).unwrap();
}
