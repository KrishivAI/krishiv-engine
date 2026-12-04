// SPDX-License-Identifier: Apache-2.0
//! Tests of the `VARIANT` annotation read check against Spark 4.2.0's
//! messages (`tests/fixtures/parquet/variant/annotation-reads-4.2.0.txt`, written by
//! `tests/scripts/variant_parquet_annotation.scala`).

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema};
use krishiv_common::error::ErrorClass;
use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType, VariantType};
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
    // Both fields selected (annotation-reads-4.1.0.txt), in the read schema's order.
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

/// Spark's own text for fields the file lacks, from the golden file.
#[test]
fn fields_missing_from_the_file_print_as_spark_converts_them() {
    let golden = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/parquet/variant/annotation-reads-4.2.0.txt"),
    )
    .unwrap();
    let line = golden
        .lines()
        .find(|l| {
            l.starts_with(
                "spark-4.2.0-written | ignore=false | k BIGINT, v STRUCT<value: BINARY, t:",
            )
        })
        .unwrap();
    let want = line
        .split_once("[_LEGACY_ERROR_TEMP_3071]: ")
        .unwrap()
        .1
        .replace("\\n", "\n");
    let f = |n: &str, t: DataType| Field::new(n, t, true);
    let us = arrow_schema::TimeUnit::Microsecond;
    let v = DataType::Struct(Fields::from(vec![
        f("value", DataType::Binary),
        f("t", DataType::Timestamp(us, Some("UTC".into()))),
        f("n", DataType::Timestamp(us, None)),
        f("d", DataType::Decimal128(9, 2)),
        f("e", DataType::Decimal128(18, 4)),
        f("f", DataType::Decimal128(38, 6)),
        f("o", DataType::Date32),
        f(
            "a",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
        ),
        Field::new_map(
            "m",
            "key_value",
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int32, true),
            false,
            true,
        ),
        f(
            "r",
            DataType::Struct(Fields::from(vec![f("y", DataType::Int32)])),
        ),
    ]));
    let requested = Schema::new(vec![Field::new("v", v, true)]);
    let msg = message(check(&annotated_groups(&descr()), &requested, false).unwrap_err());
    assert_eq!(msg, want);
}

#[test]
fn decimals_take_the_fewest_bytes() {
    // `Decimal.minBytesForPrecision`.
    assert_eq!(
        [19, 20, 21, 28, 38].map(super::decimal_bytes),
        [9, 9, 9, 12, 16]
    );
}

#[test]
fn converted_types_print_as_their_logical_types() {
    let leaf = |physical, converted| {
        Type::primitive_type_builder("x", physical)
            .with_converted_type(converted)
            .with_precision(if converted == ConvertedType::DECIMAL {
                9
            } else {
                -1
            })
            .with_scale(if converted == ConvertedType::DECIMAL {
                2
            } else {
                -1
            })
            .build()
            .unwrap()
    };
    for (physical, converted, want) in [
        (PhysicalType::INT32, ConvertedType::INT_8, "INTEGER(8,true)"),
        (
            PhysicalType::INT64,
            ConvertedType::TIMESTAMP_MICROS,
            "TIMESTAMP(MICROS,true)",
        ),
        (PhysicalType::INT32, ConvertedType::DECIMAL, "DECIMAL(9,2)"),
        (PhysicalType::BYTE_ARRAY, ConvertedType::UTF8, "STRING"),
    ] {
        assert_eq!(
            super::annotation(&leaf(physical, converted)).as_deref(),
            Some(want)
        );
    }
}

/// Spark lower-cases names (`Locale.ROOT`), not only their ASCII letters.
#[test]
fn names_fold_as_the_schema_mapper_folds_them() {
    assert!(super::same_name("\u{c9}t\u{e9}", "\u{e9}T\u{c9}", false));
    assert!(!super::same_name("\u{c9}", "\u{e9}", true));
}
