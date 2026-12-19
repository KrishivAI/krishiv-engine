// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::types::mv_schema`] and [`super::types::same_columns`] (design
//! `0.4-M3-lake-mvs.md` §2.5): Spark types as Iceberg's `SparkTypeToType` maps them, every
//! field optional, ids kept by name path for a field of the same kind, docs carried over for a
//! field that keeps its name and type, the equality that ignores ids, docs and nullability.

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use iceberg::spec::{ListType, MapType, NestedField, PrimitiveType, Schema, StructType, Type};
use krishiv_common::error::ErrorClass;
use krishiv_types::StructType as SparkStruct;
use krishiv_types::{ArrayType, DataType, DecimalType, MapType as SparkMap, StructField};

use super::types::{mv_schema, same_columns};

fn q(fields: &[(&str, DataType, bool)]) -> ArrowSchema {
    ArrowSchema::new(
        fields
            .iter()
            .map(|(n, t, nullable)| t.to_arrow_field(*n, *nullable))
            .collect::<Vec<_>>(),
    )
}

fn prim(p: PrimitiveType) -> Type {
    Type::Primitive(p)
}

fn schema(fields: Vec<NestedField>) -> Schema {
    Schema::builder()
        .with_fields(fields.into_iter().map(Arc::new))
        .build()
        .unwrap()
}

fn empty() -> Schema {
    schema(Vec::new())
}

#[test]
fn spark_types_map_as_iceberg_maps_them_and_every_field_is_optional() {
    let s = SparkStruct::new([StructField::new("x", DataType::Short, false)]);
    let q = q(&[
        ("bo", DataType::Boolean, false),
        ("by", DataType::Byte, false),
        ("sh", DataType::Short, true),
        ("i", DataType::Integer, false),
        ("l", DataType::Long, false),
        ("f", DataType::Float, true),
        ("d", DataType::Double, true),
        (
            "de",
            DataType::Decimal(DecimalType::try_new(20, 3).unwrap()),
            true,
        ),
        ("da", DataType::Date, true),
        ("ts", DataType::Timestamp, true),
        ("tn", DataType::TimestampNtz, true),
        ("st", DataType::String, false),
        ("bi", DataType::Binary, true),
        ("s", DataType::Struct(s), false),
        (
            "a",
            DataType::Array(Arc::new(ArrayType::new(DataType::Long, false))),
            false,
        ),
        (
            "m",
            DataType::Map(Arc::new(SparkMap::new(
                DataType::String,
                DataType::Integer,
                false,
            ))),
            false,
        ),
    ]);
    let got = mv_schema(&q, &empty(), 0).unwrap();
    let want = schema(vec![
        NestedField::optional(1, "bo", prim(PrimitiveType::Boolean)),
        NestedField::optional(2, "by", prim(PrimitiveType::Int)),
        NestedField::optional(3, "sh", prim(PrimitiveType::Int)),
        NestedField::optional(4, "i", prim(PrimitiveType::Int)),
        NestedField::optional(5, "l", prim(PrimitiveType::Long)),
        NestedField::optional(6, "f", prim(PrimitiveType::Float)),
        NestedField::optional(7, "d", prim(PrimitiveType::Double)),
        NestedField::optional(
            8,
            "de",
            prim(PrimitiveType::Decimal {
                precision: 20,
                scale: 3,
            }),
        ),
        NestedField::optional(9, "da", prim(PrimitiveType::Date)),
        NestedField::optional(10, "ts", prim(PrimitiveType::Timestamptz)),
        NestedField::optional(11, "tn", prim(PrimitiveType::Timestamp)),
        NestedField::optional(12, "st", prim(PrimitiveType::String)),
        NestedField::optional(13, "bi", prim(PrimitiveType::Binary)),
        // Children take their ids before their parent.
        NestedField::optional(
            15,
            "s",
            Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                14,
                "x",
                prim(PrimitiveType::Int),
            ))])),
        ),
        NestedField::optional(
            17,
            "a",
            Type::List(ListType::new(
                NestedField::list_element(16, prim(PrimitiveType::Long), false).into(),
            )),
        ),
        NestedField::optional(
            20,
            "m",
            Type::Map(MapType::new(
                NestedField::map_key_element(18, prim(PrimitiveType::String)).into(),
                NestedField::map_value_element(19, prim(PrimitiveType::Int), false).into(),
            )),
        ),
    ]);
    assert_eq!(got.as_struct(), want.as_struct());
}

/// `a long`, `b string` (doc "bee"), `s struct<x int>` (doc "ess"), last column id 4.
fn head() -> Schema {
    schema(vec![
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        NestedField::optional(2, "b", prim(PrimitiveType::String)).with_doc("bee"),
        NestedField::required(
            3,
            "s",
            Type::Struct(StructType::new(vec![Arc::new(
                NestedField::optional(4, "x", prim(PrimitiveType::Int)).with_doc("ex"),
            )])),
        )
        .with_doc("ess"),
    ])
}

#[test]
fn a_field_keeps_its_id_by_path_when_its_kind_stays_and_its_doc_when_its_type_stays() {
    let s = SparkStruct::new([
        StructField::new("x", DataType::Integer, true),
        StructField::new("y", DataType::String, true),
    ]);
    let q = q(&[
        ("a", DataType::Long, false),
        ("s", DataType::Struct(s), true),
        ("c", DataType::Double, true),
        ("b", DataType::Integer, true),
    ]);
    let got = mv_schema(&q, &head(), 4).unwrap();
    let want = schema(vec![
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        // `s` gained a field: same kind, so its id stays; its type changed, so its doc goes.
        NestedField::optional(
            3,
            "s",
            Type::Struct(StructType::new(vec![
                Arc::new(NestedField::optional(4, "x", prim(PrimitiveType::Int)).with_doc("ex")),
                Arc::new(NestedField::optional(5, "y", prim(PrimitiveType::String))),
            ])),
        ),
        NestedField::optional(6, "c", prim(PrimitiveType::Double)),
        // `b` changed its type: a fresh id, no doc.
        NestedField::optional(7, "b", prim(PrimitiveType::Int)),
    ]);
    assert_eq!(got.as_struct(), want.as_struct());
}

#[test]
fn converting_q_against_its_own_schema_keeps_every_id_and_doc() {
    let s = SparkStruct::new([StructField::new("x", DataType::Integer, false)]);
    let q = q(&[
        ("a", DataType::Long, true),
        ("b", DataType::String, true),
        ("s", DataType::Struct(s), false),
    ]);
    let got = mv_schema(&q, &head(), 4).unwrap();
    assert!(same_columns(&got, &head()));
    // Nullability is not carried: the head's required `s` becomes optional.
    let s_field = got.as_struct().field_by_name("s").unwrap();
    assert!(!s_field.required);
    assert_eq!(s_field.id, 3);
    assert_eq!(s_field.doc.as_deref(), Some("ess"));
    let again = mv_schema(&q, &got, 4).unwrap();
    assert_eq!(again.as_struct(), got.as_struct());
}

#[test]
fn list_and_map_children_keep_their_docs_while_their_type_stays() {
    let head = schema(vec![
        NestedField::optional(
            1,
            "l",
            Type::List(ListType::new(
                NestedField::list_element(2, prim(PrimitiveType::Long), false)
                    .with_doc("elem")
                    .into(),
            )),
        ),
        NestedField::optional(
            3,
            "m",
            Type::Map(MapType::new(
                NestedField::map_key_element(4, prim(PrimitiveType::String))
                    .with_doc("key")
                    .into(),
                NestedField::map_value_element(5, prim(PrimitiveType::Long), false)
                    .with_doc("val")
                    .into(),
            )),
        ),
    ]);
    let q = q(&[
        (
            "l",
            DataType::Array(Arc::new(ArrayType::new(DataType::Long, false))),
            true,
        ),
        (
            "m",
            DataType::Map(Arc::new(SparkMap::new(
                DataType::String,
                DataType::Long,
                false,
            ))),
            true,
        ),
        ("added", DataType::Integer, true),
    ]);
    let got = mv_schema(&q, &head, 5).unwrap();
    let Type::List(l) = &*got.as_struct().field_by_name("l").unwrap().field_type else {
        panic!("l is a list");
    };
    assert_eq!(l.element_field.doc.as_deref(), Some("elem"));
    let Type::Map(m) = &*got.as_struct().field_by_name("m").unwrap().field_type else {
        panic!("m is a map");
    };
    assert_eq!(m.key_field.doc.as_deref(), Some("key"));
    assert_eq!(m.value_field.doc.as_deref(), Some("val"));
}

#[test]
fn same_columns_compares_names_order_and_types_only() {
    let base = head();
    // Other ids, no docs, other nullability: equal.
    let relabelled = schema(vec![
        NestedField::required(10, "a", prim(PrimitiveType::Long)),
        NestedField::optional(11, "b", prim(PrimitiveType::String)),
        NestedField::optional(
            12,
            "s",
            Type::Struct(StructType::new(vec![Arc::new(NestedField::required(
                13,
                "x",
                prim(PrimitiveType::Int),
            ))])),
        ),
    ]);
    assert!(same_columns(&base, &relabelled));
    let differs = |fields: Vec<NestedField>| !same_columns(&base, &schema(fields));
    let s = |x: &str, t: PrimitiveType| {
        NestedField::optional(
            3,
            "s",
            Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                4,
                x,
                prim(t),
            ))])),
        )
    };
    // A case-only rename.
    assert!(differs(vec![
        NestedField::optional(1, "A", prim(PrimitiveType::Long)),
        NestedField::optional(2, "b", prim(PrimitiveType::String)),
        s("x", PrimitiveType::Int),
    ]));
    // Another order.
    assert!(differs(vec![
        NestedField::optional(2, "b", prim(PrimitiveType::String)),
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        s("x", PrimitiveType::Int),
    ]));
    // A nested type or name.
    assert!(differs(vec![
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        NestedField::optional(2, "b", prim(PrimitiveType::String)),
        s("x", PrimitiveType::Long),
    ]));
    assert!(differs(vec![
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        NestedField::optional(2, "b", prim(PrimitiveType::String)),
        s("z", PrimitiveType::Int),
    ]));
    // A column more.
    assert!(differs(vec![
        NestedField::optional(1, "a", prim(PrimitiveType::Long)),
        NestedField::optional(2, "b", prim(PrimitiveType::String)),
        s("x", PrimitiveType::Int),
        NestedField::optional(5, "c", prim(PrimitiveType::Int)),
    ]));
}

#[test]
fn a_type_iceberg_cannot_hold_is_refused() {
    let q = q(&[("i", DataType::CalendarInterval, true)]);
    let err = mv_schema(&q, &empty(), 0).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{err}"
    );
}
