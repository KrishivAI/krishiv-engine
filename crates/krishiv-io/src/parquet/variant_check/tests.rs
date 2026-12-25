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
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group element (VARIANT(1)) {\n  required \
         binary value;\n  required binary metadata;\n} to be variant type but found STRING"
    );
    let map = Schema::new(vec![Field::new_map(
        "m",
        "key_value",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        false,
        true,
    )]);
    let msg = message(check(&annotated_groups(&descr()), &map, false).unwrap_err());
    assert_eq!(
        msg,
        "Invalid Spark read type: expected required group value (VARIANT(1)) {\n  required \
         binary value;\n  required binary metadata;\n} to be variant type but found BIGINT"
    );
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
    // The legacy carriers, the canonical ones (`krishiv_types::arrow`:
    // `BinaryView`, `Utf8View`, `Decimal64` up to 18 digits) and `Decimal32`
    // (up to 9 digits, which `krishiv_types::arrow` also accepts) print alike.
    for carriers in ["legacy", "canonical", "decimal32"] {
        let (bin, utf8) = if carriers == "legacy" {
            (DataType::Binary, DataType::Utf8)
        } else {
            (DataType::BinaryView, DataType::Utf8View)
        };
        let dec = |p: u8, s: i8| match carriers {
            "decimal32" if p <= 9 => DataType::Decimal32(p, s),
            "canonical" | "decimal32" if p <= 18 => DataType::Decimal64(p, s),
            _ => DataType::Decimal128(p, s),
        };
        let v = DataType::Struct(Fields::from(vec![
            f("value", bin),
            f("t", DataType::Timestamp(us, Some("UTC".into()))),
            f("n", DataType::Timestamp(us, None)),
            f("d", dec(9, 2)),
            f("e", dec(18, 4)),
            f("f", dec(38, 6)),
            f("o", DataType::Date32),
            f(
                "a",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
            ),
            Field::new_map(
                "m",
                "key_value",
                Field::new("key", utf8, false),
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
        assert_eq!(msg, want, "carriers={carriers}");
    }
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
        (
            PhysicalType::INT32,
            ConvertedType::INT_16,
            "INTEGER(16,true)",
        ),
        (
            PhysicalType::INT32,
            ConvertedType::INT_32,
            "INTEGER(32,true)",
        ),
        (
            PhysicalType::INT64,
            ConvertedType::INT_64,
            "INTEGER(64,true)",
        ),
        (
            PhysicalType::INT32,
            ConvertedType::UINT_8,
            "INTEGER(8,false)",
        ),
        (
            PhysicalType::INT32,
            ConvertedType::UINT_16,
            "INTEGER(16,false)",
        ),
        (
            PhysicalType::INT32,
            ConvertedType::UINT_32,
            "INTEGER(32,false)",
        ),
        (
            PhysicalType::INT64,
            ConvertedType::UINT_64,
            "INTEGER(64,false)",
        ),
        (
            PhysicalType::INT32,
            ConvertedType::TIME_MILLIS,
            "TIME(MILLIS,true)",
        ),
        (
            PhysicalType::INT64,
            ConvertedType::TIME_MICROS,
            "TIME(MICROS,true)",
        ),
        (
            PhysicalType::INT64,
            ConvertedType::TIMESTAMP_MILLIS,
            "TIMESTAMP(MILLIS,true)",
        ),
        // parquet-java's logical types for these print the same name.
        (PhysicalType::BYTE_ARRAY, ConvertedType::ENUM, "ENUM"),
        (PhysicalType::BYTE_ARRAY, ConvertedType::JSON, "JSON"),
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

/// parquet-java's `PrimitiveTypeName`, `Repetition` and `TimeUnit` names.
#[test]
fn physical_repetition_and_unit_names_are_parquet_java_s() {
    use parquet::basic::TimeUnit;
    assert_eq!(
        [
            PhysicalType::BOOLEAN,
            PhysicalType::INT32,
            PhysicalType::INT64,
            PhysicalType::INT96,
            PhysicalType::FLOAT,
            PhysicalType::DOUBLE,
            PhysicalType::BYTE_ARRAY,
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
        ]
        .map(super::physical),
        [
            "boolean",
            "int32",
            "int64",
            "int96",
            "float",
            "double",
            "binary",
            "fixed_len_byte_array",
        ]
    );
    assert_eq!(
        [
            Repetition::REQUIRED,
            Repetition::OPTIONAL,
            Repetition::REPEATED
        ]
        .map(super::repetition),
        ["required", "optional", "repeated"]
    );
    assert_eq!(
        [TimeUnit::MILLIS, TimeUnit::MICROS, TimeUnit::NANOS].map(|u| super::unit(&u)),
        ["MILLIS", "MICROS", "NANOS"]
    );
}

/// A fixed-length leaf prints its length, and a field id prints after the annotation.
#[test]
fn fixed_length_leaves_and_field_ids_print_as_parquet_java_prints_them() {
    let t = Type::primitive_type_builder("u", PhysicalType::FIXED_LEN_BYTE_ARRAY)
        .with_repetition(Repetition::OPTIONAL)
        .with_length(16)
        .with_logical_type(Some(LogicalType::Uuid))
        .with_id(Some(7))
        .build()
        .unwrap();
    let mut out = String::new();
    super::render(&t, None, true, "", &mut out);
    assert_eq!(out, "optional fixed_len_byte_array(16) u (UUID) = 7");
}

/// Fields the file lacks print as Spark converts their type; a type with no Parquet form
/// here prints nothing.
#[test]
fn missing_numeric_fields_print_as_spark_converts_them() {
    let print = |dt: &DataType| {
        let mut out = String::new();
        super::converted(dt, "f", "optional", "", &mut out);
        out
    };
    for (dt, want) in [
        (DataType::Boolean, "optional boolean f;\n"),
        (DataType::Int8, "optional int32 f (INTEGER(8,true));\n"),
        (DataType::Int16, "optional int32 f (INTEGER(16,true));\n"),
        (DataType::Int32, "optional int32 f;\n"),
        (DataType::Int64, "optional int64 f;\n"),
        (DataType::Float32, "optional float f;\n"),
        (DataType::Float64, "optional double f;\n"),
    ] {
        assert_eq!(print(&dt), want, "{dt}");
    }
    let interval = DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano);
    assert_eq!(print(&interval), "");
    // A map whose entries are not a key and a value has no Parquet form either.
    let entries = |dt: DataType| Arc::new(Field::new("entries", dt, false));
    assert_eq!(print(&DataType::Map(entries(DataType::Int32), false)), "");
    let three = Fields::from(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int32, true),
    ]);
    assert_eq!(
        print(&DataType::Map(entries(DataType::Struct(three)), false)),
        ""
    );
}

/// A read that does not reach the annotated group's path asks for nothing there.
#[test]
fn a_read_type_that_stops_before_the_path_is_not_checked() {
    let int = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
    let element = [Step::Field("a".to_owned()), Step::Element];
    assert_eq!(super::requested_at(&int, &element, true), None);
    assert_eq!(super::requested_at(&int, &[Step::Element], true), None);
    let three = Fields::from(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int32, true),
        Field::new("w", DataType::Int32, true),
    ]);
    let map = DataType::Map(
        Arc::new(Field::new("entries", DataType::Struct(three), false)),
        false,
    );
    let odd = Schema::new(vec![Field::new("a", map, true)]);
    let value = [Step::Field("a".to_owned()), Step::Value];
    assert_eq!(super::requested_at(&odd, &value, true), None);
}

/// The metadata cache weighs a footer by `heap_size`: the root names and the
/// annotated groups' owned paths count, the shared schema nodes do not.
#[test]
fn variant_sets_count_their_owned_bytes() {
    use crate::parquet::variant::Variants;
    assert_eq!(Variants::default().heap_size(), 0);
    let annotated = annotated_groups(&descr());
    // `v`, `s.x`, `l.element`, `m.value`: at least one step each, and the
    // field names `v`, `s`, `x`, `l`, `m` owned.
    let lower = annotated.len() * std::mem::size_of::<super::Annotated>()
        + 4 * std::mem::size_of::<Step>()
        + "vsxlm".len();
    let groups = Variants {
        roots: std::collections::HashSet::new(),
        annotated,
    };
    let only_groups = groups.heap_size();
    assert!(only_groups >= lower, "{only_groups} < {lower}");
    let mut with_roots = groups;
    with_roots.roots.insert("v".repeat(40));
    let more = with_roots.heap_size() - only_groups;
    assert!(
        more >= 40 + std::mem::size_of::<String>(),
        "a 40-byte root name adds {more}"
    );
}

/// An annotated footer weighs more in the cache than the same schema
/// without the annotation, by at least its variants' own bytes.
#[test]
fn an_annotated_footer_weighs_its_variant_paths() {
    use crate::format::FileMetadata;
    use crate::options::FormatOptions;
    use crate::parquet::ParquetFormat;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::writer::SerializedFileWriter;

    let heap = |logical: Option<LogicalType>| {
        let v = |name: &str| {
            Arc::new(
                Type::group_type_builder(name)
                    .with_repetition(Repetition::OPTIONAL)
                    .with_logical_type(logical.clone())
                    .with_fields(vec![binary("value"), binary("metadata")])
                    .build()
                    .unwrap(),
            )
        };
        let root = Type::group_type_builder("spark_schema")
            .with_fields(vec![
                v("v"),
                group("a_long_struct_name", None, vec![v("x")]),
            ])
            .build()
            .unwrap();
        let mut buf = Vec::new();
        SerializedFileWriter::new(&mut buf, Arc::new(root), Arc::default())
            .unwrap()
            .close()
            .unwrap();
        let bytes = bytes::Bytes::from(buf);
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap();
        let o = FormatOptions::defaults(crate::format::FileFormat::options(&ParquetFormat));
        let described = ParquetFormat::describe(&Arc::new(meta), bytes.len() as u64, &o).unwrap();
        (described.heap_size(), described.variants.heap_size())
    };
    let (plain, plain_variants) = heap(None);
    let (annotated, variants) = heap(Some(LogicalType::Variant(VariantType {
        specification_version: Some(1),
    })));
    assert_eq!(plain_variants, 0);
    assert!(variants >= "a_long_struct_name".len(), "{variants}");
    assert!(
        annotated >= plain + variants,
        "{annotated} < {plain} + {variants}"
    );
}
