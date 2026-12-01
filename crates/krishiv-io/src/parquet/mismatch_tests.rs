// SPDX-License-Identifier: Apache-2.0
//! What a refused type change of a Parquet column says.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use parquet::file::properties::WriterProperties;

use super::ParquetFormat;
use super::tests::{Env, write};
use crate::{MetadataNeeds, ScanRequest};

/// As Spark 4.2.0 and 4.3.0: a refused type change names the file's Parquet
/// physical type and the leaf column's Parquet path.
#[test]
fn a_type_mismatch_names_the_physical_type_and_parquet_path() {
    use arrow_array::builder::{ListBuilder, MapBuilder, StringBuilder};
    let env = Env::new();
    let text = || Arc::new(StringArray::from(vec!["a"])) as ArrayRef;
    let nested = arrow_array::StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Utf8, true)),
        text(),
    )]);
    let mut list = ListBuilder::new(StringBuilder::new());
    list.append_value([Some("a")]);
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    map.keys().append_value("k");
    map.values().append_value("a");
    map.append(true).unwrap();
    let wide = arrow_array::Decimal128Array::from(vec![1_i128])
        .with_precision_and_scale(30, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("i", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ("s", Arc::new(nested) as ArrayRef),
        ("l", Arc::new(list.finish()) as ArrayRef),
        ("m", Arc::new(map.finish()) as ArrayRef),
        ("d", Arc::new(wide) as ArrayRef),
        ("t", text()),
    ])
    .unwrap();
    let schema = batch.schema();
    let file = env.put(
        "mismatch.parquet",
        write(&[batch], WriterProperties::default()),
    );
    let o = env.options(&[]);
    let engine = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, &file, MetadataNeeds::default(), &o),
        )
        .unwrap()
        .schema();
    assert_eq!(engine.fields().len(), schema.fields().len());
    let int = |name: &str| Field::new(name, DataType::Int32, true);
    let list_of = |item: Field| DataType::List(Arc::new(item));
    let DataType::Map(entries, sorted) = engine.field(3).data_type().clone() else {
        panic!("m is a map");
    };
    let DataType::Struct(kv) = entries.data_type().clone() else {
        panic!("map entries are a struct");
    };
    let int_values = Field::new(
        entries.name(),
        DataType::Struct(
            vec![
                kv[0].as_ref().clone(),
                kv[1].as_ref().clone().with_data_type(DataType::Int32),
            ]
            .into(),
        ),
        false,
    );
    let DataType::List(item) = engine.field(2).data_type().clone() else {
        panic!("l is a list");
    };
    for (asked, column, expected, actual) in [
        (
            Field::new("i", DataType::Utf8View, true),
            "[i]",
            "string",
            "INT32",
        ),
        (
            Field::new("s", DataType::Struct(vec![int("x")].into()), true),
            "[s, x]",
            "int",
            "BINARY",
        ),
        (
            Field::new(
                "l",
                list_of(item.as_ref().clone().with_data_type(DataType::Int32)),
                true,
            ),
            "[l, list, item]",
            "int",
            "BINARY",
        ),
        (
            Field::new("m", DataType::Map(Arc::new(int_values), sorted), true),
            "[m, entries, value]",
            "int",
            "BINARY",
        ),
        (int("d"), "[d]", "int", "FIXED_LEN_BYTE_ARRAY"),
        (int("t"), "[t]", "int", "BINARY"),
    ] {
        let request = ScanRequest::all(Arc::new(Schema::new(vec![asked])));
        let e = env.scan(&file, &request, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileParquetColumnDataTypeMismatch
        );
        let got = |name: &str| {
            e.message_parameters()
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(
            (got("column"), got("expectedType"), got("actualType")),
            (Some(column), Some(expected), Some(actual))
        );
    }
}
