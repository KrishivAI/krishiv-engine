// SPDX-License-Identifier: Apache-2.0
//! Nested columns of Parquet files without field ids, read by a name mapping (as
//! PyIceberg's `add_files` leaves them).

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::file::properties::WriterProperties;

use super::tests::{Env, write};
use crate::{FIELD_ID_KEY, FieldMapping, MappedField, NameMapping, ScanRequest, WithoutFieldIds};

fn id(field: Field, id: i32) -> Field {
    field.with_metadata(std::collections::HashMap::from([(
        FIELD_ID_KEY.to_owned(),
        id.to_string(),
    )]))
}

fn mapped(id: i32, name: &str, fields: Vec<MappedField>) -> MappedField {
    MappedField {
        id: Some(id),
        names: vec![name.to_owned()],
        fields,
    }
}

/// The file of pyarrow's defaults: a list's element is called `item`, nothing has an id.
fn file_batch() -> RecordBatch {
    let mut l = ListBuilder::new(Int32Builder::new());
    l.append_value([Some(1), Some(2)]);
    l.append_null();
    let l: ArrayRef = Arc::new(l.finish());
    let s: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Int32Array::from(vec![7, 8])) as ArrayRef,
    )]));
    let mut m = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    m.keys().append_value("k");
    m.values().append_value(3);
    m.append(true).unwrap();
    m.append(true).unwrap();
    let m: ArrayRef = Arc::new(m.finish());
    RecordBatch::try_from_iter_with_nullable([("l", l, true), ("s", s, true), ("m", m, true)])
        .unwrap()
}

/// The table's schema, with an id on every field as the table format gives it.
fn table_schema() -> SchemaRef {
    let element = id(Field::new("element", DataType::Int32, true), 4);
    let a = id(Field::new("a", DataType::Int32, true), 5);
    let key = id(Field::new("key", DataType::Utf8, false), 6);
    let value = id(Field::new("value", DataType::Int32, true), 7);
    let entries = Field::new(
        "key_value",
        DataType::Struct(vec![key, value].into()),
        false,
    );
    Arc::new(Schema::new(vec![
        id(Field::new("l", DataType::List(Arc::new(element)), true), 1),
        id(Field::new("s", DataType::Struct(vec![a].into()), true), 2),
        id(
            Field::new("m", DataType::Map(Arc::new(entries), false), true),
            3,
        ),
    ]))
}

#[test]
fn nested_columns_without_ids_are_read_by_the_name_mapping() {
    let env = Env::new();
    let batch = file_batch();
    let bytes = write(
        std::slice::from_ref(&batch),
        WriterProperties::builder().build(),
    );
    let file = env.put("nested.parquet", bytes);
    let mapping = NameMapping::new(vec![
        mapped(1, "l", vec![mapped(4, "element", vec![])]),
        mapped(2, "s", vec![mapped(5, "a", vec![])]),
        mapped(
            3,
            "m",
            vec![mapped(6, "key", vec![]), mapped(7, "value", vec![])],
        ),
    ]);
    let table = table_schema();
    for (i, column) in table.fields().iter().enumerate() {
        let schema = Arc::new(Schema::new(vec![Arc::clone(column)]));
        let mut req = ScanRequest::all(schema);
        req.mapping = FieldMapping::FieldIdOr(WithoutFieldIds::Names(Arc::new(mapping.clone())));
        let out = env
            .scan(&file, &req, &env.options(&[]))
            .unwrap_or_else(|e| panic!("{}: {e:?}", column.name()));
        let read = out[0].column(0);
        assert_eq!(read.len(), 2, "{}", column.name());
        assert_eq!(
            read.null_count(),
            batch.column(i).null_count(),
            "{}",
            column.name()
        );
        assert_eq!(read.data_type(), column.data_type(), "{}", column.name());
    }
}
