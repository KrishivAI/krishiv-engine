// SPDX-License-Identifier: Apache-2.0
//! Nested columns of Parquet files without field ids, read by a name mapping (as
//! PyIceberg's `add_files` leaves them).

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StructArray};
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

fn ints(a: &ArrayRef) -> Vec<Option<i32>> {
    a.as_primitive::<Int32Type>().iter().collect()
}

/// The file of pyarrow's defaults: a list's element is called `item`, nothing has an id.
fn file_batch() -> RecordBatch {
    let mut l = ListBuilder::new(Int32Builder::new());
    l.append_value([Some(1), Some(2)]);
    l.append_null();
    let l: ArrayRef = Arc::new(l.finish());
    // `a` was renamed in the table after the file was written; `b` has the same type.
    let child = |name: &str, values: [i32; 2]| {
        (
            Arc::new(Field::new(name, DataType::Int32, true)),
            Arc::new(Int32Array::from(values.to_vec())) as ArrayRef,
        )
    };
    let s: ArrayRef = Arc::new(StructArray::from(vec![
        child("old_a", [7, 8]),
        child("b", [70, 80]),
    ]));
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
    let b = id(Field::new("b", DataType::Int32, true), 8);
    // Added to the table later: the file has no such child.
    let c = id(Field::new("c", DataType::Int32, true), 9);
    let key = id(Field::new("key", DataType::Utf8, false), 6);
    let value = id(Field::new("value", DataType::Int32, true), 7);
    let entries = Field::new(
        "key_value",
        DataType::Struct(vec![key, value].into()),
        false,
    );
    Arc::new(Schema::new(vec![
        id(Field::new("l", DataType::List(Arc::new(element)), true), 1),
        id(
            Field::new("s", DataType::Struct(vec![b, a, c].into()), true),
            2,
        ),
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
        mapped(
            2,
            "s",
            vec![
                mapped(5, "old_a", vec![]),
                mapped(8, "b", vec![]),
                mapped(9, "c", vec![]),
            ],
        ),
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
        match column.name().as_str() {
            "l" => {
                assert_eq!(ints(&read.as_list::<i32>().value(0)), [Some(1), Some(2)]);
                assert!(read.is_null(1));
            }
            "s" => {
                let s = read.as_struct();
                assert_eq!(ints(s.column(0)), [Some(70), Some(80)], "b");
                assert_eq!(
                    ints(s.column(1)),
                    [Some(7), Some(8)],
                    "a, `old_a` in the file"
                );
                assert_eq!(ints(s.column(2)), [None, None], "c, not in the file");
            }
            "m" => {
                let m = read.as_map();
                assert_eq!(m.value_offsets(), [0, 1, 1]);
                assert_eq!(m.keys().as_string::<i32>().value(0), "k");
                assert_eq!(ints(m.values()), [Some(3)]);
            }
            other => panic!("unexpected column {other}"),
        }
    }
}
