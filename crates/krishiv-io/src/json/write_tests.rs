// SPDX-License-Identifier: Apache-2.0
//! The JSON writer against Spark's `JacksonGenerator`: nested values and map keys.

use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};

use super::encode::JsonEncoder;
use super::tests::{encode, options};

/// IOD-47: arrays, structs and maps write as Spark's `JacksonGenerator` does. Array elements and
/// map values that are NULL write `null`; a NULL struct field is left out (written `null` under
/// `ignoreNullFields=false`); a NULL column value is left out.
#[test]
fn nested_values_write_as_jackson_does() {
    use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
    let mut list = ListBuilder::new(Int32Builder::new());
    list.values().append_value(1);
    list.values().append_null();
    list.append(true);
    list.append(false);
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_null();
    map.append(true).unwrap();
    map.append(false).unwrap();
    let st = arrow_array::StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, true)),
            Arc::new(arrow_array::Int32Array::from(vec![Some(1), None])) as arrow_array::ArrayRef,
        ),
        (
            Arc::new(Field::new("y", DataType::Utf8, true)),
            Arc::new(arrow_array::StringArray::from(vec![Some("a"), None])),
        ),
    ]);
    let list = list.finish();
    let map = map.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("l", list.data_type().clone(), true),
        Field::new("m", map.data_type().clone(), true),
        Field::new("s", st.data_type().clone(), true),
    ]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(list), Arc::new(map), Arc::new(st)]).unwrap();
    let out = encode(&batch, &options(&serde_json::json!({}))).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "{\"l\":[1,null],\"m\":{\"k\":null},\"s\":{\"x\":1,\"y\":\"a\"}}\n{\"s\":{}}\n"
    );
    let out = encode(
        &batch,
        &options(&serde_json::json!({"ignoreNullFields": "false"})),
    )
    .unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "{\"l\":[1,null],\"m\":{\"k\":null},\"s\":{\"x\":1,\"y\":\"a\"}}\n{\"l\":null,\"m\":null,\"s\":{\"x\":null,\"y\":null}}\n"
    );
}

/// Map keys write as the text of Spark's internal value (a date is its day count), and a
/// calendar interval, a leaf Spark refuses, is still refused at planning, also inside an array.
#[test]
fn map_keys_use_internal_values_and_intervals_stay_refused() {
    use arrow_array::builder::{Date32Builder, Int32Builder, MapBuilder};
    let mut map = MapBuilder::new(None, Date32Builder::new(), Int32Builder::new());
    map.keys().append_value(18263);
    map.values().append_value(1);
    map.append(true).unwrap();
    let map = map.finish();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "m",
        map.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(map)]).unwrap();
    let out = encode(&batch, &options(&serde_json::json!({}))).unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "{\"m\":{\"18263\":1}}\n");

    let interval = krishiv_types::DataType::CalendarInterval.to_arrow_field("i", true);
    let list = Field::new("l", DataType::List(Arc::new(interval)), true);
    let o = options(&serde_json::json!({}));
    assert!(JsonEncoder::new(&Schema::new(vec![list]), &o).is_err());
}
