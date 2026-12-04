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

/// Large lists, timestamp, integer and string map keys, and a struct inside a large list write
/// as `JacksonGenerator` does (a timestamp key is its microseconds).
#[test]
fn large_lists_and_other_map_keys_write_as_jackson_does() {
    use arrow_array::builder::{
        Int32Builder, LargeListBuilder, MapBuilder, StringBuilder, TimestampMicrosecondBuilder,
    };
    let mut large = LargeListBuilder::new(Int32Builder::new());
    large.values().append_value(7);
    large.values().append_null();
    large.append(true);
    let large = large.finish();

    let mut ts = MapBuilder::new(
        None,
        TimestampMicrosecondBuilder::new(),
        Int32Builder::new(),
    );
    ts.keys().append_value(1_500_000);
    ts.values().append_value(2);
    ts.append(true).unwrap();
    let ts = ts.finish();

    let mut ints = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
    ints.keys().append_value(5);
    ints.values().append_value("v");
    ints.keys().append_value(6);
    ints.values().append_null();
    ints.append(true).unwrap();
    let ints = ints.finish();

    let mut strs = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    strs.keys().append_value("a");
    strs.values().append_value(1);
    strs.append(true).unwrap();
    let strs = strs.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("l", large.data_type().clone(), true),
        Field::new("t", ts.data_type().clone(), true),
        Field::new("i", ints.data_type().clone(), true),
        Field::new("s", strs.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(large),
            Arc::new(ts),
            Arc::new(ints),
            Arc::new(strs),
        ],
    )
    .unwrap();
    let out = encode(&batch, &options(&serde_json::json!({}))).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "{\"l\":[7,null],\"t\":{\"1500000\":2},\"i\":{\"5\":\"v\",\"6\":null},\"s\":{\"a\":1}}\n"
    );
}

/// A nanosecond timestamp map key (Spark 4.3 nanos) is refused at planning, in either flavour,
/// also inside an array: its key text is not pinned, and the writer must not panic mid-write.
#[test]
fn nanosecond_timestamp_map_keys_are_refused_at_planning() {
    use arrow_array::builder::{Int32Builder, MapBuilder, TimestampNanosecondBuilder};
    for zone in [Some("UTC"), None] {
        let keys = TimestampNanosecondBuilder::new().with_timezone_opt(zone);
        let mut map = MapBuilder::new(None, keys, Int32Builder::new());
        map.keys().append_value(1);
        map.values().append_value(1);
        map.append(true).unwrap();
        let map = Field::new("m", map.finish().data_type().clone(), true);
        let list = Field::new("l", DataType::List(Arc::new(map.clone())), true);
        let o = options(&serde_json::json!({}));
        for field in [map, list] {
            assert!(JsonEncoder::new(&Schema::new(vec![field]), &o).is_err());
        }
    }
}
