// SPDX-License-Identifier: Apache-2.0
//! Writing typed messages: a `message` struct becomes a Protobuf payload that
//! decodes back to the same values under the descriptor stored in the file.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{Field, Fields};
use prost_reflect::DescriptorPool;

use super::Env;
use super::build::{Layout, robot};
use super::write::write;
use crate::protobuf::{Decoder, DescriptorSet};

/// A struct of the named columns, NULL where `valid` says so.
fn record(columns: Vec<(&str, ArrayRef)>, valid: Option<Vec<bool>>) -> ArrayRef {
    let fields: Fields = columns
        .iter()
        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    Arc::new(StructArray::new(fields, arrays, valid.map(Into::into)))
}

/// Rows of `log_time` 1, 2, ... holding `message`.
fn rows_of(message: ArrayRef) -> RecordBatch {
    let times: Vec<i64> = (1..).take(message.len()).collect();
    RecordBatch::try_from_iter([
        ("log_time", Arc::new(Int64Array::from(times)) as ArrayRef),
        ("message", message),
    ])
    .unwrap()
}

/// Two rows: zero values and empty collections, then NULLs.
fn message() -> ArrayRef {
    let ints = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(Vec::new()),
        Some(vec![Some(0), Some(2)]),
    ]);
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    map.keys().append_value("k");
    map.values().append_value(0);
    map.append(true).unwrap();
    map.append(true).unwrap();
    let at = TimestampMicrosecondArray::from(vec![Some(1_500_001), None]).with_timezone("UTC");
    let pose = record(
        vec![(
            "x",
            Arc::new(Int32Array::from(vec![Some(0), None])) as ArrayRef,
        )],
        Some(vec![true, false]),
    );
    record(
        vec![
            ("n", Arc::new(Int64Array::from(vec![Some(0), None]))),
            ("s", Arc::new(StringArray::from(vec![Some(""), None]))),
            ("b", Arc::new(BooleanArray::from(vec![Some(false), None]))),
            ("ints", Arc::new(ints)),
            ("tags", Arc::new(map.finish())),
            ("at", Arc::new(at)),
            // Its oneof is `__id`.
            ("_id", Arc::new(Int32Array::from(vec![Some(1), None]))),
            ("pose", pose),
        ],
        None,
    )
}

#[test]
fn messages_decode_back_to_the_values_written() {
    let env = Env::new();
    let input = message();
    let bytes = write(&env, &rows_of(Arc::clone(&input)), &[("topic", "/robot")]).unwrap();
    let out = env
        .read(
            &env.put("out.mcap", bytes),
            &env.options(&[("includeSchema", "true")]),
        )
        .unwrap();
    let text = |name: &str| {
        out.column_by_name(name)
            .unwrap()
            .as_string::<i32>()
            .value(0)
            .to_owned()
    };
    assert_eq!(text("topic"), "/robot");
    assert_eq!(text("message_encoding"), "protobuf");
    assert_eq!(text("schema_encoding"), "protobuf");
    assert_eq!(text("schema_name"), "krishiv.Message");

    let descriptor = out.column_by_name("schema_data").unwrap();
    let descriptor = descriptor.as_binary::<i32>().value(0);
    let pool = DescriptorPool::decode(descriptor).unwrap();
    assert!(pool.get_message_by_name("krishiv.Message").is_some());

    let set = DescriptorSet::parse(descriptor).unwrap();
    let decoder = Decoder::new(&set, "krishiv.Message", []).unwrap();
    let payload = out.column_by_name("payload").unwrap().as_binary::<i32>();
    let decoded = decoder
        .decode(&[Some(payload.value(0)), Some(payload.value(1))])
        .unwrap();
    let decoded = decoded.as_struct();
    let column = |name: &str| Arc::clone(decoded.column_by_name(name).unwrap());

    let n = column("n");
    assert_eq!(
        (n.as_primitive::<Int64Type>().value(0), n.is_null(0)),
        (0, false)
    );
    assert!(n.is_null(1));
    let s = column("s");
    assert_eq!((s.as_string_view().value(0), s.is_null(0)), ("", false));
    assert!(s.is_null(1));
    let b = column("b");
    assert!(!b.is_null(0) && !b.as_boolean().value(0));
    assert!(b.is_null(1));
    let ints = column("ints");
    let ints = ints.as_list::<i32>();
    assert_eq!(ints.value(0).len(), 0);
    assert_eq!(ints.value(1).as_primitive::<Int64Type>().values(), &[0, 2]);
    let tags = column("tags");
    assert_eq!(tags.as_map().value(0).len(), 1);
    assert_eq!(tags.as_map().value(1).len(), 0);
    let at = column("at");
    assert!(!at.is_null(0) && at.is_null(1));
    let renamed = column("_id");
    assert_eq!(renamed.as_primitive::<Int32Type>().value(0), 1);
    let pose = column("pose");
    assert!(!pose.is_null(0) && pose.is_null(1));
    let x = pose.as_struct().column(0);
    assert_eq!(
        (x.as_primitive::<Int32Type>().value(0), x.is_null(0)),
        (0, false)
    );
}

#[test]
fn what_a_typed_write_cannot_hold_is_refused_by_name() {
    let env = Env::new();
    let decimal = Decimal128Array::from(vec![1])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let ntz = TimestampMicrosecondArray::from(vec![1]);
    let one = || Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    let cases: [(ArrayRef, &str); 5] = [
        (
            record(vec![("price", Arc::new(decimal))], None),
            "message.price",
        ),
        (
            record(vec![("local", Arc::new(ntz))], None),
            "message.local",
        ),
        (record(vec![("a b", one())], None), "message.a b"),
        (record(vec![("x", one()), ("X", one())], None), "message.X"),
        (
            record(vec![("n", one()), ("_n", one())], None),
            "message._n",
        ),
    ];
    for (message, named) in cases {
        let e = write(&env, &rows_of(message), &[("topic", "/a")]).unwrap_err();
        assert!(e.contains(named), "{e}");
    }

    let ok = || rows_of(record(vec![("x", one())], None));
    let e = write(&env, &ok(), &[]).unwrap_err();
    assert!(e.contains("topic"), "{e}");

    let topic = Arc::new(arrow_array::StringViewArray::from(vec!["/a"])) as ArrayRef;
    let both = RecordBatch::try_from_iter([
        ("topic", topic),
        ("log_time", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("message", record(vec![("x", one())], None)),
    ])
    .unwrap();
    write(&env, &both, &[]).unwrap();

    let null = record(vec![("x", one())], Some(vec![false]));
    let e = write(&env, &rows_of(null), &[("topic", "/a")]).unwrap_err();
    assert!(e.contains("NULL `message`"), "{e}");
}

#[test]
fn schema_name_names_the_message_for_viewers() {
    let env = Env::new();
    let one = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    let rows = rows_of(record(vec![("x", one)], None));
    let bytes = write(
        &env,
        &rows,
        &[("topic", "/fix"), ("schemaName", "foxglove.LocationFix")],
    )
    .unwrap();

    let file = env.put("named.mcap", bytes);
    let o = env.options(&[("table", "schemas")]);
    let schemas = env.read(&file, &o).unwrap();
    let names = schemas.column_by_name("name").unwrap().as_string::<i32>();
    assert_eq!(names.value(0), "foxglove.LocationFix");
    let o = env.options(&[("decode", "typed"), ("topics", "/fix")]);
    let back = env.read(&file, &o).unwrap();
    assert_eq!(back.num_rows(), 1);

    let long = format!("a.{}", "B".repeat(254));
    for bad in [
        long.as_str(),
        "Message",
        "foxglove.",
        ".Log",
        "a b.Log",
        "google.protobuf.Timestamp",
    ] {
        let e = write(&env, &rows, &[("topic", "/a"), ("schemaName", bad)]).unwrap_err();
        assert!(e.contains("schemaName"), "{bad}: {e}");
    }
}

/// Writes a re-written envelope file per compression and a typed Protobuf file
/// into `$KRISHIV_MCAP_DUMP` for `tests/scripts/check_mcap_written.py` (the
/// MCAP project's Python reader and Rerun read them).
#[test]
#[ignore = "writes files for the reader check; run with KRISHIV_MCAP_DUMP=<dir>"]
fn dump_written_files_for_readers() {
    let Ok(dir) = std::env::var("KRISHIV_MCAP_DUMP") else {
        return;
    };
    std::fs::create_dir_all(&dir).unwrap();
    let env = Env::new();
    let o = env.options(&[("includeSchema", "true")]);
    let file = env.put("in.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let read = env.read(&file, &o).unwrap();
    for compression in ["zstd", "none"] {
        let bytes = write(&env, &read, &[("compression", compression)]).unwrap();
        std::fs::write(format!("{dir}/envelope-{compression}.mcap"), bytes).unwrap();
    }
    let bytes = write(&env, &rows_of(message()), &[("topic", "/robot")]).unwrap();
    std::fs::write(format!("{dir}/typed.mcap"), bytes).unwrap();
}
