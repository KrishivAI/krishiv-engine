// SPDX-License-Identifier: Apache-2.0
//! Memory a read holds beyond its bytes, reserved before it is built: the
//! typed `message` column of messages with many list elements, and the
//! string maps of Metadata and Channel records. Each read is refused under
//! a pool too small for it and goes through under one that holds it.

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::build::{self, Chan, Layout, Msg};
use super::{Env, rows};
use crate::io::{ByteRange, FileRef};
use crate::request::{ColumnPath, ScanRequest};

/// A pool too small for the reads below.
const SMALL: usize = 32 << 20;
/// A pool that holds them.
const LARGE: usize = 1 << 30;

/// Whether `e`, or one of its causes, is a refused reservation.
fn out_of_memory(e: &KrishivError) -> bool {
    std::iter::once(e)
        .chain(e.causes())
        .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory)
}

/// Every batch of `file` under a pool of `limit` bytes.
fn scan(
    env: &Env,
    file: &FileRef,
    kv: &[(&str, &str)],
    limit: usize,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let o = env.options(kv);
    let schema = env.try_schema_of(std::slice::from_ref(file), &o)?;
    env.scan_in(
        file,
        &ScanRequest::all(schema),
        &o,
        ByteRange::whole(file.size),
        Some(limit),
    )
}

/// The layouts each read is tried with: indexed (with a summary) and
/// linear (without one).
fn layouts() -> [Layout; 2] {
    [Layout::indexed("zstd", 10), Layout::bare("zstd", 10)]
}

/// `n` messages on channel 1, each `data`.
fn messages(n: u32, data: &[u8]) -> Vec<Msg> {
    (0..n)
        .map(|i| Msg::at(1, i, 10 + u64::from(i), data.to_vec()))
        .collect()
}

/// The DDL of a list of structs of `fields` BIGINT fields, and a payload of 20,000 empty objects.
fn wide_list(fields: usize) -> (String, Vec<u8>) {
    let names: Vec<String> = (0..fields).map(|i| format!("f{i}: BIGINT")).collect();
    let mut payload = b"{\"items\":[".to_vec();
    payload.extend_from_slice(&b"{},".repeat(20_000));
    payload.pop();
    payload.extend_from_slice(b"]}");
    (
        format!("items ARRAY<STRUCT<{}>>", names.join(", ")),
        payload,
    )
}

/// Every row of `batches` holds a valid `message` whose `items` is a list of
/// `len` valid structs of the BIGINT fields `f0`, `f1`, ... (`fields` of
/// them), every value NULL.
fn assert_null_items(batches: &[RecordBatch], len: usize, fields: usize) {
    let names: Vec<String> = (0..fields).map(|i| format!("f{i}")).collect();
    for b in batches {
        let m = b.column_by_name("message").unwrap().as_struct();
        assert_eq!(m.null_count(), 0);
        let items = m.column_by_name("items").unwrap().as_list::<i32>();
        assert_eq!(items.null_count(), 0);
        for row in 0..items.len() {
            let list = items.value(row);
            let list = list.as_struct();
            assert_eq!((list.len(), list.null_count()), (len, 0));
            assert_eq!(list.column_names(), names);
            for c in list.columns() {
                assert_eq!((c.data_type(), c.null_count()), (&DataType::Int64, len));
            }
        }
    }
}

#[test]
fn a_json_list_of_wide_elements_is_reserved_before_it_is_decoded() {
    let env = Env::new();
    // Each payload is a list of 20,000 empty objects (60 KB), typed as a
    // struct of 100 BIGINT fields: each message decodes to about 18 MB.
    let (schema, payload) = wide_list(100);
    let kv = [("decode", "typed"), ("messageSchema", schema.as_str())];
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", b"{}")];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(4, &payload));
        let file = env.put(&format!("wide-list-{}.mcap", layout.summary), w.bytes);
        let e = scan(&env, &file, &kv, SMALL).expect_err("the typed column is reserved");
        assert!(out_of_memory(&e), "{layout:?}: {e}");
        let batches = scan(&env, &file, &kv, LARGE).unwrap();
        // The batches close by the column's bound, as well as by rows and
        // payload bytes: two messages reach 32 MiB.
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, [2, 2], "{layout:?}");
        assert_null_items(&batches, 20_000, 100);
    }
}

#[test]
fn the_typed_column_waits_for_its_grant() {
    let env = Env::new();
    // The wide list above, with each ask withheld once: the decoder, stepped
    // again before its typed column's ask is granted, asks again before it
    // reads another row or decodes the column.
    let (schema, payload) = wide_list(100);
    let kv = [("decode", "typed"), ("messageSchema", schema.as_str())];
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", b"{}")];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(4, &payload));
        let file = env.put(
            &format!("withheld-{}.mcap", layout.summary),
            w.bytes.clone(),
        );
        let o = env.options(&kv);
        let req = ScanRequest::all(env.try_schema_of(std::slice::from_ref(&file), &o).unwrap());
        let (asks, batches) = env.asks(&file, &w.bytes, &req, &o, usize::MAX);
        assert_eq!(batches, [2, 2], "{layout:?}");
        // The typed column's asks are among those withheld.
        assert!(asks.iter().any(|a| *a >= 32 << 20), "{layout:?}: {asks:?}");
    }
}

#[test]
fn a_json_object_of_many_keys_is_reserved_before_it_is_read() {
    let env = Env::new();
    // One field selected from objects of 600,000 short keys (3.6 MB): the
    // reader notes every key, and where its value starts and ends, before it
    // picks the field, about 48 MB a message.
    let kv = [("decode", "typed"), ("messageSchema", "a BIGINT")];
    let mut payload = b"{\"a\":1".to_vec();
    payload.extend_from_slice(&b",\"k\":0".repeat(600_000));
    payload.push(b'}');
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", b"{}")];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(2, &payload));
        let file = env.put(&format!("many-keys-{}.mcap", layout.summary), w.bytes);
        let e = scan(&env, &file, &kv, SMALL).expect_err("the keys are reserved");
        assert!(out_of_memory(&e), "{layout:?}: {e}");
        let batches = scan(&env, &file, &kv, LARGE).unwrap();
        assert_eq!(rows(&batches), 2, "{layout:?}");
        assert_eq!(field_values(&batches, "a"), [Some(1); 2], "{layout:?}");
    }
}

/// The values of the field `name` of the valid `message` column, as
/// 64-bit integers, from every batch.
fn field_values(batches: &[RecordBatch], name: &str) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|b| {
            let m = b.column_by_name("message").unwrap().as_struct();
            assert_eq!(m.null_count(), 0);
            let f = m.column_by_name(name).unwrap();
            f.as_primitive::<arrow_array::types::Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn string_fields_are_reserved_at_their_views() {
    let env = Env::new();
    // 3,000 STRING fields, every one NULL in 700 empty objects: each value
    // is a 16-byte view all the same, about 36 MB of them.
    let fields: Vec<String> = (0..3_000).map(|i| format!("s{i} STRING")).collect();
    let schema = fields.join(", ");
    let kv = [("decode", "typed"), ("messageSchema", schema.as_str())];
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", b"{}")];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(700, b"{}"));
        let file = env.put(&format!("views-{}.mcap", layout.summary), w.bytes);
        let e = scan(&env, &file, &kv, SMALL).expect_err("the views are reserved");
        assert!(out_of_memory(&e), "{layout:?}: {e}");
        let batches = scan(&env, &file, &kv, LARGE).unwrap();
        assert_eq!(rows(&batches), 700, "{layout:?}");
        let names: Vec<String> = (0..3_000).map(|i| format!("s{i}")).collect();
        for b in &batches {
            let m = b.column_by_name("message").unwrap().as_struct();
            assert_eq!(m.null_count(), 0, "{layout:?}");
            assert_eq!(m.column_names(), names, "{layout:?}");
            for c in m.columns() {
                let want = (&DataType::Utf8View, b.num_rows());
                assert_eq!((c.data_type(), c.null_count()), want, "{layout:?}");
            }
        }
    }
}

#[test]
fn a_json_list_of_narrow_elements_reads_in_a_small_pool() {
    let env = Env::new();
    // The same list with one field per element: about 400 KB a message.
    let kv = [
        ("decode", "typed"),
        ("messageSchema", "items ARRAY<STRUCT<f0: BIGINT>>"),
    ];
    let mut payload = b"{\"items\":[".to_vec();
    payload.extend_from_slice(&b"{},".repeat(20_000));
    payload.pop();
    payload.extend_from_slice(b"]}");
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", b"{}")];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(4, &payload));
        let file = env.put(&format!("narrow-list-{}.mcap", layout.summary), w.bytes);
        let batches = scan(&env, &file, &kv, SMALL).unwrap();
        assert_eq!(rows(&batches), 4, "{layout:?}");
        assert_null_items(&batches, 20_000, 1);
    }
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v.to_le_bytes()[0] | 0x80);
        v >>= 7;
    }
    out.push(v.to_le_bytes()[0]);
}

fn bytes_field(out: &mut Vec<u8>, field: u64, b: &[u8]) {
    varint(out, field << 3 | 2);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn int_field(out: &mut Vec<u8>, field: u64, v: u64) {
    varint(out, field << 3);
    varint(out, v);
}

/// A descriptor set for `package t; message Inner { int64 f0 = 1; ... }`
/// with `width` fields, and `message Outer { repeated Inner items = 1; }`.
fn repeated_descriptor(width: u64) -> &'static [u8] {
    let field = |name: &str, number: u64, label: u64, ty: u64, type_name: &str| {
        let mut f = Vec::new();
        bytes_field(&mut f, 1, name.as_bytes());
        int_field(&mut f, 3, number);
        int_field(&mut f, 4, label);
        int_field(&mut f, 5, ty);
        if !type_name.is_empty() {
            bytes_field(&mut f, 6, type_name.as_bytes());
        }
        f
    };
    let mut inner = Vec::new();
    bytes_field(&mut inner, 1, b"Inner");
    for i in 0..width {
        bytes_field(&mut inner, 2, &field(&format!("f{i}"), i + 1, 1, 3, ""));
    }
    let mut outer = Vec::new();
    bytes_field(&mut outer, 1, b"Outer");
    bytes_field(&mut outer, 2, &field("items", 1, 3, 11, ".t.Inner"));
    let mut file = Vec::new();
    bytes_field(&mut file, 1, b"t.proto");
    bytes_field(&mut file, 2, b"t");
    bytes_field(&mut file, 4, &inner);
    bytes_field(&mut file, 4, &outer);
    bytes_field(&mut file, 12, b"proto3");
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    Box::leak(set.into_boxed_slice())
}

#[test]
fn a_protobuf_list_of_wide_elements_is_reserved_before_it_is_decoded() {
    let env = Env::new();
    // Each payload repeats an empty `Inner` 10,000 times (20 KB); each
    // element decodes to 50 BIGINT fields.
    let wide = repeated_descriptor(50);
    let narrow = repeated_descriptor(1);
    let payload = [0x0A, 0x00].repeat(10_000);
    let kv = [("decode", "typed")];
    for layout in layouts() {
        for (name, set, width, small) in [("wide", wide, 50, false), ("narrow", narrow, 1, true)] {
            let schemas: &[build::Sch<'_>] = &[(1, "t.Outer", "protobuf", set)];
            let channels: &[Chan] = &[(1, 1, "/a", "protobuf", &[])];
            let w = build::write(layout, schemas, channels, &messages(3, &payload));
            let file = env.put(&format!("{name}-pb-{}.mcap", layout.summary), w.bytes);
            let read = scan(&env, &file, &kv, SMALL);
            if small {
                let batches = read.unwrap();
                assert_eq!(rows(&batches), 3, "{name} {layout:?}");
                assert_null_items(&batches, 10_000, width);
            } else {
                let e = read.expect_err("the typed column is reserved");
                assert!(out_of_memory(&e), "{name} {layout:?}: {e}");
            }
            let batches = scan(&env, &file, &kv, LARGE).unwrap();
            assert_eq!(rows(&batches), 3, "{name} {layout:?}");
            assert_null_items(&batches, 10_000, width);
        }
    }
}

/// A descriptor set for `package t; message Outer { int64 f0 = 1; }` and
/// `n` empty messages beside it.
fn padded_descriptor(n: usize) -> &'static [u8] {
    let mut field = Vec::new();
    bytes_field(&mut field, 1, b"f0");
    int_field(&mut field, 3, 1);
    int_field(&mut field, 4, 1);
    int_field(&mut field, 5, 3);
    let mut outer = Vec::new();
    bytes_field(&mut outer, 1, b"Outer");
    bytes_field(&mut outer, 2, &field);
    let mut file = Vec::new();
    bytes_field(&mut file, 1, b"t.proto");
    bytes_field(&mut file, 2, b"t");
    bytes_field(&mut file, 4, &outer);
    for i in 0..n {
        let mut empty = Vec::new();
        bytes_field(&mut empty, 1, format!("E{i}").as_bytes());
        bytes_field(&mut file, 4, &empty);
    }
    bytes_field(&mut file, 12, b"proto3");
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    Box::leak(set.into_boxed_slice())
}

#[test]
fn a_message_schema_is_reserved_before_it_is_parsed() {
    let env = Env::new();
    // A DDL of 120,000 columns (about 1.2 MB) parses to many times its size.
    let ddl: String = (0..120_000)
        .map(|i| format!("c{i} INT"))
        .collect::<Vec<_>>()
        .join(", ");
    let kv = [("decode", "typed"), ("messageSchema", ddl.as_str())];
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", br#"{"type":"object"}"#)];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(3, br#"{"c0":1}"#));
        let file = env.put(&format!("ddl-{}.mcap", layout.summary), w.bytes);
        let o = env.options(&kv);
        let meta = |limit: usize| env.metadata(&file, &o, limit);
        let e = meta(SMALL).expect_err("the DDL is reserved");
        assert!(out_of_memory(&e), "{layout:?}: {e}");
        let schema = meta(LARGE).unwrap().schema();
        let message = schema.field_with_name("message").unwrap();
        let DataType::Struct(fields) = message.data_type() else {
            panic!("{layout:?}: message is {}", message.data_type());
        };
        assert_eq!(fields.len(), 120_000, "{layout:?}");
        for (i, f) in fields.iter().enumerate() {
            assert_eq!(f.name(), &format!("c{i}"), "{layout:?}");
            assert_eq!(f.data_type(), &DataType::Int32, "{layout:?}: c{i}");
        }
    }
}

#[test]
fn a_schema_is_reserved_before_it_is_parsed() {
    let env = Env::new();
    // A JSON Schema with an enum of 500,000 values (1 MB), and a descriptor
    // set of 100,000 empty messages (1 MB): each takes tens of times its
    // size parsed, past the small pool, whether the summary lists the
    // channels or the file is scanned for them.
    let mut doc = String::from(r#"{"type":"object","properties":{"a":{"type":"integer","enum":[0"#);
    doc.push_str(&",0".repeat(500_000));
    doc.push_str("]}}}");
    let doc: &'static [u8] = Box::leak(doc.into_bytes().into_boxed_slice());
    let kv = [("decode", "typed")];
    for layout in layouts() {
        for (name, schema, encoding, channel, payload, field, value) in [
            (
                "json",
                doc,
                "jsonschema",
                "json",
                &br#"{"a":0}"#[..],
                "a",
                0,
            ),
            (
                "pb",
                padded_descriptor(100_000),
                "protobuf",
                "protobuf",
                &[0x08, 0x07][..],
                "f0",
                7,
            ),
        ] {
            let full = if name == "pb" { "t.Outer" } else { "A" };
            let schemas: &[build::Sch<'_>] = &[(1, full, encoding, schema)];
            let channels: &[Chan] = &[(1, 1, "/a", channel, &[])];
            let w = build::write(layout, schemas, channels, &messages(3, payload));
            let file = env.put(&format!("{name}-schema-{}.mcap", layout.summary), w.bytes);
            let meta =
                |kv: &[(&str, &str)], limit: usize| env.metadata(&file, &env.options(kv), limit);
            let e = meta(&kv, SMALL).expect_err("the schema is reserved");
            assert!(out_of_memory(&e), "{name} {layout:?}: {e}");
            assert!(meta(&kv, LARGE).is_ok(), "{name} {layout:?}");
            // Read as envelopes, the schema is not parsed.
            assert!(meta(&[], SMALL).is_ok(), "{name} {layout:?}");
            let batches = scan(&env, &file, &kv, LARGE).unwrap();
            assert_eq!(
                field_values(&batches, field),
                [Some(value); 3],
                "{name} {layout:?}"
            );
        }
    }
}

#[test]
fn a_schema_of_tiny_items_is_reserved_at_its_measured_peak_or_refused() {
    let env = Env::new();
    let kv = [("decode", "typed")];
    // 2,000,000 empty messages (`22 00`) in one file of a descriptor set: 4.0 MB, 619 MiB
    // parsed (155 a byte); an `enum` of 2,000,000 `{"":1}`: 14 MB, 1,313 MiB parsed.
    let mut file = Vec::new();
    for _ in 0..2_000_000 {
        file.extend_from_slice(&[0x22, 0x00]);
    }
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    let protobuf: &'static [u8] = Box::leak(set.into_boxed_slice());
    assert!(protobuf.len() < 4 << 20, "{}", protobuf.len());
    let mut doc = String::from(r#"{"type":"object","properties":{"a":{"enum":[{"":1}"#);
    doc.push_str(&r#",{"":1}"#.repeat(2_000_000));
    doc.push_str("]}}}");
    let doc: &'static [u8] = Box::leak(doc.into_bytes().into_boxed_slice());
    assert!(doc.len() > 4 << 20);
    for layout in layouts() {
        for (name, schema, encoding, channel, full) in [
            ("pb", protobuf, "protobuf", "protobuf", "t.Outer"),
            ("json", doc, "jsonschema", "json", "A"),
        ] {
            let schemas: &[build::Sch<'_>] = &[(1, full, encoding, schema)];
            let channels: &[Chan] = &[(1, 1, "/a", channel, &[])];
            let w = build::write(layout, schemas, channels, &messages(3, b"{}"));
            let file = env.put(&format!("{name}-tiny-{}.mcap", layout.summary), w.bytes);
            let o = env.options(&kv);
            let meta = |limit: usize| env.metadata(&file, &o, limit);
            if name == "pb" {
                // Under the ceiling: reserved at 160 a byte (640 MB), past the small pool.
                let small = meta(SMALL).expect_err("reserved");
                assert!(out_of_memory(&small), "{name} {layout:?}: {small}");
            } else {
                // Over the ceiling: refused before the parse, in a pool that holds the record.
                let large = meta(LARGE).expect_err("refused");
                assert!(!out_of_memory(&large), "{name} {layout:?}: {large}");
                assert!(large.to_string().contains("typed read parses"), "{large}");
            }
        }
    }
}

/// `n` keys, short and in order, with empty values.
fn keys(n: usize) -> &'static [(&'static str, &'static str)] {
    let kv: Vec<(&'static str, &'static str)> = (0..n)
        .map(|i| (&*Box::leak(format!("k{i:07}").into_boxed_str()), ""))
        .collect();
    Box::leak(kv.into_boxed_slice())
}

/// The `metadata` map of the first row of `batch` holds the entries of `kv`
/// (sorted by key) and no others, in any order, none of them NULL.
fn assert_map(batch: &RecordBatch, kv: &[(&str, &str)], context: &str) {
    let map = batch.column_by_name("metadata").unwrap().as_map();
    assert!(map.is_valid(0), "{context}");
    let entries = map.value(0);
    let (k, v) = (entries.column(0).as_string::<i32>(), entries.column(1));
    let v = v.as_string::<i32>();
    let mut got: Vec<(&str, Option<&str>)> = (0..entries.len())
        .map(|i| (k.value(i), v.is_valid(i).then(|| v.value(i))))
        .collect();
    got.sort_unstable();
    let want: Vec<(&str, Option<&str>)> = kv.iter().map(|(k, v)| (*k, Some(*v))).collect();
    assert!(got == want, "{context}: the entries differ");
}

#[test]
fn a_metadata_records_map_is_reserved_before_it_is_parsed() {
    let env = Env::new();
    // 400,000 short keys: 6 MB of record, about 70 MB once parsed.
    let big = keys(400_000);
    let small = keys(1_000);
    // Three values of 2 MB: 6 MB of record, about as much parsed, which a
    // bound from the record's length alone would put past the pool.
    let value: &'static str = Box::leak("v".repeat(2 << 20).into_boxed_str());
    let long: &'static [(&'static str, &'static str)] =
        Box::leak(vec![("a", value), ("b", value), ("c", value)].into_boxed_slice());
    for layout in layouts() {
        for (name, kv, fits) in [
            ("big", big, false),
            ("small", small, true),
            ("long", long, true),
        ] {
            let at = std::cell::Cell::new((0, 0));
            let w = build::write_side(
                layout,
                build::ROBOT_SCHEMAS,
                build::ROBOT_CHANNELS,
                &build::robot_messages(),
                |out| {
                    let start = out.len();
                    build::metadata_record(out, "calibration", kv);
                    at.set((start as u64, (out.len() - start) as u64));
                },
                (0, 1),
                |out| build::metadata_index(out, at.get(), "calibration"),
            );
            let file = env.put(&format!("meta-{name}-{}.mcap", layout.summary), w.bytes);
            let opts = [("table", "metadata")];
            let read = scan(&env, &file, &opts, SMALL);
            if fits {
                assert_eq!(rows(&read.unwrap()), 1, "{name} {layout:?}");
            } else {
                let e = read.expect_err("the map is reserved");
                assert!(out_of_memory(&e), "{name} {layout:?}: {e}");
            }
            let batches = scan(&env, &file, &opts, LARGE).unwrap();
            assert_eq!(rows(&batches), 1, "{name} {layout:?}");
            assert_map(&batches[0], kv, &format!("{name} {layout:?}"));
        }
    }
}

#[test]
fn a_long_metadata_record_is_refused_before_it_is_fetched() {
    use crate::format::{FileFormat, Step};
    let env = Env::new();
    // A 6 MB Metadata record with no summary, under a 1 MiB limit: refused
    // from its header, with no fetch longer than the linear window (4 MiB).
    let value: &'static str = Box::leak("v".repeat(2 << 20).into_boxed_str());
    let kv: &[(&str, &str)] = &[("a", value), ("b", value), ("c", value)];
    let w = build::write_side(
        Layout::bare("zstd", 10),
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &build::robot_messages(),
        |out| build::metadata_record(out, "calibration", kv),
        (0, 1),
        |_| {},
    );
    let file = env.put("long-metadata.mcap", w.bytes.clone());
    let o = env.options(&[
        ("table", "metadata"),
        ("krishiv.mcap.maxChunkBytes", "1048576"),
    ]);
    let req = ScanRequest::all(env.try_schema_of(std::slice::from_ref(&file), &o).unwrap());
    let (longest, e) = env.rt.block_on(async {
        let m = env
            .io
            .read_metadata(
                &crate::McapFormat,
                &file,
                crate::MetadataNeeds::default(),
                &o,
            )
            .await
            .unwrap();
        let units = crate::McapFormat
            .plan_units(m.as_ref(), &ByteRange::whole(file.size), &req)
            .unwrap();
        let mut d = crate::McapFormat
            .open(&env.io, m, units, &req, &o)
            .await
            .unwrap();
        let mut longest = 0;
        loop {
            match d.step() {
                Ok(Step::NeedData(ranges)) => {
                    let data = ranges
                        .into_iter()
                        .map(|r| {
                            longest = longest.max(r.end - r.start);
                            let at = |o: u64| usize::try_from(o).unwrap();
                            let b = bytes::Bytes::copy_from_slice(&w.bytes[at(r.start)..at(r.end)]);
                            (r, b)
                        })
                        .collect();
                    d.push(data).unwrap();
                }
                Ok(_) => panic!("the record was read"),
                Err(e) => return (longest, e.into_error("long-metadata.mcap")),
            }
        }
    });
    super::is_class(&e, ErrorClass::KrishivCompressedChunkTooLarge);
    assert!(longest <= 4 << 20, "{longest}");
}

/// The metadata of `file`, read in a memory pool of `limit` bytes.
fn metadata(env: &Env, file: &FileRef, limit: usize) -> Result<usize, KrishivError> {
    use crate::format::FileFormat;
    use crate::{McapFormat, MetadataNeeds};
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let io = env.io.clone().with_memory(pool.child("q", None));
    env.rt
        .block_on(McapFormat.read_metadata(&io, file, MetadataNeeds::default(), &env.options(&[])))
        .map(|m| m.schema().fields().len())
        .map_err(|e| e.into_error("channel.mcap"))
}

#[test]
fn a_channels_map_is_reserved_before_it_is_parsed() {
    let env = Env::new();
    // A channel with 400,000 metadata keys (6 MB, about 70 MB parsed).
    let kv = keys(400_000);
    let channels: &'static [Chan] = Box::leak(Box::new([(1, 0, "/a", "json", kv)]));
    let data = b"{}".to_vec();
    // In the summary, read with the file's metadata.
    let w = build::write(
        Layout::indexed("zstd", 10),
        &[],
        channels,
        &messages(2, &data),
    );
    let file = env.put("channel-summary.mcap", w.bytes);
    let e = metadata(&env, &file, SMALL).expect_err("the summary's map is reserved");
    assert!(out_of_memory(&e), "{e}");
    assert!(metadata(&env, &file, LARGE).unwrap() > 0);
    assert_eq!(rows(&scan(&env, &file, &[], LARGE).unwrap()), 2);
    let channel_map = |file: &FileRef, name: &str| {
        let batches = scan(&env, file, &[("table", "channels")], LARGE).unwrap();
        assert_eq!(rows(&batches), 1, "{name}");
        assert_map(&batches[0], kv, name);
    };
    channel_map(&file, "summary");
    // Read linearly: in the data section, and inside a chunk.
    let cases = [
        ("data", Layout::bare("zstd", 10), channels),
        (
            "chunk",
            Layout {
                chunk_channels: channels,
                ..Layout::bare("", 10)
            },
            &[][..],
        ),
    ];
    for (name, layout, top) in cases {
        let w = build::write(layout, &[], top, &messages(2, &data));
        let file = env.put(&format!("channel-{name}.mcap"), w.bytes);
        let Err(e) = scan(&env, &file, &[], SMALL) else {
            panic!("{name}: the map is not reserved");
        };
        assert!(out_of_memory(&e), "{name}: {e}");
        assert_eq!(rows(&scan(&env, &file, &[], LARGE).unwrap()), 2, "{name}");
        channel_map(&file, name);
    }
}

/// The process's peak resident size, in bytes, under nextest's process per
/// test on Linux, where it is this test's own; `None` elsewhere.
fn own_peak_bytes() -> Option<usize> {
    if !cfg!(target_os = "linux") || std::env::var_os("NEXTEST_EXECUTION_MODE").is_none() {
        return None;
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb: usize = status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some(kb << 10)
}

/// Resets the process's peak resident size to its current size (Linux).
fn reset_peak() -> Option<usize> {
    std::fs::write("/proc/self/clear_refs", "5").ok()?;
    own_peak_bytes()
}

#[test]
fn a_large_malformed_json_message_fails_without_being_tokenised_again() {
    // One message `{"x":[1,1,...` of 8 MiB that never closes, a few KB of
    // file once compressed. The reader's own error order would collect every
    // token of it (about 35 times its size, unreserved) to pick the error
    // Spark reports first; an MCAP read fails it as FAILED_READ_FILE
    // whatever it is, under a pool of 64 MiB, at a peak far below that.
    let env = Env::new();
    let schema: &[u8] = br#"{"type":"object","properties":{"a":{"type":"integer"}}}"#;
    let mut payload = b"{\"x\":[".to_vec();
    payload.extend_from_slice(&b"1,".repeat(4 << 20));
    payload.push(b'1');
    let kv = [("decode", "typed")];
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", schema)];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(1, &payload));
        assert!(w.bytes.len() < 64 << 10, "{}", w.bytes.len());
        let file = env.put(&format!("malformed-big-{}.mcap", layout.summary), w.bytes);
        let before = reset_peak();
        let e = scan(&env, &file, &kv, 64 << 20).expect_err("malformed");
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{layout:?}: {e}"
        );
        assert!(!out_of_memory(&e), "{layout:?}: {e}");
        // Measured in a debug build: about 48 MiB above the start of the
        // read (the payload, its text, the kept copy and the error's), and
        // about 275 MiB when the message was tokenised again.
        if let (Some(before), Some(peak)) = (before, own_peak_bytes()) {
            let grew = peak.saturating_sub(before);
            assert!(grew < 96 << 20, "{layout:?}: grew {} MiB", grew >> 20);
        }
    }
}

/// A descriptor set of one file `t.proto`, package `package`, with `messages` (encoded `DescriptorProto`s).
fn descriptor_of(package: &str, messages: &[Vec<u8>]) -> &'static [u8] {
    let mut file = Vec::new();
    bytes_field(&mut file, 1, b"t.proto");
    bytes_field(&mut file, 2, package.as_bytes());
    for m in messages {
        bytes_field(&mut file, 4, m);
    }
    bytes_field(&mut file, 12, b"proto3");
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    Box::leak(set.into_boxed_slice())
}

/// A field `name` (number `number`, optional) of kind `kind` (11 message, 3 int64), of type `type_name` for a message.
fn field_of(name: &str, number: u64, kind: u64, type_name: &str) -> Vec<u8> {
    let mut f = Vec::new();
    bytes_field(&mut f, 1, name.as_bytes());
    int_field(&mut f, 3, number);
    int_field(&mut f, 4, 1);
    int_field(&mut f, 5, kind);
    if !type_name.is_empty() {
        bytes_field(&mut f, 6, type_name.as_bytes());
    }
    f
}

/// A message `name` of `fields`.
fn message_of(name: &str, fields: &[Vec<u8>]) -> Vec<u8> {
    let mut m = Vec::new();
    bytes_field(&mut m, 1, name.as_bytes());
    for f in fields {
        bytes_field(&mut m, 2, f);
    }
    m
}

/// The refusal of a schema whose expansion or names no reservation covers: not an out-of-memory
/// error (the pool holds the record), but a refusal naming the limit, for both layouts.
fn assert_refused(env: &Env, set: &'static [u8], full: &str, name: &str, says: &str) {
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, full, "protobuf", set)];
        let channels: &[Chan] = &[(1, 1, "/a", "protobuf", &[])];
        let w = build::write(layout, schemas, channels, &messages(3, b""));
        let file = env.put(&format!("{name}-{}.mcap", layout.summary), w.bytes);
        let o = env.options(&[("decode", "typed")]);
        let e = env
            .metadata(&file, &o, LARGE)
            .expect_err("refused before it is built");
        assert!(!out_of_memory(&e), "{name} {layout:?}: {e}");
        assert!(e.to_string().contains(says), "{name} {layout:?}: {e}");
    }
}

#[test]
fn a_protobuf_schema_that_fans_out_over_many_fields_is_refused() {
    // 11 messages, each with two fields of the next, the last with 1,000 int64 fields: 15 KB of
    // schema that expands to about a million fields (451 MiB built, with 2 MiB reserved before).
    let env = Env::new();
    let wide: Vec<Vec<u8>> = (0..1000)
        .map(|i| field_of(&format!("f{i}"), i + 1, 3, ""))
        .collect();
    let mut messages = Vec::new();
    for i in 0..10 {
        let next = format!(".t.M{}", i + 1);
        messages.push(message_of(
            &format!("M{i}"),
            &[field_of("a", 1, 11, &next), field_of("b", 2, 11, &next)],
        ));
    }
    messages.push(message_of("M10", &wide));
    let set = descriptor_of("t", &messages);
    assert!(set.len() < 20_000, "{}", set.len());
    assert_refused(&env, set, "t.M0", "fanout", "expands to more than");
}

#[test]
fn a_protobuf_schema_whose_names_repeat_a_long_package_is_refused() {
    // A package name of 1 MiB is part of the full name of each of 600 empty messages: 600 MiB of
    // names from a 1 MiB file, before the parse is done.
    let env = Env::new();
    let package = "p".repeat(1 << 20);
    let messages: Vec<Vec<u8>> = (0..600)
        .map(|i| message_of(&format!("E{i}"), &[]))
        .collect();
    let set = descriptor_of(&package, &messages);
    assert_refused(&env, set, "p.E0", "names", "message and enum names");
}

#[test]
fn a_schema_past_the_limit_is_refused_by_name_even_in_a_small_pool() {
    // 5 MB of JSON Schema: the refusal names the limit, not the 384 MiB it would have reserved.
    let env = Env::new();
    let doc = format!(
        r#"{{"type":"object","properties":{{"a":{{"enum":[{}1]}}}}}}"#,
        "1,".repeat(2_600_000)
    );
    let doc: &'static [u8] = Box::leak(doc.into_bytes().into_boxed_slice());
    assert!(doc.len() > 4 << 20);
    for layout in layouts() {
        let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", doc)];
        let channels: &[Chan] = &[(1, 1, "/a", "json", &[])];
        let w = build::write(layout, schemas, channels, &messages(3, b"{}"));
        let file = env.put(&format!("big-{}.mcap", layout.summary), w.bytes);
        let o = env.options(&[("decode", "typed")]);
        let e = env.metadata(&file, &o, SMALL).expect_err("refused");
        assert!(!out_of_memory(&e), "{layout:?}: {e}");
        assert!(e.to_string().contains("typed read parses"), "{e}");
    }
}

/// An enum `name` with one value.
fn enum_of(name: &str) -> Vec<u8> {
    let mut value = Vec::new();
    bytes_field(&mut value, 1, b"A");
    int_field(&mut value, 2, 0);
    let mut e = Vec::new();
    bytes_field(&mut e, 1, name.as_bytes());
    bytes_field(&mut e, 2, &value);
    e
}

#[test]
fn a_protobuf_schema_whose_enums_repeat_a_long_package_is_refused() {
    // A package name of 1 MiB is part of the full name of each of 4,000 enums: 4 GB of names.
    let env = Env::new();
    let package = "p".repeat(1 << 20);
    let mut file = Vec::new();
    bytes_field(&mut file, 1, b"t.proto");
    bytes_field(&mut file, 2, package.as_bytes());
    bytes_field(&mut file, 4, &message_of("M", &[field_of("a", 1, 3, "")]));
    for i in 0..4000 {
        bytes_field(&mut file, 5, &enum_of(&format!("E{i}")));
    }
    bytes_field(&mut file, 12, b"proto3");
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    let set: &'static [u8] = Box::leak(set.into_boxed_slice());
    assert_refused(&env, set, "p.M", "enum-package", "message and enum names");
}

#[test]
fn a_protobuf_schema_whose_nested_enums_repeat_a_long_message_name_is_refused() {
    // One message named with 1 MiB holds 4,000 nested enums, each full name repeating it.
    let env = Env::new();
    let mut m = message_of(&"m".repeat(1 << 20), &[field_of("a", 1, 3, "")]);
    for i in 0..4000 {
        bytes_field(&mut m, 4, &enum_of(&format!("E{i}")));
    }
    let set = descriptor_of("t", &[m]);
    assert_refused(&env, set, "t.m", "enum-nested", "message and enum names");
}

#[test]
fn a_protobuf_schema_that_copies_a_long_field_name_along_many_paths_is_refused() {
    // M0 has 8,000 fields of M1, and M1 one field with a name of 500,000 bytes: 8,000 copies of it
    // in the type and the plan (4 GB), from 683 KB of schema and 8,001 expanded fields.
    let env = Env::new();
    let many: Vec<Vec<u8>> = (0..8000)
        .map(|i| field_of(&format!("f{i}"), i + 1, 11, ".t.M1"))
        .collect();
    let long = field_of(&"n".repeat(500_000), 1, 3, "");
    let set = descriptor_of("t", &[message_of("M0", &many), message_of("M1", &[long])]);
    assert_refused(&env, set, "t.M0", "field-names", "expanded field names");
}

#[test]
fn an_indexed_read_reserves_the_schema_data_it_copies_into_rows() {
    static SCHEMA: [u8; 1 << 20] = [b' '; 1 << 20];
    let env = Env::new();
    let written = build::write(
        Layout::indexed("zstd", 24),
        &[(1, "Imu", "jsonschema", &SCHEMA)],
        &[build::ROBOT_CHANNELS[0]],
        &messages(24, b"x"),
    );
    let file = env.put("wide.mcap", written.bytes.clone());
    let o = env.options(&[("includeSchema", "true")]);
    let largest = |column: &str| {
        let req = ScanRequest::new(env.schema(&o), vec![ColumnPath::new(column)]);
        let (asks, _) = env.asks(&file, &written.bytes, &req, &o, 0);
        asks.into_iter().max().unwrap_or(0)
    };
    // 24 rows each copy the 1 MiB schema; a read of the topics copies none.
    let (copied, not_copied) = (largest("schema_data"), largest("topic"));
    assert!(
        copied >= not_copied + (24 << 20),
        "{copied} against {not_copied}"
    );
}

#[test]
fn a_linear_read_reserves_the_schema_data_it_copies_into_rows() {
    static SCHEMA: [u8; 1 << 20] = [b' '; 1 << 20];
    static IN_CHUNK: &[(u16, &str, &str, &[u8])] = &[(1, "Imu", "jsonschema", &SCHEMA)];
    let env = Env::new();
    // The schema before the chunk (known when the chunk is met) and inside it.
    for (compression, inside) in [("", false), ("zstd", false), ("", true), ("zstd", true)] {
        let mut layout = Layout::bare(compression, 24);
        if inside {
            layout.chunk_schemas = IN_CHUNK;
        }
        let written = build::write(
            layout,
            &[(1, "Imu", "jsonschema", &SCHEMA)],
            &[build::ROBOT_CHANNELS[0]],
            &messages(24, b"x"),
        );
        let file = env.put("wide.mcap", written.bytes.clone());
        let o = env.options(&[("includeSchema", "true")]);
        let largest = |column: &str| {
            let req = ScanRequest::new(env.schema(&o), vec![ColumnPath::new(column)]);
            let (asks, _) = env.asks(&file, &written.bytes, &req, &o, 0);
            asks.into_iter().max().unwrap_or(0)
        };
        let (copied, not_copied) = (largest("schema_data"), largest("topic"));
        assert!(
            copied >= not_copied + (24 << 20),
            "{compression:?} {inside}: {copied} against {not_copied}"
        );
    }
}
