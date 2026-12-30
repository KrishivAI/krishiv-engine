// SPDX-License-Identifier: Apache-2.0
//! Writing message rows: what is written reads back equal, and what cannot
//! be written is refused.

use std::sync::Arc;

use arrow_array::StringViewArray;
use arrow_array::{ArrayRef, BinaryArray, BinaryViewArray, Int64Array, RecordBatch, StringArray};
use arrow_array::{TimestampMicrosecondArray, cast::AsArray, types::Int64Type};
use krishiv_common::error::ErrorClass;

use super::build::{Layout, robot};
use super::{Env, is_class};
use crate::format::{Encoder, FileFormat};
use crate::mcap::McapFormat;
use crate::mcap::encode::{McapEncoder, Message};

/// The bytes of a file holding `batch`, written with the options `kv`.
pub(super) fn write(
    env: &Env,
    batch: &RecordBatch,
    kv: &[(&str, &str)],
) -> Result<Vec<u8>, String> {
    let o = env.options(kv);
    let schema = batch.schema();
    let mut w = env
        .rt
        .block_on(McapFormat.writer(&env.io, Arc::clone(&schema), &o))
        .map_err(|e| e.to_string())?;
    w.write(batch).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    w.flush().map_err(|e| e.to_string())?;
    while let Some(b) = w.take_bytes() {
        out.extend_from_slice(&b);
    }
    let done = w.finish().map_err(|e| e.to_string())?;
    out.extend_from_slice(&done.tail);
    Ok(out)
}

/// `batch` without the columns named `drop`.
fn without(batch: &RecordBatch, drop: &[&str]) -> RecordBatch {
    let keep: Vec<usize> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !drop.contains(&f.name().as_str()))
        .map(|(i, _)| i)
        .collect();
    batch.project(&keep).unwrap()
}

/// The minimal required columns, one row.
fn minimal(log_time: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("topic", Arc::new(StringArray::from(vec!["/a"])) as ArrayRef),
        ("log_time", log_time),
        (
            "message_encoding",
            Arc::new(StringArray::from(vec!["json"])) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(BinaryArray::from(vec![b"".as_slice()])) as ArrayRef,
        ),
    ])
    .unwrap()
}

#[test]
fn what_the_writer_keeps_is_counted_as_held() {
    let env = Env::new();
    let o = env.options(&[("compression", "none")]);
    let mut w = McapEncoder::open(&o).unwrap();
    let schema = vec![7u8; 10_000];
    let put = |w: &mut McapEncoder, topic: &str| {
        w.put(&Message {
            topic,
            encoding: "json",
            schema: Some(("s", "jsonschema", &schema)),
            sequence: 0,
            log_time: 0,
            publish_time: 0,
            payload: b"",
        })
        .unwrap();
    };
    // Empty payloads still take a record and an index entry each.
    for _ in 0..1_000 {
        put(&mut w, "/a");
    }
    w.take_bytes();
    assert!(w.buffered_bytes() > 1_000 * (31 + 16) + 2 * schema.len());
    // Channels and their schemas stay once their chunks are written out.
    for i in 0..100 {
        put(&mut w, &format!("/t{i}"));
    }
    w.flush().unwrap();
    w.take_bytes();
    let channels = w.buffered_bytes();
    assert!(channels > 100 * schema.len(), "{channels}");
    // So does the index of each chunk.
    for _ in 0..100 {
        put(&mut w, "/a");
        w.flush().unwrap();
    }
    w.take_bytes();
    assert!(w.buffered_bytes() > channels + 100 * 64);
}

#[test]
fn a_read_written_again_reads_back_equal() {
    let env = Env::new();
    let o = env.options(&[("includeSchema", "true")]);
    let file = env.put("in.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let read = env.read(&file, &o).unwrap();
    for compression in ["zstd", "none"] {
        let bytes = write(&env, &read, &[("compression", compression)]).unwrap();
        let name = format!("out-{compression}.mcap");
        let out = env.read(&env.put(&name, bytes), &o).unwrap();
        // The writer numbers channels itself.
        assert_eq!(
            without(&out, &["channel_id"]),
            without(&read, &["channel_id"])
        );
    }
}

#[test]
fn the_engines_view_arrays_are_written() {
    let env = Env::new();
    let view = |s: &str| Arc::new(StringViewArray::from(vec![s])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        ("topic", view("/a")),
        ("log_time", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        ("message_encoding", view("json")),
        (
            "payload",
            Arc::new(BinaryViewArray::from(vec![b"{}".as_slice()])) as ArrayRef,
        ),
    ])
    .unwrap();
    let bytes = write(&env, &batch, &[]).unwrap();
    let out = env
        .read(&env.put("out.mcap", bytes), &env.options(&[]))
        .unwrap();
    let payload = out.column_by_name("payload").unwrap();
    assert_eq!(payload.as_binary::<i32>().value(0), b"{}");
}

#[test]
fn absent_columns_take_their_defaults() {
    let env = Env::new();
    let batch = minimal(Arc::new(TimestampMicrosecondArray::from(vec![7])));
    let bytes = write(&env, &batch, &[]).unwrap();
    let out = env
        .read(&env.put("out.mcap", bytes), &env.options(&[]))
        .unwrap();
    let long = |name: &str| {
        out.column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
            .value(0)
    };
    assert_eq!(out.num_rows(), 1);
    assert_eq!(long("log_time"), 7_000);
    assert_eq!(long("publish_time"), 7_000);
    assert_eq!(long("sequence"), 0);
    assert!(out.column_by_name("schema_name").unwrap().is_null(0));
}

#[test]
fn what_cannot_be_written_is_refused() {
    let env = Env::new();
    let negative = minimal(Arc::new(Int64Array::from(vec![-1])));
    let e = write(&env, &negative, &[]).unwrap_err();
    assert!(e.contains("log_time"), "{e}");

    // A schema name without the schema itself.
    let o = env.options(&[]);
    let file = env.put("in.mcap", robot(Layout::indexed("", 10)).bytes);
    let read = env.read(&file, &o).unwrap();
    let e = write(&env, &read, &[]).unwrap_err();
    assert!(e.contains("includeSchema"), "{e}");

    let side = env.options(&[("table", "channels")]);
    let e = McapFormat
        .check_write(&env.schema(&side), &o)
        .unwrap_err()
        .into_error("out.mcap");
    is_class(&e, ErrorClass::KrishivUnsupportedFeature);
}
