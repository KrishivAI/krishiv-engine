// SPDX-License-Identifier: Apache-2.0
//! `decode=typed` over the protobuf and JSON samples (written by the MCAP
//! project's Python writer, `tests/fixtures/mcap/make-samples.py`).

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use krishiv_common::error::ErrorClass;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_kernels::json::{JsonOptions, write_json};

use super::build::{self, Layout, robot};
use super::{Env, FIXTURES};

/// 2026-01-01T00:00:00Z in nanoseconds, the samples' first time.
const T0: i64 = 1_767_225_600_000_000_000;

fn sample(env: &Env, name: &str) -> crate::io::FileRef {
    env.local(name)
}

/// The `message` column as JSON text, one string per row.
fn messages(batch: &RecordBatch) -> Vec<Option<String>> {
    let col: &ArrayRef = batch.column_by_name("message").unwrap();
    let text = write_json(col, &JsonOptions::new(), &resolve_zone("UTC").unwrap()).unwrap();
    let text = text.as_string::<i32>();
    (0..text.len())
        .map(|i| text.is_valid(i).then(|| text.value(i).to_owned()))
        .collect()
}

#[test]
fn protobuf_messages_decode_into_a_struct() {
    let env = Env::new();
    let file = sample(&env, "sample-protobuf.mcap");
    let o = env.options(&[("decode", "typed"), ("topics", "/pose,/pose_backup")]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(b.num_rows(), 60);
    assert!(b.column_by_name("payload").is_none());
    let m = messages(&b);
    assert_eq!(
        m[7].as_deref(),
        Some(
            r#"{"frame_id":"base_1","stamp_ns":1767225600070000000,"position":{"x":3.5,"y":-1.75,"z":1.0},"covariance":[7.0],"mode":"MODE_AUTO"}"#
        )
    );
    // No position (an unset message field) and an empty repeated field.
    assert_eq!(
        m[9].as_deref(),
        Some(r#"{"frame_id":"base_0","stamp_ns":1767225600090000000,"covariance":[]}"#)
    );
    let topics = b.column_by_name("topic").unwrap().as_string::<i32>();
    assert_eq!(topics.value(55), "/pose_backup");
    let log = b
        .column_by_name("log_time")
        .unwrap()
        .as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(log.value(59), T0 + 590_000_000);
    // The same rows through a linear read (a time range keeps every chunk).
    let o = env.options(&[("decode", "typed"), ("topics", "/pose"), ("startTime", "0")]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(b.num_rows(), 50);
    assert_eq!(messages(&b)[7], m[7]);
}

#[test]
fn json_messages_decode_through_the_json_schema_or_message_schema() {
    let env = Env::new();
    let file = sample(&env, "sample-json.mcap");
    let o = env.options(&[("decode", "typed")]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(b.num_rows(), 40);
    assert_eq!(
        b.schema()
            .field_with_name("message")
            .unwrap()
            .data_type()
            .to_string(),
        env.try_schema_of(std::slice::from_ref(&file), &o)
            .unwrap()
            .field_with_name("message")
            .unwrap()
            .data_type()
            .to_string()
    );
    let m = messages(&b);
    // Fields in name order, as Spark's JSON inference orders them.
    assert_eq!(
        m[1].as_deref(),
        Some(
            r#"{"battery":98.5,"charging":false,"errors":[0],"label":"run-1","wheel":{"left":0.1,"right":0.2}}"#
        )
    );
    // A missing field is NULL; an extra field is not read.
    assert!(!m[7].as_deref().unwrap().contains("label"), "{:?}", m[7]);
    assert!(!m[9].as_deref().unwrap().contains("extra"), "{:?}", m[9]);

    let o = env.options(&[
        ("decode", "typed"),
        ("messageSchema", "label STRING, battery DOUBLE"),
    ]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(
        messages(&b)[2].as_deref(),
        Some(r#"{"label":"run-2","battery":97.0}"#)
    );
}

#[test]
fn typed_reads_need_one_schema_and_a_known_encoding() {
    let env = Env::new();
    let file = sample(&env, "sample-protobuf.mcap");
    // /pose and /diag carry different schemas.
    let o = env.options(&[("decode", "typed")]);
    let e = env.read(&file, &o).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    assert!(e.to_string().contains("/diag"), "{e}");
    // The JSON channel alone reads.
    let o = env.options(&[("decode", "typed"), ("topics", "/diag")]);
    assert_eq!(
        messages(&env.read(&file, &o).unwrap())[5].as_deref(),
        Some(r#"{"level":5}"#)
    );
    // messageSchema is for JSON channels.
    let o = env.options(&[
        ("decode", "typed"),
        ("topics", "/pose"),
        ("messageSchema", "x INT"),
    ]);
    let e = env.read(&file, &o).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    // A topic no channel has: no rows, an empty message struct.
    let o = env.options(&[("decode", "typed"), ("topics", "/none")]);
    assert_eq!(env.read(&file, &o).unwrap().num_rows(), 0);

    // The robot file's channels are `raw`: not decoded.
    let robot = env.put("robot.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let o = env.options(&[("decode", "typed"), ("topics", "/cam")]);
    let e = env.read(&robot, &o).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}

#[test]
fn a_typed_read_of_a_file_without_a_summary_lists_its_channels_first() {
    let env = Env::new();
    let bytes = std::fs::read(format!("{FIXTURES}/sample-json.mcap")).unwrap();
    // Cut the summary: the data section, a DataEnd record, an empty footer
    // and the magic.
    let summary_start = {
        let f = &bytes[bytes.len() - 37..];
        usize::try_from(u64::from_le_bytes(f[9..17].try_into().unwrap())).unwrap()
    };
    let mut bare = bytes[..summary_start].to_vec();
    bare.push(0x02);
    bare.extend_from_slice(&20u64.to_le_bytes());
    bare.extend_from_slice(&[0; 20]);
    bare.extend_from_slice(build::MAGIC);
    let file = env.put("bare.mcap", bare);
    let o = env.options(&[("decode", "typed")]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(b.num_rows(), 40);
    assert!(
        messages(&b)[1]
            .as_deref()
            .unwrap()
            .contains(r#""label":"run-1""#)
    );
}

#[test]
fn a_malformed_payload_fails_the_read() {
    let env = Env::new();
    let rows: Vec<build::Msg> = (0..3u32)
        .map(|i| build::Msg {
            channel: 1,
            sequence: i,
            log_time: 10 + u64::from(i),
            publish_time: 10 + u64::from(i),
            data: if i == 1 {
                b"{not json".to_vec()
            } else {
                br#"{"a":1}"#.to_vec()
            },
        })
        .collect();
    let schemas: &[build::Sch] = &[(
        1,
        "A",
        "jsonschema",
        br#"{"type":"object","properties":{"a":{"type":"integer"}}}"#,
    )];
    let channels: &[build::Chan] = &[(1, 1, "/a", "json", &[])];
    let w = build::write(Layout::indexed("", 10), schemas, channels, &rows);
    let file = env.put("bad.mcap", w.bytes);
    let o = env.options(&[("decode", "typed")]);
    let e = env.read(&file, &o).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    assert!(e.causes().count() > 0, "{e:?}");

    // The same file read as envelopes is fine: payloads are not parsed.
    let b = env.read(&file, &env.options(&[])).unwrap();
    assert_eq!(b.num_rows(), 3);
}
