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

/// `bytes`, an MCAP file, with its summary section cut: the data section,
/// a DataEnd record, an empty footer and the magic. It is read linearly.
fn without_summary(bytes: &[u8]) -> Vec<u8> {
    let summary_start = {
        let f = &bytes[bytes.len() - 37..];
        usize::try_from(u64::from_le_bytes(f[9..17].try_into().unwrap())).unwrap()
    };
    let mut bare = bytes[..summary_start].to_vec();
    bare.push(0x02);
    bare.extend_from_slice(&20u64.to_le_bytes());
    bare.extend_from_slice(&[0; 20]);
    bare.extend_from_slice(build::MAGIC);
    bare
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

/// The `Pose` message number `i` of `sample-protobuf.mcap`, as
/// `make-samples.py` writes it, in the JSON text [`messages`] gives: a
/// proto3 field without presence that holds its zero is not written, and
/// reads as NULL; the enum reads as its name.
fn pose(i: u32) -> String {
    let at = |v: f64| format!("{v:?}");
    let mut out = format!(
        r#"{{"frame_id":"base_{}","stamp_ns":{}"#,
        i % 3,
        T0 + i64::from(i) * 10_000_000
    );
    if i % 5 != 4 {
        let (x, y) = (f64::from(i) * 0.5, -f64::from(i) * 0.25);
        let mut fields = Vec::new();
        if x != 0.0 {
            fields.push(format!(r#""x":{}"#, at(x)));
        }
        if y != 0.0 {
            fields.push(format!(r#""y":{}"#, at(y)));
        }
        fields.push(r#""z":1.0"#.to_owned());
        out.push_str(&format!(r#","position":{{{}}}"#, fields.join(",")));
    }
    let covariance: Vec<String> = [f64::from(i), f64::from(i) / 2.0][..(i % 3) as usize]
        .iter()
        .map(|v| at(*v))
        .collect();
    out.push_str(&format!(r#","covariance":[{}]"#, covariance.join(",")));
    match i % 3 {
        1 => out.push_str(r#","mode":"MODE_AUTO""#),
        2 => out.push_str(r#","mode":"MODE_MANUAL""#),
        _ => {}
    }
    out.push('}');
    out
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
    // The same messages, every one of them, through a linear read of the
    // file with its summary cut.
    let bytes = std::fs::read(format!("{FIXTURES}/sample-protobuf.mcap")).unwrap();
    let bare = env.put("bare-protobuf.mcap", without_summary(&bytes));
    let o = env.options(&[("decode", "typed"), ("topics", "/pose")]);
    let linear = messages(&env.read(&bare, &o).unwrap());
    let pose: Vec<Option<String>> = (0..b.num_rows())
        .filter(|i| topics.value(*i) == "/pose")
        .map(|i| m[i].clone())
        .collect();
    assert_eq!(pose.len(), 50);
    assert_eq!(linear, pose);
    // Both reads, against the messages the samples' writer wrote: rows 0
    // to 49 on /pose, the rest on /pose_backup.
    let want: Vec<Option<String>> = (0..60).map(|i| Some(self::pose(i))).collect();
    assert_eq!(m, want);
    assert_eq!(linear, want[..50]);
    assert_eq!(
        linear[8].as_deref(),
        Some(
            r#"{"frame_id":"base_2","stamp_ns":1767225600080000000,"position":{"x":4.0,"y":-2.0,"z":1.0},"covariance":[8.0,4.0],"mode":"MODE_MANUAL"}"#
        )
    );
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
    // A missing field is NULL (and left out); an extra field is not read.
    assert_eq!(
        m[7].as_deref(),
        Some(
            r#"{"battery":89.5,"charging":false,"errors":[0],"wheel":{"left":0.7000000000000001,"right":1.4000000000000001}}"#
        )
    );
    assert_eq!(
        m[9].as_deref(),
        Some(
            r#"{"battery":86.5,"charging":false,"errors":[],"label":"run-9","wheel":{"left":0.9,"right":1.8}}"#
        )
    );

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
    super::is_class(&e, ErrorClass::KrishivInvalidFormatOptionValue);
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
    super::is_class(&e, ErrorClass::KrishivInvalidFormatOptionValue);
    // A topic no channel has: no rows, an empty message struct.
    let o = env.options(&[("decode", "typed"), ("topics", "/none")]);
    assert_eq!(env.read(&file, &o).unwrap().num_rows(), 0);

    // The robot file's channels are `raw`: not decoded.
    let robot = env.put("robot.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let o = env.options(&[("decode", "typed"), ("topics", "/cam")]);
    let e = env.read(&robot, &o).unwrap_err();
    super::is_class(&e, ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn a_typed_read_of_a_file_without_a_summary_lists_its_channels_first() {
    let env = Env::new();
    let bytes = std::fs::read(format!("{FIXTURES}/sample-json.mcap")).unwrap();
    let file = env.put("bare.mcap", without_summary(&bytes));
    let o = env.options(&[("decode", "typed")]);
    let b = env.read(&file, &o).unwrap();
    assert_eq!(b.num_rows(), 40);
    assert_eq!(
        messages(&b)[1].as_deref(),
        Some(
            r#"{"battery":98.5,"charging":false,"errors":[0],"label":"run-1","wheel":{"left":0.1,"right":0.2}}"#
        )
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
    let schemas: &[build::Sch<'_>] = &[(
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
    super::is_class(&e, ErrorClass::FailedReadFileNoHint);
    assert!(e.causes().count() > 0, "{e:?}");

    // The same file read as envelopes is fine: payloads are not parsed.
    let b = env.read(&file, &env.options(&[])).unwrap();
    let payloads = b.column_by_name("payload").unwrap().as_binary::<i32>();
    let want: Vec<Option<&[u8]>> = rows.iter().map(|r| Some(r.data.as_slice())).collect();
    assert_eq!(payloads.iter().collect::<Vec<_>>(), want);
}

#[test]
fn a_malformed_json_message_fails_without_naming_its_partial_row() {
    // The read fails naming the message's text: the reader's own `FAILFAST`
    // error would lex a malformed message again to print its partial row,
    // taking many times the message's size.
    let env = Env::new();
    let schema: &[u8] = br#"{"type":"object","properties":{"a":{"type":"integer"},"x":{"type":"array","items":{"type":"integer"}}}}"#;
    let o = env.options(&[("decode", "typed")]);
    let unclosed = format!(r#"{{"x":[{}"#, vec!["1"; 1000].join(","));
    for (n, payload) in [
        unclosed.as_bytes(),
        br#"[{"a":1}]"#,
        br#"{"a":"abc"}"#,
        br#"{"a":1,"x":[1,"b"]}"#,
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = json_file(&[br#"{"a":0}"#, payload], schema);
        let file = env.put(&format!("malformed-{n}.mcap"), bytes);
        let e = env.read(&file, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{n}: {e}"
        );
        // The cause names the message's text, not its partial row.
        let cause = e.causes().next().map(ToString::to_string);
        let head = String::from_utf8_lossy(&payload[..payload.len().min(20)]).into_owned();
        assert!(
            cause.as_ref().is_some_and(|c| c.contains(&head)),
            "{n}: {e:?}"
        );
    }
    // A message field named like the corrupt-record column still reads, and
    // a NULL or missing field is no malformed message.
    let bytes = json_file(&[br#"{"a":null}"#, br#"{"x":[]}"#], schema);
    let file = env.put("well-formed.mcap", bytes);
    assert_eq!(
        messages(&env.read(&file, &o).unwrap()),
        vec![Some(r#"{}"#.to_owned()), Some(r#"{"x":[]}"#.to_owned())]
    );
}

/// A file of JSON messages, one per payload, on one channel whose JSON
/// Schema is `schema`.
fn json_file(payloads: &[&[u8]], schema: &'static [u8]) -> Vec<u8> {
    let rows: Vec<build::Msg> = payloads
        .iter()
        .zip(0u32..)
        .map(|(p, i)| build::Msg::at(1, i, 10 + u64::from(i), p.to_vec()))
        .collect();
    let schemas: &[build::Sch<'_>] = &[(1, "A", "jsonschema", schema)];
    let channels: &[build::Chan] = &[(1, 1, "/a", "json", &[])];
    build::write(Layout::indexed("", 10), schemas, channels, &rows).bytes
}

#[test]
fn text_after_a_json_document_fails_the_read() {
    let env = Env::new();
    let schema: &[u8] = br#"{"type":"object","properties":{"a":{"type":"integer"}}}"#;
    let o = env.options(&[("decode", "typed")]);
    // Whitespace after the document, and brackets or quotes inside its
    // strings, are fine.
    let good = json_file(
        &[
            b"{\"a\":1}\n",
            br#" {"b":"}]'","a":2} "#,
            br#"{'c':"\"}",'a':3}"#,
        ],
        schema,
    );
    let file = env.put("good.mcap", good);
    assert_eq!(
        messages(&env.read(&file, &o).unwrap()),
        vec![
            Some(r#"{"a":1}"#.to_owned()),
            Some(r#"{"a":2}"#.to_owned()),
            Some(r#"{"a":3}"#.to_owned()),
        ]
    );
    for (n, tail) in [
        &b"{\"a\":1} trailing"[..],
        b"{\"a\":1}{\"a\":2}",
        b"{\"a\":1}]",
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = json_file(&[br#"{"a":0}"#, tail], schema);
        let file = env.put(&format!("tail-{n}.mcap"), bytes);
        let e = env.read(&file, &o).unwrap_err();
        super::is_class(&e, ErrorClass::FailedReadFileNoHint);
    }
}

#[test]
fn an_empty_json_payload_fails_the_read() {
    let env = Env::new();
    let schema: &[u8] = br#"{"type":"object","properties":{"a":{"type":"integer"}}}"#;
    let o = env.options(&[("decode", "typed")]);
    // An empty object is a document; empty text or whitespace is none (the
    // JSON kernel would read it as NULL), so it fails the read.
    let file = env.put("empty-object.mcap", json_file(&[b"{}", b" {} "], schema));
    assert_eq!(
        messages(&env.read(&file, &o).unwrap()),
        vec![Some(r#"{}"#.to_owned()), Some(r#"{}"#.to_owned())]
    );
    for (n, payload) in [&b""[..], b" ", b"\n\t "].into_iter().enumerate() {
        let bytes = json_file(&[br#"{"a":0}"#, payload], schema);
        let file = env.put(&format!("empty-{n}.mcap"), bytes);
        let e = env.read(&file, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{n}: {e}"
        );
    }
}

#[test]
fn a_wide_typed_message_makes_smaller_batches() {
    let env = Env::new();
    // 4096 BIGINT fields: each row of the message column takes about 36 KiB
    // (a value and a validity byte per field, and a corrupt-record cell)
    // though its payload is two bytes, so a batch closes at 910 rows (32 MiB
    // of output), not 8192.
    let fields: Vec<String> = (0..4096).map(|i| format!("f{i} BIGINT")).collect();
    let fields = fields.join(", ");
    let o = env.options(&[("decode", "typed"), ("messageSchema", fields.as_str())]);
    let payloads: Vec<&[u8]> = vec![b"{}"; 3000];
    let file = env.put("wide.mcap", json_file(&payloads, b"{}"));
    let schema = env.try_schema_of(std::slice::from_ref(&file), &o).unwrap();
    let batches = env
        .scan(&file, &crate::request::ScanRequest::all(schema), &o)
        .unwrap();
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [910, 910, 910, 270]);
}

#[test]
fn json_decimals_read_on_their_own_carriers() {
    use arrow_array::types::{Decimal64Type, Decimal128Type};
    use arrow_schema::DataType;

    let env = Env::new();
    // DECIMAL(10,2) and the nested DECIMAL(5,1) are on Decimal64, the
    // DECIMAL(20,3) on Decimal128: each reads to its own carrier.
    let bytes = json_file(
        &[
            br#"{"amount":12.34,"inner":{"d":-1.5},"xs":[1.25,null,-0.5],"big":12345678901234567.891}"#,
            br#"{"amount":null,"inner":null,"xs":null,"big":null}"#,
        ],
        b"{}",
    );
    let file = env.put("decimals.mcap", bytes);
    let o = env.options(&[
        ("decode", "typed"),
        (
            "messageSchema",
            "amount DECIMAL(10,2), inner STRUCT<d: DECIMAL(5,1)>, xs ARRAY<DECIMAL(4,2)>, big DECIMAL(20,3)",
        ),
    ]);
    let batch = env.read(&file, &o).unwrap();
    let m = batch.column_by_name("message").unwrap().as_struct();
    let amount = m.column_by_name("amount").unwrap();
    assert_eq!(amount.data_type(), &DataType::Decimal64(10, 2));
    assert_eq!((m.len(), m.null_count()), (2, 0));
    let amount = amount.as_primitive::<Decimal64Type>();
    assert_eq!(amount.iter().collect::<Vec<_>>(), [Some(1234), None]);
    let inner = m.column_by_name("inner").unwrap().as_struct();
    assert!(inner.is_valid(0) && inner.is_null(1));
    let d = inner.column(0);
    assert_eq!(d.data_type(), &DataType::Decimal64(5, 1));
    let d = d.as_primitive::<Decimal64Type>();
    assert_eq!(d.iter().next(), Some(Some(-15)));
    let xs = m.column_by_name("xs").unwrap().as_list::<i32>();
    assert!(xs.is_valid(0) && xs.is_null(1));
    let x = xs.value(0);
    assert_eq!(x.data_type(), &DataType::Decimal64(4, 2));
    let x = x.as_primitive::<Decimal64Type>();
    assert_eq!(x.iter().collect::<Vec<_>>(), [Some(125), None, Some(-50)]);
    let big = m.column_by_name("big").unwrap();
    assert_eq!(big.data_type(), &DataType::Decimal128(20, 3));
    let big = big.as_primitive::<Decimal128Type>();
    assert_eq!(
        big.iter().collect::<Vec<_>>(),
        [Some(12_345_678_901_234_567_891), None]
    );
}

#[test]
fn a_message_field_named_corrupt_record_reads_its_value() {
    let env = Env::new();
    let bytes = json_file(
        &[br#"{"_corrupt_record":"sensor","a":1}"#],
        br#"{"type":"object","properties":{"a":{"type":"integer"}}}"#,
    );
    let file = env.put("corrupt-name.mcap", bytes);
    let o = env.options(&[
        ("decode", "typed"),
        ("messageSchema", "_corrupt_record STRING, a BIGINT"),
    ]);
    assert_eq!(
        messages(&env.read(&file, &o).unwrap()),
        vec![Some(r#"{"_corrupt_record":"sensor","a":1}"#.to_owned())]
    );
}

/// A protobuf field: its tag, then a varint value or length-delimited bytes.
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

#[test]
fn a_protobuf_schema_may_name_a_nested_message() {
    // package t; message Outer { message Inner { int32 x = 1; } }
    let mut x = Vec::new();
    bytes_field(&mut x, 1, b"x");
    int_field(&mut x, 3, 1);
    int_field(&mut x, 4, 1);
    int_field(&mut x, 5, 5);
    let mut inner = Vec::new();
    bytes_field(&mut inner, 1, b"Inner");
    bytes_field(&mut inner, 2, &x);
    let mut outer = Vec::new();
    bytes_field(&mut outer, 1, b"Outer");
    bytes_field(&mut outer, 3, &inner);
    let mut file = Vec::new();
    bytes_field(&mut file, 1, b"t.proto");
    bytes_field(&mut file, 2, b"t");
    bytes_field(&mut file, 4, &outer);
    bytes_field(&mut file, 12, b"proto3");
    let mut set = Vec::new();
    bytes_field(&mut set, 1, &file);
    let set: &'static [u8] = Box::leak(set.into_boxed_slice());

    let env = Env::new();
    let rows: Vec<build::Msg> = (0..2u32)
        .map(|i| build::Msg::at(1, i, 10 + u64::from(i), vec![0x08, 5 + i.to_le_bytes()[0]]))
        .collect();
    let schemas: &[build::Sch<'_>] = &[(1, "t.Outer.Inner", "protobuf", set)];
    let channels: &[build::Chan] = &[(1, 1, "/inner", "protobuf", &[])];
    let file = env.put(
        "nested.mcap",
        build::write(Layout::indexed("zstd", 10), schemas, channels, &rows).bytes,
    );
    let b = env
        .read(&file, &env.options(&[("decode", "typed")]))
        .unwrap();
    assert_eq!(
        messages(&b),
        vec![Some(r#"{"x":5}"#.to_owned()), Some(r#"{"x":6}"#.to_owned())]
    );
    // A schema names its message by its full name: a short name matches
    // nothing, nested or not.
    for short in ["Inner", "Outer.Inner"] {
        let schemas: &[build::Sch<'_>] = &[(1, short, "protobuf", set)];
        let file = env.put(
            &format!("{short}.mcap"),
            build::write(Layout::indexed("zstd", 10), schemas, channels, &rows).bytes,
        );
        let e = env
            .read(&file, &env.options(&[("decode", "typed")]))
            .unwrap_err();
        assert_eq!(e.error_class().name(), "PROTOBUF_MESSAGE_NOT_FOUND", "{e}");
    }
}

#[test]
fn a_json_channel_without_a_schema_needs_message_schema() {
    let env = Env::new();
    let rows: Vec<build::Msg> = (0..2u32)
        .map(|i| {
            build::Msg::at(
                1,
                i,
                10 + u64::from(i),
                br#"{"t":"2026-01-01 00:00:00","n":1}"#.to_vec(),
            )
        })
        .collect();
    let channels: &[build::Chan] = &[(1, 0, "/free", "json", &[])];
    let file = env.put(
        "free.mcap",
        build::write(Layout::indexed("", 10), &[], channels, &rows).bytes,
    );
    let e = env
        .read(&file, &env.options(&[("decode", "typed")]))
        .unwrap_err();
    super::is_class(&e, ErrorClass::KrishivInvalidFormatOptionValue);
    assert!(e.to_string().contains("messageSchema"), "{e}");

    // With messageSchema it reads, timestamps without an offset in the
    // read's timeZone.
    let at = |zone: &str| {
        let o = env.options(&[
            ("decode", "typed"),
            ("messageSchema", "t TIMESTAMP, n INT"),
            ("timeZone", zone),
        ]);
        let b = env.read(&file, &o).unwrap();
        let m = b.column_by_name("message").unwrap().as_struct();
        let t = m
            .column_by_name("t")
            .unwrap()
            .as_primitive::<arrow_array::types::TimestampMicrosecondType>();
        t.iter().collect::<Vec<_>>()
    };
    // 2026-01-01 00:00:00 in each zone, in microseconds since the epoch, in
    // both rows.
    let utc = 1_767_225_600_000_000;
    assert_eq!(at("UTC"), [Some(utc), Some(utc)]);
    let plus5 = utc - 5 * 3_600 * 1_000_000;
    assert_eq!(at("+05:00"), [Some(plus5), Some(plus5)]);
}

/// A file of one JSON message `{"t":"10:00:00"}`, and the options reading it as a UTC timestamp.
fn clock(env: &Env) -> (Vec<u8>, crate::options::FormatOptions) {
    let rows = vec![build::Msg::at(1, 0, 10, br#"{"t":"10:00:00"}"#.to_vec())];
    let channels: &[build::Chan] = &[(1, 0, "/clock", "json", &[])];
    let bytes = build::write(Layout::indexed("", 10), &[], channels, &rows).bytes;
    let o = env.options(&[
        ("decode", "typed"),
        ("messageSchema", "t TIMESTAMP"),
        ("timeZone", "UTC"),
    ]);
    (bytes, o)
}

#[test]
fn a_typed_json_time_without_a_date_takes_the_date_of_the_read() {
    const DAY: i64 = 86_400_000_000;
    let env = Env::new();
    let (bytes, o) = clock(&env);
    let file = env.put("clock.mcap", bytes);
    let now = || {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros(),
        )
        .unwrap()
    };
    let before = now().div_euclid(DAY);
    let b = env.read(&file, &o).unwrap();
    let after = now().div_euclid(DAY);
    let col = b
        .column_by_name("message")
        .unwrap()
        .as_struct()
        .column_by_name("t")
        .unwrap()
        .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
        .clone();
    assert!(col.is_valid(0), "the time read as NULL");
    let t = col.value(0);
    // 10:00 UTC on the day of the read (Spark's current date), not on
    // 1970-01-01. The read takes its day from the system clock, sampled
    // here on each side of it; the exact value for a fixed start is checked
    // in `two_reads_over_one_metadata_take_their_own_dates`, which sets the
    // decoder's start itself.
    let ten = 10 * 3_600_000_000;
    assert!(
        t == before * DAY + ten || t == after * DAY + ten,
        "{t} is not 10:00 on day {before} or {after}"
    );
}

#[test]
fn a_typed_read_of_several_files_takes_its_type_from_one_with_a_selected_channel() {
    use std::sync::Arc;

    use crate::request::ScanRequest;

    let env = Env::new();
    // The robot file has no /diag channel; the protobuf sample's /diag
    // channel is JSON, `{"level": n}`.
    let robot = env.put("robot.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let diag = sample(&env, "sample-protobuf.mcap");
    let o = env.options(&[("decode", "typed"), ("topics", "/diag")]);
    let alone = env.try_schema_of(std::slice::from_ref(&diag), &o).unwrap();
    let level = alone
        .field_with_name("message")
        .unwrap()
        .data_type()
        .clone();
    assert_ne!(
        level,
        arrow_schema::DataType::Struct(Vec::<arrow_schema::Field>::new().into())
    );
    // Either order: the file without the channel does not type the table.
    for files in [[robot.clone(), diag.clone()], [diag.clone(), robot.clone()]] {
        let schema = env.try_schema_of(&files, &o).unwrap();
        assert_eq!(schema, alone);
        let req = ScanRequest::all(Arc::clone(&schema));
        let rows = |b: &[RecordBatch]| b.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_eq!(rows(&env.scan(&robot, &req, &o).unwrap()), 0);
        let batches = env.scan(&diag, &req, &o).unwrap();
        assert_eq!(rows(&batches), 6);
        let m: Vec<_> = batches.iter().flat_map(messages).collect();
        // The sample's /diag messages are `{"level": n}` for n in 0..6.
        let want: Vec<_> = (0..6)
            .map(|n| Some(format!(r#"{{"level":{n}}}"#)))
            .collect();
        assert_eq!(m, want);
    }
    // With no file holding a selected channel, the message is an empty struct.
    let none = env.try_schema_of(std::slice::from_ref(&robot), &o).unwrap();
    assert_eq!(
        none.field_with_name("message").unwrap().data_type(),
        &arrow_schema::DataType::Struct(Vec::<arrow_schema::Field>::new().into())
    );
    // A file whose messages have another type than the table's follows the
    // engine's schema evolution, as Spark's file sources do: here no field
    // of the table's struct is in the file's, so each message is a struct
    // of NULLs.
    let json = sample(&env, "sample-json.mcap");
    let other = env
        .try_schema_of(
            std::slice::from_ref(&json),
            &env.options(&[("decode", "typed")]),
        )
        .unwrap();
    let batches = env.scan(&diag, &ScanRequest::all(other), &o).unwrap();
    let m: Vec<_> = batches.iter().flat_map(messages).collect();
    assert_eq!(m, vec![Some("{}".to_owned()); 6]);
}

#[test]
fn typed_inference_skips_a_corrupt_file_under_ignore_corrupt_files() {
    let env = Env::new();
    let bad = env.put(
        "bad.mcap",
        b"not an mcap file, but long enough to look".to_vec(),
    );
    let json = sample(&env, "sample-json.mcap");
    let files = [bad.clone(), json.clone()];
    let o = env.options(&[("decode", "typed")]);
    let e = env.try_schema_of(&files, &o).unwrap_err();
    super::is_class(
        &e,
        krishiv_common::error::ErrorClass::FailedReadFileCannotReadFileFooter,
    );
    let o = env.options(&[("decode", "typed"), ("ignoreCorruptFiles", "true")]);
    let alone = env
        .try_schema_of(
            std::slice::from_ref(&json),
            &env.options(&[("decode", "typed")]),
        )
        .unwrap();
    assert_eq!(env.try_schema_of(&files, &o).unwrap(), alone);
    // With no readable file left, the corrupt file's error stands.
    let e = env
        .try_schema_of(std::slice::from_ref(&bad), &o)
        .unwrap_err();
    super::is_class(
        &e,
        krishiv_common::error::ErrorClass::FailedReadFileCannotReadFileFooter,
    );
}

#[test]
fn typed_inference_skips_a_missing_file_under_ignore_missing_files() {
    use krishiv_common::error::ErrorClass;

    let env = Env::new();
    let json = sample(&env, "sample-json.mcap");
    // A file listed, then deleted before inference reads it.
    let gone = env.put("gone.mcap", vec![0; 4096]);
    env.rt
        .block_on(object_store::ObjectStoreExt::delete(
            env.store.as_ref(),
            &object_store::path::Path::from("gone.mcap"),
        ))
        .unwrap();
    let files = [gone.clone(), json.clone()];
    let o = env.options(&[("decode", "typed")]);
    let e = env.try_schema_of(&files, &o).unwrap_err();
    super::is_class(&e, ErrorClass::FailedReadFileFileNotExist);
    // Corrupt files only: a missing one still fails.
    let o = env.options(&[("decode", "typed"), ("ignoreCorruptFiles", "true")]);
    let e = env.try_schema_of(&files, &o).unwrap_err();
    super::is_class(&e, ErrorClass::FailedReadFileFileNotExist);
    let o = env.options(&[("decode", "typed"), ("ignoreMissingFiles", "true")]);
    let alone = env
        .try_schema_of(
            std::slice::from_ref(&json),
            &env.options(&[("decode", "typed")]),
        )
        .unwrap();
    assert_eq!(env.try_schema_of(&files, &o).unwrap(), alone);
    // With no file left, the missing file's error stands.
    let e = env
        .try_schema_of(std::slice::from_ref(&gone), &o)
        .unwrap_err();
    super::is_class(&e, ErrorClass::FailedReadFileFileNotExist);
}

#[test]
fn the_typed_decoder_counts_in_the_metadata_size() {
    let env = Env::new();
    let file = sample(&env, "sample-protobuf.mcap");
    let size = |kv: &[(&str, &str)]| {
        let o = env.options(kv);
        env.rt.block_on(async {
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
            m.heap_size()
        })
    };
    let topics = ("topics", "/pose,/pose_backup");
    let envelope = size(&[topics]);
    let typed = size(&[topics, ("decode", "typed")]);
    // The oracle, from the fixture: the encoded descriptor set of the
    // channels' one schema, and the nodes of the `message` column's type.
    let schemas = env
        .read(&file, &env.options(&[("table", "schemas")]))
        .unwrap();
    let names = schemas.column_by_name("name").unwrap().as_string::<i32>();
    let data = schemas.column_by_name("data").unwrap().as_binary::<i32>();
    let set: Vec<usize> = (0..schemas.num_rows())
        .filter(|&i| names.value(i).ends_with("Pose"))
        .map(|i| data.value(i).len())
        .collect();
    assert_eq!(set.len(), 1, "{set:?}");
    let message = env
        .read(&file, &env.options(&[topics, ("decode", "typed")]))
        .unwrap()
        .column_by_name("message")
        .unwrap()
        .data_type()
        .clone();
    fn nodes(t: &arrow_schema::DataType) -> usize {
        use arrow_schema::DataType as T;
        1 + match t {
            T::Struct(fs) => fs.iter().map(|f| nodes(f.data_type())).sum(),
            T::List(f) | T::LargeList(f) | T::Map(f, _) | T::FixedSizeList(f, _) => {
                nodes(f.data_type())
            }
            _ => 0,
        }
    }
    fn name_bytes(t: &arrow_schema::DataType) -> usize {
        use arrow_schema::DataType as T;
        let field = |f: &arrow_schema::Field| f.name().len() + name_bytes(f.data_type());
        match t {
            T::Struct(fs) => fs.iter().map(|f| field(f)).sum(),
            T::List(f) | T::LargeList(f) | T::Map(f, _) | T::FixedSizeList(f, _) => field(f),
            _ => 0,
        }
    }
    // The parsed descriptor set (64 times the encoded set, which the
    // decoder keeps whole), 256 bytes per node of the message type, and
    // its field names twice. The
    // schema has as many fields as the envelope's (`message` in place of
    // `payload`).
    assert_eq!(
        typed - envelope,
        64 * set[0] + 256 * nodes(&message) + 2 * name_bytes(&message),
        "{typed} vs {envelope}"
    );
}

#[test]
fn two_reads_over_one_metadata_take_their_own_dates() {
    use std::sync::Arc;

    use crate::format::{Decoder, FileFormat, Step};
    use crate::io::ByteRange;
    use crate::mcap::decode::McapDecoder;
    use crate::mcap::meta::McapMetadata;
    use crate::request::ScanRequest;

    const DAY: i64 = 86_400_000_000;
    let env = Env::new();
    let (bytes, o) = clock(&env);
    let file = env.put("clock-twice.mcap", bytes.clone());
    let req = ScanRequest::all(env.try_schema_of(std::slice::from_ref(&file), &o).unwrap());
    // One metadata, as the cache keeps it, read by two decoders that
    // started on different days.
    let m = env
        .rt
        .block_on(env.io.read_metadata(
            &crate::McapFormat,
            &file,
            crate::MetadataNeeds::default(),
            &o,
        ))
        .unwrap();
    let units = crate::McapFormat
        .plan_units(m.as_ref(), &ByteRange::whole(file.size), &req)
        .unwrap();
    let any: Arc<dyn std::any::Any + Send + Sync> = m;
    let meta = any.downcast::<McapMetadata>().unwrap();
    let t_at = |start: i64| {
        let mut d = McapDecoder::new(&meta, &units, &req).unwrap();
        d.set_read("UTC", start);
        loop {
            match d.step().unwrap() {
                Step::NeedData(ranges) => {
                    let data = ranges
                        .into_iter()
                        .map(|r| {
                            let at = |o: u64| usize::try_from(o).unwrap();
                            let b = bytes::Bytes::copy_from_slice(&bytes[at(r.start)..at(r.end)]);
                            (r, b)
                        })
                        .collect();
                    d.push(data).unwrap();
                }
                Step::Batch(b) => {
                    return b
                        .column_by_name("message")
                        .unwrap()
                        .as_struct()
                        .column_by_name("t")
                        .unwrap()
                        .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                        .iter()
                        .collect::<Vec<_>>();
                }
                Step::Done => panic!("no rows"),
            }
        }
    };
    let ten = 10 * 3_600_000_000;
    let first = 20_000 * DAY + 3_600_000_000;
    let second = 20_001 * DAY + 23 * 3_600_000_000;
    assert_eq!(t_at(first), [Some(20_000 * DAY + ten)]);
    assert_eq!(t_at(second), [Some(20_001 * DAY + ten)]);
}

#[test]
fn a_typed_read_with_include_schema_puts_message_after_the_schema_columns() {
    let env = Env::new();
    let file = sample(&env, "sample-protobuf.mcap");
    let o = env.options(&[
        ("decode", "typed"),
        ("topics", "/pose"),
        ("includeSchema", "true"),
    ]);
    let b = env.read(&file, &o).unwrap();
    let names: Vec<String> = b
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        names[names.len() - 4..],
        ["schema_name", "schema_encoding", "schema_data", "message"]
    );
    assert!(b.column_by_name("payload").is_none());
    let m = messages(&b);
    let want: Vec<Option<String>> = (0..50).map(|i| Some(pose(i))).collect();
    assert_eq!(m, want);
    let encoding = b
        .column_by_name("schema_encoding")
        .unwrap()
        .as_string::<i32>();
    assert_eq!(encoding.value(0), "protobuf");
    assert!(
        !b.column_by_name("schema_data")
            .unwrap()
            .as_binary::<i32>()
            .value(0)
            .is_empty()
    );
}
