// SPDX-License-Identifier: Apache-2.0
//! The conformance files of foxglove/mcap: every table of every file holds
//! exactly the records the MCAP project lists for it, whether the file is
//! read through its summary and chunk index or in one linear pass.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use serde_json::Value;

use super::Env;

/// The vendored files: plain, chunked, indexed, with and without a summary.
const FILES: &[&str] = &[
    "NoData",
    "NoData-st-sum",
    "OneAttachment",
    "OneAttachment-ax-pad-st-sum",
    "OneMessage",
    "OneMessage-ch-chx-mx-pad-rch-rsh-st-sum",
    "OneMetadata",
    "OneMetadata-mdx-pad-st-sum",
    "OneSchemalessMessage",
    "OneSchemalessMessage-ch-chx-mx-pad-rch-st-sum",
    "TenMessages",
    "TenMessages-ch",
    "TenMessages-ch-chx-mx-pad-rch-rsh-st-sum",
    "TenMessages-ch-mx-rch-rsh-st-sum",
];

type Map = Vec<(String, String)>;

/// A message row: topic, channel, sequence, log time, publish time, schema
/// name, payload.
type MessageRow = (String, i32, i64, i64, i64, Option<String>, Vec<u8>);

/// What the JSON beside a file lists.
#[derive(Debug, Default)]
struct Expected {
    /// id -> (topic, message encoding, schema id, metadata)
    channels: BTreeMap<i32, (String, String, i32, Map)>,
    /// id -> (name, encoding, data)
    schemas: BTreeMap<i32, (String, String, Vec<u8>)>,
    messages: Vec<MessageRow>,
    /// (name, media type, log time, create time, data)
    attachments: Vec<(String, String, i64, i64, Vec<u8>)>,
    metadata: Vec<(String, Map)>,
}

fn field<'a>(fields: &'a [Value], name: &str) -> &'a Value {
    fields
        .iter()
        .find(|f| f[0] == name)
        .map(|f| &f[1])
        .unwrap_or_else(|| panic!("no field {name}"))
}

fn text(v: &Value) -> String {
    v.as_str().unwrap().to_owned()
}

fn int(v: &Value) -> i64 {
    v.as_str().unwrap().parse().unwrap()
}

fn bytes(v: &Value) -> Vec<u8> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|b| b.as_str().unwrap().parse().unwrap())
        .collect()
}

fn map(v: &Value) -> Map {
    let mut m: Map = v
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), text(v)))
        .collect();
    m.sort();
    m
}

fn expected(name: &str) -> Expected {
    let raw = std::fs::read_to_string(format!("{}/{name}.json", super::FIXTURES)).unwrap();
    let json: Value = serde_json::from_str(&raw).unwrap();
    let mut e = Expected::default();
    let mut raw_messages = Vec::new();
    for r in json["records"].as_array().unwrap() {
        let f = r["fields"].as_array().unwrap().as_slice();
        match r["type"].as_str().unwrap() {
            "Schema" => {
                e.schemas.insert(
                    i32::try_from(int(field(f, "id"))).unwrap(),
                    (
                        text(field(f, "name")),
                        text(field(f, "encoding")),
                        bytes(field(f, "data")),
                    ),
                );
            }
            "Channel" => {
                e.channels.insert(
                    i32::try_from(int(field(f, "id"))).unwrap(),
                    (
                        text(field(f, "topic")),
                        text(field(f, "message_encoding")),
                        i32::try_from(int(field(f, "schema_id"))).unwrap(),
                        map(field(f, "metadata")),
                    ),
                );
            }
            "Message" => raw_messages.push((
                i32::try_from(int(field(f, "channel_id"))).unwrap(),
                int(field(f, "sequence")),
                int(field(f, "log_time")),
                int(field(f, "publish_time")),
                bytes(field(f, "data")),
            )),
            "Attachment" => e.attachments.push((
                text(field(f, "name")),
                text(field(f, "media_type")),
                int(field(f, "log_time")),
                int(field(f, "create_time")),
                bytes(field(f, "data")),
            )),
            "Metadata" => e
                .metadata
                .push((text(field(f, "name")), map(field(f, "metadata")))),
            _ => {}
        }
    }
    for (channel, sequence, log, publish, data) in raw_messages {
        let (topic, _, schema, _) = &e.channels[&channel];
        let schema_name = e.schemas.get(schema).map(|s| s.0.clone());
        e.messages.push((
            topic.clone(),
            channel,
            sequence,
            log,
            publish,
            schema_name,
            data,
        ));
    }
    e
}

fn strs(b: &RecordBatch, col: &str) -> Vec<Option<String>> {
    let a = b.column_by_name(col).unwrap().as_string::<i32>();
    (0..a.len())
        .map(|i| a.is_valid(i).then(|| a.value(i).to_owned()))
        .collect()
}

/// The values of a column that must hold no NULL.
fn valid<T>(col: &str, v: Vec<Option<T>>) -> Vec<T> {
    v.into_iter()
        .enumerate()
        .map(|(i, x)| x.unwrap_or_else(|| panic!("{col} is NULL at row {i}")))
        .collect()
}

fn i32s(b: &RecordBatch, col: &str) -> Vec<i32> {
    let a = b.column_by_name(col).unwrap().as_primitive::<Int32Type>();
    valid(col, a.iter().collect())
}

fn i64s(b: &RecordBatch, col: &str) -> Vec<i64> {
    let a = b.column_by_name(col).unwrap().as_primitive::<Int64Type>();
    valid(col, a.iter().collect())
}

fn bins(b: &RecordBatch, col: &str) -> Vec<Vec<u8>> {
    let a = b.column_by_name(col).unwrap().as_binary::<i32>();
    valid(col, a.iter().map(|v| v.map(<[u8]>::to_vec)).collect())
}

fn maps(b: &RecordBatch, col: &str) -> Vec<Map> {
    let a = b.column_by_name(col).unwrap().as_map();
    let rows = (0..a.len())
        .map(|i| {
            a.is_valid(i).then(|| {
                let e = a.value(i);
                let k = e.column(0).as_string::<i32>();
                let v = e.column(1).as_string::<i32>();
                let mut m: Map = (0..k.len())
                    .map(|j| (k.value(j).to_owned(), v.value(j).to_owned()))
                    .collect();
                m.sort();
                m
            })
        })
        .collect();
    valid(col, rows)
}

pub(super) fn message_rows(b: &RecordBatch) -> Vec<MessageRow> {
    let topic = strs(b, "topic");
    let channel = i32s(b, "channel_id");
    let seq = i64s(b, "sequence");
    let log = i64s(b, "log_time");
    let publish = i64s(b, "publish_time");
    let schema = strs(b, "schema_name");
    let payload = bins(b, "payload");
    (0..b.num_rows())
        .map(|i| {
            (
                topic[i].clone().unwrap(),
                channel[i],
                seq[i],
                log[i],
                publish[i],
                schema[i].clone(),
                payload[i].clone(),
            )
        })
        .collect()
}

#[test]
fn every_table_of_every_conformance_file_matches_its_records() {
    let env = Env::new();
    for name in FILES {
        let e = expected(name);
        let file = env.local(&format!("{name}.mcap"));
        let table = |t: &str| {
            env.read(&file, &env.options(&[("table", t)]))
                .unwrap_or_else(|err| panic!("{name} {t}: {err}"))
        };

        let m = table("messages");
        assert_eq!(message_rows(&m), e.messages, "{name} messages");
        let encodings = strs(&m, "message_encoding");
        for (i, row) in e.messages.iter().enumerate() {
            assert_eq!(encodings[i].as_deref(), Some(e.channels[&row.1].1.as_str()));
        }

        let c = table("channels");
        assert_eq!(c.num_rows(), e.channels.len(), "{name} channel rows");
        let ids = i32s(&c, "id");
        let got: BTreeMap<i32, (String, String, i32, Map)> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                (
                    *id,
                    (
                        strs(&c, "topic")[i].clone().unwrap(),
                        strs(&c, "message_encoding")[i].clone().unwrap(),
                        i32s(&c, "schema_id")[i],
                        maps(&c, "metadata")[i].clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(got, e.channels, "{name} channels");
        let counts = i64s(&c, "message_count");
        for (i, id) in ids.iter().enumerate() {
            let n = e.messages.iter().filter(|r| r.1 == *id).count() as i64;
            assert_eq!(counts[i], n, "{name} message_count of channel {id}");
        }

        let s = table("schemas");
        assert_eq!(s.num_rows(), e.schemas.len(), "{name} schema rows");
        let got: BTreeMap<i32, (String, String, Vec<u8>)> = i32s(&s, "id")
            .iter()
            .enumerate()
            .map(|(i, id)| {
                (
                    *id,
                    (
                        strs(&s, "name")[i].clone().unwrap(),
                        strs(&s, "encoding")[i].clone().unwrap(),
                        bins(&s, "data")[i].clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(got, e.schemas, "{name} schemas");

        let a = table("attachments");
        let got: Vec<_> = (0..a.num_rows())
            .map(|i| {
                (
                    strs(&a, "name")[i].clone().unwrap(),
                    strs(&a, "media_type")[i].clone().unwrap(),
                    i64s(&a, "log_time")[i],
                    i64s(&a, "create_time")[i],
                    bins(&a, "data")[i].clone(),
                )
            })
            .collect();
        assert_eq!(got, e.attachments, "{name} attachments");

        let md = table("metadata");
        let got: Vec<_> = (0..md.num_rows())
            .map(|i| {
                (
                    strs(&md, "name")[i].clone().unwrap(),
                    maps(&md, "metadata")[i].clone(),
                )
            })
            .collect();
        assert_eq!(got, e.metadata, "{name} metadata");
    }
}

#[test]
fn indexed_and_linear_reads_of_a_conformance_file_agree() {
    let env = Env::new();
    let o = env.options(&[]);
    let plain = env.read(&env.local("TenMessages.mcap"), &o).unwrap();
    let indexed_file = env.local("TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap");
    let indexed = env.read(&indexed_file, &o).unwrap();
    assert_eq!(message_rows(&plain), message_rows(&indexed));
    assert_eq!(plain.num_rows(), 10);
    // The indexed file plans one unit per chunk; the plain one, one pass.
    let req = crate::request::ScanRequest::all(env.schema(&o));
    assert_eq!(env.units(&indexed_file, &req, &o).units.len(), 1);
}
