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
    // A summary that repeats channels but not their schemas.
    "OneMessage-ch-chx-mx-pad-rch-st",
    "OneMetadata",
    "OneMetadata-mdx-pad-st-sum",
    "OneSchemalessMessage",
    "OneSchemalessMessage-ch-chx-mx-pad-rch-st-sum",
    "TenMessages",
    "TenMessages-ch",
    "TenMessages-ch-chx-mx-pad-rch-rsh-st-sum",
    // Chunk indexes and statistics, but no channels in the summary.
    "TenMessages-ch-chx-mx-pad-st-sum",
    "TenMessages-ch-mx-rch-rsh-st-sum",
];

pub(super) type Map = Vec<(String, String)>;

/// A message row: topic, channel, sequence, log time, publish time, schema
/// name, payload.
pub(super) type MessageRow = (String, i32, i64, i64, i64, Option<String>, Vec<u8>);

/// What the JSON beside a file lists.
#[derive(Debug, Default)]
pub(super) struct Expected {
    /// id -> (topic, message encoding, schema id, metadata)
    pub(super) channels: BTreeMap<i32, (String, String, i32, Map)>,
    /// id -> (name, encoding, data)
    pub(super) schemas: BTreeMap<i32, (String, String, Vec<u8>)>,
    pub(super) messages: Vec<MessageRow>,
    /// (name, media type, log time, create time, data)
    pub(super) attachments: Vec<(String, String, i64, i64, Vec<u8>)>,
    pub(super) metadata: Vec<(String, Map)>,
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
    expected_at(&format!("{}/{name}.json", super::FIXTURES))
}

/// What the JSON at `path` lists.
fn expected_at(path: &str) -> Expected {
    let raw = std::fs::read_to_string(path).unwrap();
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

pub(super) fn strs(b: &RecordBatch, col: &str) -> Vec<Option<String>> {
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

pub(super) fn bins(b: &RecordBatch, col: &str) -> Vec<Vec<u8>> {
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
                // Keys and values are never null: a string the fixture has
                // must not read as null.
                assert_eq!(k.null_count(), 0, "{col}: a null map key");
                assert_eq!(v.null_count(), 0, "{col}: a null map value");
                let mut m: Map = k
                    .iter()
                    .zip(v.iter())
                    .map(|(k, v)| {
                        (
                            k.unwrap_or_default().to_owned(),
                            v.unwrap_or_default().to_owned(),
                        )
                    })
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
        check(&env, name, &file, &e);
    }
}

/// Every table of `file` holds exactly what `e` lists, and a topic filter
/// returns exactly that topic's messages.
pub(super) fn check(env: &Env, name: &str, file: &crate::io::FileRef, e: &Expected) {
    let file = file.clone();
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
    // Each channel's schema by name, NULL for a channel without one.
    let names = strs(&c, "schema_name");
    for (i, id) in ids.iter().enumerate() {
        let schema = e.channels[id].2;
        let want = (schema != 0).then(|| e.schemas[&schema].0.clone());
        assert_eq!(names[i], want, "{name} schema_name of channel {id}");
    }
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

    // Each topic alone, through the `topics` option. A topic whose name
    // holds a comma, or the empty name, cannot be listed there (the option
    // splits on commas and names no empty topic): the read of every topic
    // above covers its rows.
    let topics: std::collections::BTreeSet<&String> = e
        .channels
        .values()
        .map(|c| &c.0)
        .filter(|t| !t.is_empty() && !t.contains(','))
        .collect();
    for t in topics {
        let m = env
            .read(&file, &env.options(&[("topics", t)]))
            .unwrap_or_else(|err| panic!("{name} topics={t}: {err}"));
        let want: Vec<MessageRow> = e.messages.iter().filter(|r| r.0 == *t).cloned().collect();
        assert_eq!(message_rows(&m), want, "{name} topics={t}");
        let encodings = strs(&m, "message_encoding");
        for (i, row) in want.iter().enumerate() {
            assert_eq!(
                encodings[i].as_deref(),
                Some(e.channels[&row.1].1.as_str()),
                "{name} topics={t} message_encoding of row {i}"
            );
        }
    }
}

/// Every file of the upstream conformance suite, from a checkout of
/// foxglove/mcap named by `MCAP_CONFORMANCE_DIR`
/// (`tests/conformance/data`).
#[test]
#[ignore = "reads the upstream conformance suite from MCAP_CONFORMANCE_DIR"]
fn every_upstream_conformance_file_matches_its_records() {
    let dir = std::env::var("MCAP_CONFORMANCE_DIR").expect("MCAP_CONFORMANCE_DIR");
    let mut files = Vec::new();
    let mut dirs = vec![std::path::PathBuf::from(&dir)];
    while let Some(d) = dirs.pop() {
        for entry in std::fs::read_dir(d).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                dirs.push(p);
            } else if p.extension().is_some_and(|x| x == "mcap") {
                files.push(p);
            }
        }
    }
    files.sort();
    assert!(!files.is_empty(), "no .mcap files under {dir}");
    let env = Env::new();
    let mut failed = Vec::new();
    for path in &files {
        let name = path.file_stem().unwrap().to_string_lossy().into_owned();
        let e = expected_at(&path.with_extension("json").to_string_lossy());
        let file = env.put(
            &format!("upstream/{name}.mcap"),
            std::fs::read(path).unwrap(),
        );
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            check(&env, &name, &file, &e);
        }));
        if let Err(p) = run {
            let why = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default();
            failed.push(format!("{name}: {}", why.lines().next().unwrap_or("")));
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {} files failed:\n{}",
        failed.len(),
        files.len(),
        failed.join("\n")
    );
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
    // The fixture's message index records are padded, so their lengths do
    // not count its messages, but their entries do: it is read through its
    // chunk index, a unit per chunk. The plain file is read in one pass.
    let req = crate::request::ScanRequest::all(env.schema(&o));
    let units = env.units(&indexed_file, &req, &o).units;
    let got: Vec<_> = units.iter().map(|u| (u.bytes.clone(), u.rows)).collect();
    assert_eq!(got, vec![(28..498, 10)]);
    let plain_file = env.local("TenMessages.mcap");
    let units = env.units(&plain_file, &req, &o).units;
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].bytes, 0..plain_file.size);
    // A file whose message indexes count every message plans one unit per
    // chunk, spanning exactly the chunk record.
    let w = super::build::robot(super::build::Layout::indexed("zstd", 10));
    let file = env.put("robot.mcap", w.bytes.clone());
    let indexed = env.read(&file, &o).unwrap();
    assert_eq!(indexed.num_rows(), 40);
    let got: Vec<_> = env
        .units(&file, &req, &o)
        .units
        .iter()
        .map(|u| u.bytes.clone())
        .collect();
    let want: Vec<_> = w
        .chunks
        .iter()
        .map(|(start, end)| *start as u64..*end as u64)
        .collect();
    assert_eq!(got, want);
}
