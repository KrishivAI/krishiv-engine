// SPDX-License-Identifier: Apache-2.0
//! Chunk codecs, splits, topic and time pushdown, predicate pruning on the
//! chunk index, and `count(*)` from the statistics.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;

use super::build::{self, Layout, robot, robot_messages};
use super::conformance::message_rows;
use super::{Env, rows};
use crate::io::ByteRange;
use crate::request::{CmpOp, ColumnPath, PushdownExpr, ScalarValue, ScanRequest};

/// A message row: topic, channel, sequence, log and publish time, schema
/// name and payload.
type Row = (String, i32, i64, i64, i64, Option<String>, Vec<u8>);

/// The robot file's messages as rows, keeping those `keep` accepts.
fn want(keep: impl Fn(&build::Msg) -> bool) -> Vec<Row> {
    robot_messages()
        .into_iter()
        .filter(|m| keep(m))
        .map(|m| {
            let (_, schema, topic, _, _) = build::ROBOT_CHANNELS
                .iter()
                .find(|c| c.0 == m.channel)
                .copied()
                .unwrap();
            let schema_name = build::ROBOT_SCHEMAS
                .iter()
                .find(|s| s.0 == schema)
                .map(|s| s.1.to_owned());
            (
                topic.to_owned(),
                i32::from(m.channel),
                i64::from(m.sequence),
                m.log_time as i64,
                m.publish_time as i64,
                schema_name,
                m.data,
            )
        })
        .collect()
}

fn layouts() -> Vec<(String, Layout)> {
    let mut out = Vec::new();
    for codec in ["", "zstd", "lz4"] {
        out.push((format!("indexed {codec:?}"), Layout::indexed(codec, 10)));
        out.push((format!("no summary {codec:?}"), Layout::bare(codec, 10)));
        out.push((
            format!("no message index {codec:?}"),
            Layout {
                message_index: false,
                ..Layout::indexed(codec, 10)
            },
        ));
        out.push((
            format!("summary without chunk index {codec:?}"),
            Layout {
                chunk_index: false,
                ..Layout::indexed(codec, 10)
            },
        ));
    }
    out.push((
        "unchunked with summary".to_owned(),
        Layout {
            per_chunk: 0,
            ..Layout::indexed("", 0)
        },
    ));
    out
}

#[test]
fn every_codec_and_layout_reads_the_same_messages() {
    let env = Env::new();
    let o = env.options(&[]);
    for (name, layout) in layouts() {
        let file = env.put(&format!("{name}.mcap"), robot(layout).bytes);
        let got = env
            .read(&file, &o)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(message_rows(&got), want(|_| true), "{name}");
    }
}

#[test]
fn splits_read_every_message_once() {
    let env = Env::new();
    let o = env.options(&[]);
    let schema = env.schema(&o);
    for (name, layout) in layouts() {
        let file = env.put(&format!("{name}.mcap"), robot(layout).bytes);
        for parts in [2u64, 3, 7] {
            let step = file.size.div_ceil(parts);
            let mut got = Vec::new();
            for p in 0..parts {
                let start = (p * step).min(file.size);
                let end = ((p + 1) * step).min(file.size);
                let split = ByteRange::new(start, end);
                let batches = env
                    .scan_split(&file, &ScanRequest::all(Arc::clone(&schema)), &o, split)
                    .unwrap();
                for b in batches {
                    got.extend(message_rows(&b));
                }
            }
            got.sort_by_key(|r| r.2);
            let seqs: Vec<i64> = got.iter().map(|r| r.2).collect();
            assert_eq!(
                seqs,
                (0..40).collect::<Vec<i64>>(),
                "{name} in {parts} splits"
            );
            assert_eq!(got, want(|_| true), "{name} in {parts} splits");
        }
    }
}

#[test]
fn a_topic_filter_prunes_chunks_and_rows() {
    let env = Env::new();
    for (name, layout) in layouts() {
        let file = env.put(&format!("{name}.mcap"), robot(layout).bytes);
        for (topics, channels) in [
            ("/cam", vec![3]),
            ("/gps", vec![2]),
            (" /gps , /cam ", vec![2, 3]),
            ("/imu", vec![1]),
            ("/nowhere", vec![]),
        ] {
            let o = env.options(&[("topics", topics)]);
            let got = env.read(&file, &o).unwrap();
            assert_eq!(
                message_rows(&got),
                want(|m| channels.contains(&m.channel)),
                "{name} {topics}"
            );
            if layout.per_chunk > 0 && layout.chunk_index && layout.message_index {
                let req = ScanRequest::all(env.schema(&o));
                let plan = env.units(&file, &req, &o);
                let chunks_with: usize = (0..4)
                    .filter(|c| {
                        robot_messages()[c * 10..c * 10 + 10]
                            .iter()
                            .any(|m| channels.contains(&m.channel))
                    })
                    .count();
                assert_eq!(plan.units.len(), chunks_with, "{name} {topics} units");
                assert_eq!(plan.pruned_by_statistics, 4 - chunks_with);
            }
        }
    }
}

#[test]
fn a_time_range_prunes_chunks_by_their_index() {
    let env = Env::new();
    for (name, layout) in layouts() {
        let file = env.put(&format!("{name}.mcap"), robot(layout).bytes);
        for (start, end, lo, hi) in [
            ("1200", "1300", 1200, 1300),
            (
                "1970-01-01T00:00:00.0000012Z",
                "1970-01-01 00:00:00.0000013",
                1200,
                1300,
            ),
            ("1195", "1205", 1195, 1205),
            ("0", "1", 0, 1),
            ("1390", "99999", 1390, 99_999),
        ] {
            let o = env.options(&[("startTime", start), ("endTime", end)]);
            let got = env.read(&file, &o).unwrap();
            assert_eq!(
                message_rows(&got),
                want(|m| m.log_time >= lo && m.log_time < hi),
                "{name} [{start}, {end})"
            );
            if layout.per_chunk > 0 && layout.chunk_index {
                let req = ScanRequest::all(env.schema(&o));
                let plan = env.units(&file, &req, &o);
                let kept = (0..4u64)
                    .filter(|c| {
                        let (first, last) = (1000 + c * 100, 1000 + c * 100 + 90);
                        last >= lo && first < hi
                    })
                    .count();
                assert_eq!(plan.units.len(), kept, "{name} [{start}, {end}) units");
            }
        }
        // Only a start, and only an end.
        let o = env.options(&[("startTime", "1350")]);
        assert_eq!(
            message_rows(&env.read(&file, &o).unwrap()),
            want(|m| m.log_time >= 1350)
        );
        let o = env.options(&[("endTime", "1015")]);
        assert_eq!(
            message_rows(&env.read(&file, &o).unwrap()),
            want(|m| m.log_time < 1015)
        );
    }
}

#[test]
fn predicates_prune_chunks_on_the_chunk_index() {
    let env = Env::new();
    let o = env.options(&[]);
    let file = env.put("robot.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let cases = [
        (
            PushdownExpr::cmp(
                ColumnPath::new("log_time"),
                CmpOp::GtEq,
                ScalarValue::Int64(1350),
            ),
            1,
        ),
        (
            PushdownExpr::cmp(
                ColumnPath::new("log_time"),
                CmpOp::Lt,
                ScalarValue::Int64(1000),
            ),
            0,
        ),
        (
            PushdownExpr::eq(ColumnPath::new("channel_id"), ScalarValue::Int32(3)),
            2,
        ),
        // Chunk 0 and 1 hold "/gps" and "/imu", 2 and 3 "/cam" and "/imu":
        // only a topic outside every chunk's range prunes.
        (
            PushdownExpr::eq(
                ColumnPath::new("topic"),
                ScalarValue::Utf8("/gps".to_owned()),
            ),
            4,
        ),
        (
            PushdownExpr::eq(
                ColumnPath::new("topic"),
                ScalarValue::Utf8("/zed".to_owned()),
            ),
            0,
        ),
    ];
    for (pred, units) in cases {
        let mut req = ScanRequest::all(env.schema(&o));
        req.predicate = Some(pred.clone());
        let plan = env.units(&file, &req, &o);
        assert_eq!(plan.units.len(), units, "{pred:?}");
        assert_eq!(plan.pruned_by_statistics, 4 - units, "{pred:?}");
        // Pruning keeps every row the predicate can match.
        let got = rows(&env.scan(&file, &req, &o).unwrap());
        assert_eq!(got, units * 10, "{pred:?}");
    }
}

#[test]
fn count_star_comes_from_the_statistics_without_reading_a_chunk() {
    let env = Env::new();
    let w = robot(Layout::indexed("lz4", 10));
    let mut bytes = w.bytes.clone();
    // Ruin every chunk's records: a read of any chunk now fails.
    for (start, end) in &w.chunks {
        for b in &mut bytes[start + 60..*end] {
            *b = 0xFF;
        }
    }
    let file = env.put("ruined.mcap", bytes);
    let o = env.options(&[]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
    // A topic count uses the per-channel counts.
    let o = env.options(&[("topics", "/imu,/cam")]);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 30);
    // Reading a column, or a time range, needs the chunks.
    let o = env.options(&[]);
    let one = ScanRequest::new(env.schema(&o), vec![ColumnPath::new("log_time")]);
    assert!(env.scan(&file, &one, &o).is_err());
    let o = env.options(&[("startTime", "1100")]);
    assert!(env.scan(&file, &count, &o).is_err());

    // Without a summary the count is read; it agrees.
    let file = env.put("bare.mcap", robot(Layout::bare("zstd", 10)).bytes);
    let o = env.options(&[]);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
    let o = env.options(&[("startTime", "1100"), ("topics", "/gps")]);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 5);
}

#[test]
fn projections_read_only_the_named_columns() {
    let env = Env::new();
    let o = env.options(&[]);
    let file = env.put("robot.mcap", robot(Layout::indexed("zstd", 10)).bytes);
    let req = ScanRequest::new(
        env.schema(&o),
        vec![ColumnPath::new("payload"), ColumnPath::new("topic")],
    );
    let batches = env.scan(&file, &req, &o).unwrap();
    let names: Vec<_> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["payload", "topic"]);
    assert_eq!(rows(&batches), 40);
}

#[test]
fn the_side_tables_read_from_the_summary_or_the_data_section() {
    let env = Env::new();
    let w = build::write_with(
        Layout::bare("", 10),
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &robot_messages(),
        |out| {
            build::attachment_record(out, "calib.yaml", "text/yaml", 5, b"k: v");
            build::metadata_record(out, "robot", &[("name", "rover"), ("site", "lab")]);
        },
    );
    let file = env.put("side.mcap", w.bytes);
    let c = env
        .read(&file, &env.options(&[("table", "channels")]))
        .unwrap();
    assert_eq!(c.num_rows(), 3);
    let s = env
        .read(&file, &env.options(&[("table", "schemas")]))
        .unwrap();
    assert_eq!(s.num_rows(), 2);
    let a = env
        .read(&file, &env.options(&[("table", "attachments")]))
        .unwrap();
    assert_eq!(a.num_rows(), 1);
    let m = env
        .read(&file, &env.options(&[("table", "metadata")]))
        .unwrap();
    assert_eq!(m.num_rows(), 1);
}

#[test]
fn options_that_cannot_be_honoured_are_refused() {
    let env = Env::new();
    let file = env.put("robot.mcap", robot(Layout::indexed("", 10)).bytes);
    for kv in [
        vec![("topics", " , ")],
        vec![("startTime", "20"), ("endTime", "10")],
        vec![("startTime", "yesterday")],
        vec![("endTime", "-5")],
        vec![("decode", "typed"), ("table", "channels")],
        vec![("messageSchema", "pkg.Msg")],
    ] {
        let err = env
            .try_options(&kv)
            .and_then(|o| env.read(&file, &o))
            .expect_err(&format!("{kv:?}"));
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue,
            "{kv:?}: {err}"
        );
    }
    for kv in [vec![("decode", "raw")], vec![("table", "chunks")]] {
        assert!(env.try_options(&kv).is_err(), "{kv:?}");
    }
}

#[test]
fn a_topic_count_answers_only_when_the_message_indexes_agree() {
    let env = Env::new();
    let w = robot(Layout::indexed("zstd", 10));
    let mut bytes = w.bytes.clone();
    // Swap the statistics' counts of /imu (20) and /gps (10): the total
    // still adds up, but the message indexes disagree.
    let mut at = w.summary_start.unwrap();
    loop {
        let len = usize::try_from(u64::from_le_bytes(
            bytes[at + 1..at + 9].try_into().unwrap(),
        ))
        .unwrap();
        if bytes[at] == 0x0B {
            break;
        }
        at += 9 + len;
    }
    // message, schema, channel, attachment, metadata and chunk counts, the
    // time range, then the map's length and its (u16, u64) entries.
    let map = at + 9 + 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8 + 4;
    let count = |b: &[u8], i: usize| {
        let e = map + i * 10;
        (
            u16::from_le_bytes(b[e..e + 2].try_into().unwrap()),
            u64::from_le_bytes(b[e + 2..e + 10].try_into().unwrap()),
        )
    };
    assert_eq!((count(&bytes, 0), count(&bytes, 1)), ((1, 20), (2, 10)));
    bytes[map + 2..map + 10].copy_from_slice(&10u64.to_le_bytes());
    bytes[map + 12..map + 20].copy_from_slice(&20u64.to_le_bytes());
    let file = env.put("swapped.mcap", bytes);
    let o = env.options(&[("topics", "/imu")]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 20);
    // The untouched file answers from the statistics.
    let file = env.put("robot.mcap", w.bytes);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 20);
}
