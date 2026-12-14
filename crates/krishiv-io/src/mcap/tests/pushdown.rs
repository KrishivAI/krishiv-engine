// SPDX-License-Identifier: Apache-2.0
//! Chunk codecs, splits, topic and time pushdown, predicate pruning on the
//! chunk index, and `count(*)` from the statistics.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;

use super::build::{self, Layout, robot, robot_messages};
use super::conformance::{Expected, bins, check, message_rows, strs};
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
        let w = robot(layout);
        // Read through the chunk index, each chunk (ten messages) belongs to
        // the split that owns its midpoint; read linearly, the whole file
        // belongs to the split that owns the file's midpoint.
        let indexed = name.starts_with("indexed");
        let chunks = w.chunks.clone();
        let file = env.put(&format!("{name}.mcap"), w.bytes);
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
                let mut mine = Vec::new();
                for b in batches {
                    mine.extend(message_rows(&b));
                }
                let owned: Vec<i64> = if indexed {
                    (0..40_usize)
                        .filter(|i| {
                            let (s, e) = chunks[i / 10];
                            split.owns(&(s as u64..e as u64))
                        })
                        .map(|i| i as i64)
                        .collect()
                } else if split.owns(&(0..file.size)) {
                    (0..40).collect()
                } else {
                    Vec::new()
                };
                let mut seqs: Vec<i64> = mine.iter().map(|r| r.2).collect();
                seqs.sort_unstable();
                assert_eq!(seqs, owned, "{name}, split {p} of {parts}");
                got.extend(mine);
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
fn a_units_first_row_counts_every_chunk_before_it() {
    let env = Env::new();
    let w = robot(Layout::indexed("zstd", 10));
    let file = env.put("first-rows.mcap", w.bytes);
    // /cam is only in the last two chunks: the first two are pruned, but
    // their rows still count.
    let o = env.options(&[("topics", "/cam")]);
    let req = ScanRequest::all(env.schema(&o));
    let firsts: Vec<u64> = env
        .units(&file, &req, &o)
        .units
        .iter()
        .map(|u| u.first_row)
        .collect();
    assert_eq!(firsts, [20, 30]);
    // A split that owns only the last chunk.
    let (s, _) = w.chunks[3];
    let split = ByteRange::new(s as u64, file.size);
    let o = env.options(&[]);
    let req = ScanRequest::all(env.schema(&o));
    let plan = env.rt.block_on(async {
        use crate::format::FileFormat;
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
        crate::McapFormat
            .plan_units(m.as_ref(), &split, &req)
            .unwrap()
    });
    let firsts: Vec<u64> = plan.units.iter().map(|u| u.first_row).collect();
    assert_eq!(firsts, [30]);
}

#[test]
fn a_chunk_belongs_to_the_split_that_holds_its_middle_byte() {
    let env = Env::new();
    let o = env.options(&[]);
    let schema = env.schema(&o);
    let w = robot(Layout::indexed("zstd", 10));
    // The second chunk (sequences 10 to 19), and its middle byte, worked
    // out here from its offsets.
    let (s, e) = w.chunks[1];
    let middle = (s + (e - s) / 2) as u64;
    let file = env.put("middle.mcap", w.bytes);
    let seqs = |start: u64, end: u64| {
        let split = ByteRange::new(start, end);
        let batches = env
            .scan_split(&file, &ScanRequest::all(Arc::clone(&schema)), &o, split)
            .unwrap();
        let mut seqs: Vec<i64> = batches.iter().flat_map(message_rows).map(|r| r.2).collect();
        seqs.sort_unstable();
        seqs
    };
    // Splits that meet at the middle byte: the right one holds it.
    assert_eq!(seqs(0, middle), (0..10).collect::<Vec<i64>>());
    assert_eq!(seqs(middle, file.size), (10..40).collect::<Vec<i64>>());
    // One byte later, the left one does.
    assert_eq!(seqs(0, middle + 1), (0..20).collect::<Vec<i64>>());
    assert_eq!(seqs(middle + 1, file.size), (20..40).collect::<Vec<i64>>());
}

#[test]
fn a_topic_filter_prunes_chunks_and_rows() {
    let env = Env::new();
    for (name, layout) in layouts() {
        let file = env.put(&format!("{name}.mcap"), robot(layout).bytes);
        for (topics, channels) in [
            ("/cam", vec![3]),
            ("/gps", vec![2]),
            ("/gps,/cam", vec![2, 3]),
            ("/gps,,/cam,", vec![2, 3]),
            // Names are exact: spaces are part of a topic name.
            (" /gps", vec![]),
            ("/gps , /cam", vec![]),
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
            if layout.per_chunk > 0 && layout.chunk_index && !layout.message_index {
                // The chunk indexes alone do not show that every message is
                // in a chunk: one linear unit, nothing pruned.
                let req = ScanRequest::all(env.schema(&o));
                assert_eq!(env.units(&file, &req, &o).units.len(), 1, "{name}");
            } else if layout.per_chunk > 0 && layout.chunk_index {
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
            vec![3],
        ),
        (
            PushdownExpr::cmp(
                ColumnPath::new("log_time"),
                CmpOp::Lt,
                ScalarValue::Int64(1000),
            ),
            vec![],
        ),
        (
            PushdownExpr::eq(ColumnPath::new("channel_id"), ScalarValue::Int32(3)),
            vec![2, 3],
        ),
        // Chunk 0 and 1 hold "/gps" and "/imu", 2 and 3 "/cam" and "/imu":
        // only a topic outside every chunk's range prunes.
        (
            PushdownExpr::eq(
                ColumnPath::new("topic"),
                ScalarValue::Utf8("/gps".to_owned()),
            ),
            vec![0, 1, 2, 3],
        ),
        (
            PushdownExpr::eq(
                ColumnPath::new("topic"),
                ScalarValue::Utf8("/zed".to_owned()),
            ),
            vec![],
        ),
    ];
    for (pred, kept) in cases {
        let mut req = ScanRequest::all(env.schema(&o));
        req.predicate = Some(pred.clone());
        let plan = env.units(&file, &req, &o);
        let units: usize = kept.len();
        assert_eq!(plan.units.len(), units, "{pred:?}");
        assert_eq!(plan.pruned_by_statistics, 4 - units, "{pred:?}");
        // Pruning keeps whole chunks: exactly the rows of the kept ones, so
        // every row the predicate can match (chunk `c` holds sequences
        // `10c..10c + 10`).
        let got: Vec<Row> = env
            .scan(&file, &req, &o)
            .unwrap()
            .iter()
            .flat_map(message_rows)
            .collect();
        assert_eq!(got, want(|m| kept.contains(&(m.sequence / 10))), "{pred:?}");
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
    let e = env
        .scan(&file, &one, &o)
        .expect_err("a column of ruined chunks");
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    let o = env.options(&[("startTime", "1100")]);
    let e = env
        .scan(&file, &count, &o)
        .expect_err("a time range of ruined chunks");
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");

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
    // `bins` fails on a NULL payload; a NULL topic reads as `None`.
    let got: Vec<(Vec<u8>, Option<String>)> = batches
        .iter()
        .flat_map(|b| bins(b, "payload").into_iter().zip(strs(b, "topic")))
        .collect();
    let expected: Vec<(Vec<u8>, Option<String>)> = want(|_| true)
        .into_iter()
        .map(|r| (r.6, Some(r.0)))
        .collect();
    assert_eq!(got, expected);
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
    // Every table holds exactly what was written, each value in its place.
    let e = Expected {
        channels: build::ROBOT_CHANNELS
            .iter()
            .map(|(id, schema, topic, encoding, meta)| {
                let mut meta: Vec<(String, String)> = meta
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect();
                meta.sort();
                (
                    i32::from(*id),
                    (
                        (*topic).to_owned(),
                        (*encoding).to_owned(),
                        i32::from(*schema),
                        meta,
                    ),
                )
            })
            .collect(),
        schemas: build::ROBOT_SCHEMAS
            .iter()
            .map(|(id, name, encoding, data)| {
                (
                    i32::from(*id),
                    ((*name).to_owned(), (*encoding).to_owned(), data.to_vec()),
                )
            })
            .collect(),
        messages: want(|_| true),
        attachments: vec![(
            "calib.yaml".to_owned(),
            "text/yaml".to_owned(),
            5,
            6,
            b"k: v".to_vec(),
        )],
        metadata: vec![(
            "robot".to_owned(),
            vec![
                ("name".to_owned(), "rover".to_owned()),
                ("site".to_owned(), "lab".to_owned()),
            ],
        )],
    };
    check(&env, "side.mcap", &file, &e);
}

/// The robot file with two attachments and two metadata records in its
/// data section, and summary indexes for them: the attachment indexes point
/// at records `att` (0 or 1) and the metadata indexes at records `md`.
fn indexed_side(att: [usize; 2], md: [usize; 2]) -> Vec<u8> {
    indexed_side_at(att, md, None).0
}

/// The (offset, length) of the four records [`indexed_side`] writes: two
/// attachments, then two metadata records.
fn side_records() -> Vec<(u64, u64)> {
    indexed_side_at([0, 1], [0, 1], None).1
}

/// [`indexed_side`], and where its four records are; the index `empty`
/// names (0 and 1 the attachment indexes, 2 and 3 the metadata indexes)
/// gives its record a length of zero.
fn indexed_side_at(
    att: [usize; 2],
    md: [usize; 2],
    empty: Option<usize>,
) -> (Vec<u8>, Vec<(u64, u64)>) {
    use std::cell::RefCell;
    let at: RefCell<Vec<(u64, u64)>> = RefCell::new(Vec::new());
    let w = build::write_side(
        Layout::indexed("", 10),
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &robot_messages(),
        |out| {
            let mut at = at.borrow_mut();
            for name in ["a.txt", "b.txt"] {
                let start = out.len();
                build::attachment_record(out, name, "text/plain", 5, b"same");
                at.push((start as u64, (out.len() - start) as u64));
            }
            for name in ["one", "two"] {
                let start = out.len();
                build::metadata_record(out, name, &[("k", name)]);
                at.push((start as u64, (out.len() - start) as u64));
            }
        },
        (2, 2),
        |out| {
            let at = at.borrow();
            let place = |k: usize, (offset, len): (u64, u64)| {
                (offset, if empty == Some(k) { 0 } else { len })
            };
            for (k, (i, name)) in att.iter().zip(["a.txt", "b.txt"]).enumerate() {
                build::attachment_index(out, place(k, at[*i]), name, "text/plain", 4);
            }
            for (k, (i, name)) in md.iter().zip(["one", "two"]).enumerate() {
                build::metadata_index(out, place(2 + k, at[2 + *i]), name);
            }
        },
    );
    (w.bytes, at.into_inner())
}

#[test]
fn side_tables_refuse_an_index_entry_of_no_bytes() {
    let env = Env::new();
    // An index entry of length zero names no record (the shortest has a
    // 9-byte header), so its table's count could not be read: the summary
    // is refused.
    for empty in 0..4 {
        let (bytes, _) = indexed_side_at([0, 1], [0, 1], Some(empty));
        let file = env.put(&format!("side-empty-{empty}.mcap"), bytes);
        for table in ["attachments", "metadata", "messages"] {
            let e = env
                .read(&file, &env.options(&[("table", table)]))
                .unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::FailedReadFileCannotReadFileFooter,
                "{empty} {table}: {e}"
            );
        }
    }
}

#[test]
fn a_count_refuses_a_chunk_past_the_limit_as_a_read_does() {
    let env = Env::new();
    let w = robot(Layout::indexed("zstd", 10));
    let most = w
        .chunk_size_fields
        .iter()
        .map(|(at, _)| u64::from_le_bytes(w.bytes[*at..*at + 8].try_into().unwrap()))
        .max()
        .unwrap();
    let file = env.put("limit.mcap", w.bytes);
    let under = (most - 1).to_string();
    let o = env.options(&[("krishiv.mcap.maxChunkBytes", under.as_str())]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    let payload = ScanRequest::new(env.schema(&o), vec![ColumnPath::new("payload")]);
    for req in [count, payload] {
        let e = env.scan(&file, &req, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCompressedChunkTooLarge,
            "{e}"
        );
    }
    // At the limit, the count is answered from the statistics.
    let at = most.to_string();
    let o = env.options(&[("krishiv.mcap.maxChunkBytes", at.as_str())]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(env.units(&file, &count, &o).units[0].rows, 40);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
}

#[test]
fn message_index_heads_are_checked_in_batches_that_must_all_pass() {
    let env = Env::new();
    // Forty chunks of one message: their message index heads are checked
    // in several batches (eight heads each under test).
    // Eight bytes after the entries of the first chunk's record: its length
    // gives no whole count, so the heads are read.
    let w = robot(Layout {
        index_padding: 8,
        ..Layout::indexed("", 1)
    });
    assert_eq!(w.chunks.len(), 40);
    let mut bytes = w.bytes.clone();
    for (start, end) in &w.chunks {
        for b in &mut bytes[start + 60..*end] {
            *b = 0xFF;
        }
    }
    let o = env.options(&[]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    let file = env.put("forty-chunks.mcap", bytes.clone());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
    // A head of the last batch that is not a message index (a private
    // record, which readers skip): no chunk's counts are kept, so the count
    // is read, from the ruined chunks.
    let (_, last) = w.chunks[39];
    assert_eq!(bytes[last], 0x07);
    bytes[last] = 0x80;
    let file = env.put("forty-chunks-bad-head.mcap", bytes.clone());
    let e = env.scan(&file, &count, &o).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    let why = env.decode_error(&file, &bytes, &o).unwrap();
    assert!(why.contains("a chunk whose CRC does not match"), "{why}");
    // The same head with the chunks intact: the messages are read and
    // counted.
    let mut control = w.bytes;
    control[last] = 0x80;
    let file = env.put("forty-chunks-bad-head-intact.mcap", control);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
}

#[test]
fn record_lengths_that_settle_the_counts_need_no_heads() {
    let env = Env::new();
    // Forty chunks of one message, every message index record of a whole
    // count, adding up to the statistics: the counts come from the lengths,
    // so neither a ruined head nor ruined chunks are read for count(*).
    let w = robot(Layout::indexed("", 1));
    let mut bytes = w.bytes.clone();
    for (start, end) in &w.chunks {
        for b in &mut bytes[start + 60..*end] {
            *b = 0xFF;
        }
    }
    let (_, last) = w.chunks[39];
    assert_eq!(bytes[last], 0x07);
    bytes[last] = 0x80;
    let file = env.put("forty-chunks-lengths.mcap", bytes);
    let o = env.options(&[]);
    let all = ScanRequest::all(env.schema(&o));
    assert_eq!(env.units(&file, &all, &o).units.len(), 40);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
}

#[test]
fn side_tables_read_their_records_in_file_order() {
    let env = Env::new();
    // The summary lists each table's second record first: the units, their
    // row numbers and the rows follow the records' order in the file.
    let file = env.put("side-reversed.mcap", indexed_side([1, 0], [1, 0]));
    for (table, first, names) in [
        ("attachments", 0, ["a.txt", "b.txt"]),
        ("metadata", 2, ["one", "two"]),
    ] {
        let o = env.options(&[("table", table)]);
        let units = env
            .units(&file, &ScanRequest::all(env.schema(&o)), &o)
            .units;
        let got: Vec<_> = units
            .iter()
            .map(|u| (u.bytes.clone(), u.first_row))
            .collect();
        let want: Vec<_> = side_records()[first..first + 2]
            .iter()
            .zip(0..)
            .map(|((at, len), row)| (*at..at + len, row))
            .collect();
        assert_eq!(got, want, "{table}");
        let b = env.read(&file, &o).unwrap();
        let want: Vec<_> = names.iter().map(|n| Some((*n).to_owned())).collect();
        assert_eq!(strs(&b, "name"), want, "{table}");
    }
}

#[test]
fn side_tables_read_through_their_summary_indexes_refuse_repeated_records() {
    let env = Env::new();
    let names = |file: &crate::io::FileRef, table: &str| {
        let b = env.read(file, &env.options(&[("table", table)])).unwrap();
        strs(&b, "name")
    };
    let file = env.put("side-ok.mcap", indexed_side([0, 1], [0, 1]));
    // Each table is read through its summary indexes: one unit per record,
    // at the record.
    for (table, first) in [("attachments", 0), ("metadata", 2)] {
        let o = env.options(&[("table", table)]);
        let units = env
            .units(&file, &ScanRequest::all(env.schema(&o)), &o)
            .units;
        let got: Vec<_> = units.iter().map(|u| u.bytes.clone()).collect();
        let want: Vec<_> = side_records()[first..first + 2]
            .iter()
            .map(|(at, len)| *at..at + len)
            .collect();
        assert_eq!(got, want, "{table}");
    }
    assert_eq!(
        names(&file, "attachments"),
        [Some("a.txt".to_owned()), Some("b.txt".to_owned())]
    );
    assert_eq!(
        names(&file, "metadata"),
        [Some("one".to_owned()), Some("two".to_owned())]
    );
    // Two indexes for one record: the other record would be lost without
    // an error, so the summary is refused.
    for (n, (att, md)) in [([0, 0], [0, 1]), ([0, 1], [1, 1])].into_iter().enumerate() {
        let file = env.put(&format!("side-repeat-{n}.mcap"), indexed_side(att, md));
        for table in ["attachments", "metadata", "messages"] {
            let e = env
                .read(&file, &env.options(&[("table", table)]))
                .unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::FailedReadFileCannotReadFileFooter,
                "{table}: {e}"
            );
        }
    }
}

#[test]
fn options_that_cannot_be_honoured_are_refused() {
    let env = Env::new();
    let file = env.put("robot.mcap", robot(Layout::indexed("", 10)).bytes);
    for kv in [
        vec![("topics", ",")],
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
        let err = env.try_options(&kv).expect_err(&format!("{kv:?}"));
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue,
            "{kv:?}: {err}"
        );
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
    // Every chunk's records ruined, in a copy of each file: a count that
    // reads a chunk fails, one from the statistics does not.
    let ruined = |b: &[u8]| {
        let mut b = b.to_vec();
        for (start, end) in &w.chunks {
            b[start + 60..*end].fill(0xFF);
        }
        b
    };
    let o = env.options(&[("topics", "/imu")]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    let file = env.put("swapped-ruined.mcap", ruined(&bytes));
    let e = env
        .scan(&file, &count, &o)
        .expect_err("the count reads the chunks");
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    let file = env.put("robot-ruined.mcap", ruined(&w.bytes));
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 20);
    let file = env.put("swapped.mcap", bytes);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 20);
    // The channels table gives no count the message indexes contradict.
    assert_eq!(
        channel_counts(&env, &file),
        [(1, None), (2, None), (3, Some(10))]
    );
    // The untouched file answers from the statistics.
    let file = env.put("robot.mcap", w.bytes);
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 20);
    assert_eq!(
        channel_counts(&env, &file),
        [(1, Some(20)), (2, Some(10)), (3, Some(10))]
    );
}

#[test]
fn chunks_whose_indexes_name_the_wrong_channels_are_refused_when_read() {
    let env = Env::new();
    // /gps (2) and /cam (3) swapped in every message index: the first two
    // chunks list their /gps messages as /cam, the last two their /cam
    // messages as /gps. Each channel's total still matches the statistics,
    // so the file is read through its chunk index, and a topic read skips
    // the chunks its indexes do not name. A chunk that is read must hold
    // exactly the messages its indexes list, channel by channel: a read of
    // /cam reads the first two chunks, finds /gps messages, and is refused
    // rather than returning the wrong chunks' messages (or none).
    let w = robot(Layout {
        index_swap: Some((2, 3)),
        ..Layout::indexed("zstd", 10)
    });
    let file = env.put("swapped-indexes.mcap", w.bytes.clone());
    for topic in ["/cam", "/gps"] {
        let o = env.options(&[("topics", topic)]);
        let req = ScanRequest::all(env.schema(&o));
        assert_eq!(env.units(&file, &req, &o).units.len(), 2, "{topic}");
        let e = env.read(&file, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{topic}: {e}"
        );
        let why = env.decode_error(&file, &w.bytes, &o).unwrap();
        assert!(
            why.contains("messages differ from its message indexes"),
            "{topic}: {why}"
        );
    }
}

#[test]
fn a_channel_count_the_message_indexes_contradict_is_null_in_a_linear_read() {
    let env = Env::new();
    // The statistics count one more /imu message than the chunks' message
    // indexes do (and their total adds up): the file is read linearly, and
    // the channels table gives no count for /imu.
    let w = robot(Layout::indexed("zstd", 10));
    let mut b = w.bytes.clone();
    count_one_more(&mut b, &w, 1, 1000);
    let file = env.put("one-more-claimed.mcap", b);
    let o = env.options(&[]);
    assert_eq!(
        rows(
            &env.scan(&file, &ScanRequest::all(env.schema(&o)), &o)
                .unwrap()
        ),
        40
    );
    assert_eq!(
        channel_counts(&env, &file),
        [(1, None), (2, Some(10)), (3, Some(10))]
    );
}

/// The channels table's (id, message_count) rows.
fn channel_counts(env: &Env, file: &crate::FileRef) -> Vec<(i32, Option<i64>)> {
    use arrow_array::{Array, Int32Array, Int64Array};
    let batches = env
        .read(file, &env.options(&[("table", "channels")]))
        .unwrap();
    let ids = batches
        .column_by_name("id")
        .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
        .unwrap();
    let counts = batches
        .column_by_name("message_count")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .unwrap();
    let mut out: Vec<_> = (0..ids.len())
        .map(|i| (ids.value(i), counts.is_valid(i).then(|| counts.value(i))))
        .collect();
    out.sort_unstable();
    out
}

/// The offset of the statistics record's body in the summary of `w`.
fn statistics_at(w: &build::Written) -> usize {
    let mut at = w.summary_start.unwrap();
    while w.bytes[at] != 0x0B {
        let len = u64::from_le_bytes(w.bytes[at + 1..at + 9].try_into().unwrap());
        at += 9 + usize::try_from(len).unwrap();
    }
    at + 9
}

/// Counts one more message, of `channel` at `log_time`, in the statistics
/// of `w` (its bytes `b`): the total, the channel's count (the first entry
/// of the per-channel map) and the end of the time range.
fn count_one_more(b: &mut [u8], w: &build::Written, channel: u16, log_time: u64) {
    let st = statistics_at(w);
    let n = u64::from_le_bytes(b[st..st + 8].try_into().unwrap());
    b[st..st + 8].copy_from_slice(&(n + 1).to_le_bytes());
    let end = st + 8 + 2 + 4 + 4 + 4 + 4 + 8;
    let t = u64::from_le_bytes(b[end..end + 8].try_into().unwrap());
    b[end..end + 8].copy_from_slice(&t.max(log_time).to_le_bytes());
    let map = end + 8 + 4;
    assert_eq!(u16::from_le_bytes([b[map], b[map + 1]]), channel);
    let c = u64::from_le_bytes(b[map + 2..map + 10].try_into().unwrap());
    b[map + 2..map + 10].copy_from_slice(&(c + 1).to_le_bytes());
}

/// The robot file with one more message after its chunks, outside any, at
/// `time`, that its statistics count; `index_padding` as in [`Layout`].
fn robot_with_one_outside(index_padding: usize, time: u64) -> (Vec<u8>, Row) {
    let mut extra = robot_messages()[0].clone();
    extra.sequence = 99;
    extra.log_time = time;
    extra.publish_time = time;
    let w = build::write_with(
        Layout {
            index_padding,
            ..Layout::indexed("zstd", 10)
        },
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &robot_messages(),
        |out| build::message_record(out, &extra),
    );
    let mut b = w.bytes.clone();
    count_one_more(&mut b, &w, extra.channel, extra.log_time);
    let row = (
        "/imu".to_owned(),
        1,
        99,
        i64::try_from(time).unwrap(),
        i64::try_from(time).unwrap(),
        Some("Imu".to_owned()),
        extra.data,
    );
    (b, row)
}

#[test]
fn a_message_outside_the_indexed_chunks_is_read() {
    let env = Env::new();
    // Every message in chunks with full indexes, and one more after the
    // chunks, outside any: the statistics count all 41, the message index
    // records 40. With 8 bytes after the entries of one message index
    // record, its length gives no whole count, so the heads are read, and
    // they count 40 too. Its time is after every chunk's, so the
    // statistics' time range shows it is outside them as well.
    for padding in [0, 8] {
        let (b, extra) = robot_with_one_outside(padding, 5000);
        let file = env.put("outside.mcap", b);
        let o = env.options(&[]);
        let all = ScanRequest::all(env.schema(&o));
        let mut rows_want = want(|_| true);
        rows_want.push(extra.clone());
        let got = env.read(&file, &o).unwrap();
        assert_eq!(message_rows(&got), rows_want, "{padding}");
        // A read of its time alone finds it: no chunk is skipped by time
        // for a message outside them all.
        let late = env.options(&[("startTime", "5000")]);
        let got = env.read(&file, &late).unwrap();
        assert_eq!(
            message_rows(&got),
            std::slice::from_ref(&extra),
            "{padding}"
        );
        // One linear unit, and count(*) counts the message too.
        assert_eq!(env.units(&file, &all, &o).units.len(), 1, "{padding}");
        let count = ScanRequest::new(env.schema(&o), Vec::new());
        assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 41, "{padding}");
        let o = env.options(&[("topics", "/imu")]);
        let count = ScanRequest::new(env.schema(&o), Vec::new());
        assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 21, "{padding}");
        // The chunks' message indexes count 20 for /imu, the statistics 21:
        // nothing but a read of the file tells this file from one whose
        // statistics count a message that is not there, so the channels
        // table gives /imu no count (unknown), not the statistics' 21.
        assert_eq!(
            channel_counts(&env, &file),
            [(1, None), (2, Some(10)), (3, Some(10))],
            "{padding}"
        );
    }
}

#[test]
fn record_lengths_that_hide_a_message_outside_the_chunks_are_refused_when_read() {
    let env = Env::new();
    // 16 bytes after the entries of one message index record, and one
    // message outside the chunks at a time within theirs: the records'
    // lengths add up to the statistics' 41 and the chunks span the
    // statistics' time range, so the counts are taken from the lengths and
    // the chunks read through the chunk index. The padded record's chunk
    // then holds one message fewer than its length counts, and the read
    // is refused rather than missing the message outside the chunks.
    let (b, _) = robot_with_one_outside(16, 1155);
    let file = env.put("outside-padded.mcap", b.clone());
    let o = env.options(&[]);
    let e = env.read(&file, &o).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    let why = env.decode_error(&file, &b, &o).unwrap();
    assert!(
        why.contains("messages differ from its message indexes"),
        "{why}"
    );
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 41);
}

#[test]
fn message_index_records_longer_than_their_entries_are_counted_by_entries() {
    let env = Env::new();
    // Padding after one record's entries, no message outside the chunks: the
    // entries count every message, so the chunks are read through the
    // chunk index, and count(*) is answered from the statistics.
    let w = build::write(
        Layout {
            index_padding: 16,
            ..Layout::indexed("zstd", 10)
        },
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &robot_messages(),
    );
    let file = env.put("padded.mcap", w.bytes);
    let o = env.options(&[]);
    let all = ScanRequest::all(env.schema(&o));
    let units = env.units(&file, &all, &o).units;
    let got: Vec<_> = units.iter().map(|u| (u.bytes.clone(), u.rows)).collect();
    let chunks: Vec<_> = w
        .chunks
        .iter()
        .map(|(s, e)| (*s as u64..*e as u64, 10))
        .collect();
    assert_eq!(got, chunks);
    assert_eq!(message_rows(&env.read(&file, &o).unwrap()), want(|_| true));
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    let units = env.units(&file, &count, &o).units;
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].rows, 40);
}

#[test]
fn a_statistics_count_nothing_confirms_is_not_returned() {
    let env = Env::new();
    // Unchunked messages with a summary whose statistics say none: no chunk
    // confirms the count, so count(*) reads the messages.
    let w = robot(Layout {
        per_chunk: 0,
        ..Layout::indexed("", 0)
    });
    let mut b = w.bytes.clone();
    let st = statistics_at(&w);
    b[st..st + 8].fill(0);
    let map = st + 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8;
    // An empty per-channel map, its entries turned into padding the
    // statistics record ignores.
    b[map..map + 4].fill(0);
    let file = env.put("zero.mcap", b);
    let o = env.options(&[]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40);
}

#[test]
fn message_indexes_whose_records_do_not_fill_their_region_are_not_used() {
    let env = Env::new();
    for codec in ["", "zstd", "lz4"] {
        let w = robot(Layout::indexed(codec, 10));
        let mut b = w.bytes.clone();
        // Chunk 1's index region claims one entry more than its message
        // index records hold, and the statistics count it, in the total and
        // in channel 1's count: the lengths agree, the records do not.
        let at = w.chunk_size_fields[1].1.unwrap() - 8 - codec.len() - 4 - 8;
        let n = u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
        b[at..at + 8].copy_from_slice(&(n + 16).to_le_bytes());
        let st = statistics_at(&w);
        let n = u64::from_le_bytes(b[st..st + 8].try_into().unwrap());
        b[st..st + 8].copy_from_slice(&(n + 1).to_le_bytes());
        let map = st + 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8 + 4;
        assert_eq!(u16::from_le_bytes([b[map], b[map + 1]]), 1);
        let c = u64::from_le_bytes(b[map + 2..map + 10].try_into().unwrap());
        b[map + 2..map + 10].copy_from_slice(&(c + 1).to_le_bytes());
        let file = env.put("unfilled.mcap", b);
        let o = env.options(&[]);
        let all = ScanRequest::all(env.schema(&o));
        // Read linearly, in one unit: every message, and a count of them
        // rather than the statistics' 41.
        assert_eq!(env.units(&file, &all, &o).units.len(), 1, "{codec}");
        let got = env.read(&file, &o).unwrap();
        assert_eq!(message_rows(&got), want(|_| true), "{codec}");
        let count = ScanRequest::new(env.schema(&o), Vec::new());
        assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 40, "{codec}");
    }
}

#[test]
fn a_chunk_with_fewer_messages_than_its_message_indexes_fails() {
    let env = Env::new();
    let w = robot(Layout::indexed("", 10));
    let mut b = w.bytes.clone();
    // Chunk 1's first message turned into a record of an unknown kind (which
    // a reader skips), its CRC cleared: the chunk holds nine messages, its
    // message indexes and the statistics still count ten.
    let size = w.chunk_size_fields[1].0;
    b[size + 8..size + 12].fill(0);
    let data = size + 8 + 4 + 4 + 8;
    assert_eq!(b[data], 0x05);
    b[data] = 0x80;
    let file = env.put("fewer.mcap", b.clone());
    let o = env.options(&[]);
    let e = env.read(&file, &o).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    let why = env.decode_error(&file, &b, &o).unwrap();
    assert!(
        why.contains("messages differ from its message indexes"),
        "{why}"
    );
}
