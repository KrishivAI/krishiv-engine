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
    indexed_side_at(att, md).0
}

/// The (offset, length) of the four records [`indexed_side`] writes: two
/// attachments, then two metadata records.
fn side_records() -> Vec<(u64, u64)> {
    indexed_side_at([0, 1], [0, 1]).1
}

/// [`indexed_side`], and where its four records are.
fn indexed_side_at(att: [usize; 2], md: [usize; 2]) -> (Vec<u8>, Vec<(u64, u64)>) {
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
            for (i, name) in att.iter().zip(["a.txt", "b.txt"]) {
                build::attachment_index(out, at[*i], name, 4);
            }
            for (i, name) in md.iter().zip(["one", "two"]) {
                build::metadata_index(out, at[2 + *i], name);
            }
        },
    );
    (w.bytes, at.into_inner())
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

#[test]
fn a_message_outside_the_indexed_chunks_is_read() {
    let env = Env::new();
    // Every message in chunks with full indexes, and one more after the
    // chunks, outside any: the statistics count all 41.
    let mut extra = robot_messages()[0].clone();
    extra.sequence = 99;
    extra.log_time = 5000;
    extra.publish_time = 5000;
    let w = build::write_with(
        Layout::indexed("zstd", 10),
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &robot_messages(),
        |out| build::message_record(out, &extra),
    );
    let mut b = w.bytes.clone();
    let st = statistics_at(&w);
    let n = u64::from_le_bytes(b[st..st + 8].try_into().unwrap());
    b[st..st + 8].copy_from_slice(&(n + 1).to_le_bytes());
    // The per-channel map follows the fixed fields; channel 1 is its first
    // entry.
    let map = st + 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8 + 4;
    assert_eq!(u16::from_le_bytes([b[map], b[map + 1]]), extra.channel);
    let c = u64::from_le_bytes(b[map + 2..map + 10].try_into().unwrap());
    b[map + 2..map + 10].copy_from_slice(&(c + 1).to_le_bytes());
    let file = env.put("outside.mcap", b);
    let o = env.options(&[]);
    let all = ScanRequest::all(env.schema(&o));
    assert_eq!(rows(&env.scan(&file, &all, &o).unwrap()), 41);
    // One linear unit, and count(*) counts the message too.
    assert_eq!(env.units(&file, &all, &o).units.len(), 1);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 41);
    let o = env.options(&[("topics", "/imu")]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    assert_eq!(rows(&env.scan(&file, &count, &o).unwrap()), 21);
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
fn a_chunk_with_fewer_messages_than_its_message_indexes_fails() {
    let env = Env::new();
    for codec in ["", "zstd", "lz4"] {
        let w = robot(Layout::indexed(codec, 10));
        let mut b = w.bytes.clone();
        // One more message index entry than chunk 1 holds, and statistics
        // that count it: the indexes still cover the count, so the chunks
        // are read through them.
        let at = w.chunk_size_fields[1].1.unwrap() - 8 - codec.len() - 4 - 8;
        let n = u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
        b[at..at + 8].copy_from_slice(&(n + 16).to_le_bytes());
        let st = statistics_at(&w);
        let n = u64::from_le_bytes(b[st..st + 8].try_into().unwrap());
        b[st..st + 8].copy_from_slice(&(n + 1).to_le_bytes());
        let file = env.put("fewer.mcap", b);
        let o = env.options(&[]);
        let e = env.read(&file, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{codec}: {e}"
        );
    }
}
