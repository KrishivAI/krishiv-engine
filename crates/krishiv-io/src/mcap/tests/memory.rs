// SPDX-License-Identifier: Apache-2.0
//! Memory a read holds beyond its bytes, reserved before it is built: the
//! typed `message` column of messages with many list elements, and the
//! string maps of Metadata and Channel records. Each read is refused under
//! a pool too small for it and goes through under one that holds it.

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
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
