// SPDX-License-Identifier: Apache-2.0
//! What a Parquet scan asks the store for: each byte of a column chunk once,
//! no HEAD (the file's size and version come with its `FileRef`). Findings of
//! the 2026-12-11 trial run against MinIO (`research/formats/2026-12-vortex-hippo/step1.md`).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use object_store::GetRange;
use parquet::file::properties::WriterProperties;

use super::ParquetFormat;
use super::tests::{Env, write};
use crate::io::GetRecord;
use crate::request::{
    CmpOp, Collation, ColumnPath, PushdownExpr, RowFilterPolicy, ScalarValue, ScanRequest,
};
use crate::{FileRef, FormatOptions, MetadataNeeds};

/// Rows of the one row group.
const ROWS: usize = 20_000;

/// The shape of the test file.
#[derive(Debug, Clone, Copy)]
enum Shape {
    /// One row group; `"x"` on one row in 100.
    Spread,
    /// Four row groups of small pages; `"x"` only on rows 6,000..6,400, so
    /// statistics, the page index and the dictionary pages prune.
    Clustered,
}

/// `s` (a short service name, `"x"` or `"y"`) and `b` (a long body, plain
/// so its chunk is large; `s` takes a dictionary).
fn file(env: &Env, shape: Shape) -> (FileRef, FormatOptions) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let x = |i: usize| match shape {
        Shape::Spread => i.is_multiple_of(100),
        Shape::Clustered => (6_000..6_400).contains(&i),
    };
    let s = (0..ROWS).map(|i| Some(if x(i) { "x" } else { "y" }));
    let b = (0..ROWS).map(|i| Some(format!("body {i} {}", "z".repeat(40))));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(s)) as ArrayRef,
            Arc::new(StringArray::from_iter(b)),
        ],
    )
    .unwrap();
    let builder = WriterProperties::builder().set_column_dictionary_enabled("b".into(), false);
    let props = match shape {
        Shape::Spread => builder.set_max_row_group_row_count(Some(ROWS)),
        Shape::Clustered => builder
            .set_max_row_group_row_count(Some(ROWS / 4))
            .set_data_page_row_count_limit(500)
            .set_write_batch_size(500),
    }
    .build();
    let f = env.put("reads.parquet", write(&[batch], props));
    (f, env.options(&[]))
}

/// The file's bytes and a decoder over all of it for `s = 'x'` projecting
/// `columns`, driven by hand as `ScanStream` drives it.
fn open(
    env: &Env,
    f: &FileRef,
    o: &FormatOptions,
    columns: &[&str],
    policy: RowFilterPolicy,
) -> (bytes::Bytes, Box<dyn crate::format::Decoder>) {
    use crate::io::ByteRange;
    let bytes = env.rt.block_on(async {
        object_store::ObjectStoreExt::get(
            env.fault.as_ref(),
            &object_store::path::Path::from("reads.parquet"),
        )
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
    });
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, f, MetadataNeeds::default(), o),
        )
        .unwrap();
    let mut req = ScanRequest::new(
        meta.schema(),
        columns.iter().map(|c| ColumnPath::new(*c)).collect(),
    );
    req.predicate = Some(PushdownExpr::cmp(
        ColumnPath::new("s"),
        CmpOp::Eq,
        ScalarValue::Utf8("x".to_owned()),
    ));
    req.row_filter = policy;
    let units = crate::FileFormat::plan_units(
        &ParquetFormat,
        meta.as_ref(),
        &ByteRange::whole(f.size),
        &req,
    )
    .unwrap();
    let decoder = env
        .rt
        .block_on(crate::FileFormat::open(
            &ParquetFormat,
            &env.io,
            Arc::clone(&meta),
            units,
            &req,
            o,
        ))
        .unwrap();
    (bytes, decoder)
}

/// The ranges of the GETs in `log` (HEADs are checked apart). A scan knows
/// the file's size, so a GET of the whole object, an offset or a suffix is a
/// read these tests would otherwise miss: it fails the test.
fn data_reads(log: &[GetRecord]) -> Vec<Range<u64>> {
    log.iter()
        .filter(|r| !r.head)
        .map(|r| match &r.range {
            Some(GetRange::Bounded(b)) => b.clone(),
            other => panic!("a GET without a bounded range: {other:?}: {log:?}"),
        })
        .collect()
}

/// The `b` values of the rows `file` gives `"x"`, in file order: what `s =
/// 'x'` selects.
fn bodies_of_x(shape: Shape) -> Vec<String> {
    (0..ROWS)
        .filter(|i| match shape {
            Shape::Spread => i.is_multiple_of(100),
            Shape::Clustered => (6_000..6_400).contains(i),
        })
        .map(|i| format!("body {i} {}", "z".repeat(40)))
        .collect()
}

/// The `b` values of the rows of `batches` (`s`, `b`) with `s = 'x'`: a scan
/// may return more rows than its predicate selects, so it is applied here.
fn scanned_bodies_of_x(batches: &[RecordBatch]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            let (s, b) = (
                batch.column(0).as_string_view(),
                batch.column(1).as_string_view(),
            );
            s.iter()
                .zip(b.iter())
                .filter(|(s, _)| *s == Some("x"))
                .map(|(_, b)| b.unwrap().to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A count with two predicates, as the trial's: `s = 'x'` (pushed) and a
/// filter above the scan over `b` (`b` projected and `b LIKE '%7%'`
/// pushed as a contains). Each chunk is fetched once.
#[test]
fn a_filter_column_and_an_output_column_are_each_read_once() {
    let s_is_x = PushdownExpr::cmp(
        ColumnPath::new("s"),
        CmpOp::Eq,
        ScalarValue::Utf8("x".to_owned()),
    );
    let b_has_7 = PushdownExpr::Contains {
        column: ColumnPath::new("b"),
        needle: "7".to_owned(),
        collation: Collation::Utf8Binary,
    };
    let cases = [s_is_x.clone(), PushdownExpr::And(vec![s_is_x, b_has_7])];
    let policies = [RowFilterPolicy::Auto, RowFilterPolicy::On];
    for ((predicate, policy), shape) in cases
        .iter()
        .flat_map(|p| policies.map(|policy| (p, policy)))
        .flat_map(|c| [Shape::Spread, Shape::Clustered].map(|shape| (c, shape)))
    {
        // Reads run on the runtime, so a prefetch the scan drops is logged.
        let env = Env::with_io_runtime();
        let (f, o) = file(&env, shape);
        let meta = env
            .rt
            .block_on(
                env.io
                    .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
            )
            .unwrap();
        env.fault.take_get_log();
        let mut req = ScanRequest::new(
            meta.schema(),
            vec![ColumnPath::new("s"), ColumnPath::new("b")],
        );
        req.predicate = Some(predicate.clone());
        req.row_filter = policy;
        let mut rows = scanned_bodies_of_x(&env.scan(&f, &req, &o).unwrap());
        let mut want = bodies_of_x(shape);
        if matches!(predicate, PushdownExpr::And(_)) {
            rows.retain(|b| b.contains('7'));
            want.retain(|b| b.contains('7'));
        }
        // Dropped prefetches finish on the runtime.
        env.rt
            .block_on(async { tokio::time::sleep(std::time::Duration::from_secs(1)).await });
        let log = env.fault.take_get_log();
        assert_eq!(rows, want, "{predicate:?} {policy:?} {shape:?}");
        assert!(
            log.iter().all(|r| !r.head),
            "{predicate:?} {policy:?} {shape:?}: no HEAD: {log:?}"
        );
        let reads = data_reads(&log);
        for (i, a) in reads.iter().enumerate() {
            for b in &reads[..i] {
                assert!(
                    a.end <= b.start || b.end <= a.start,
                    "{predicate:?} {policy:?} {shape:?}: {a:?} was read before, in {b:?}: {reads:?}"
                );
            }
        }
    }
}

/// The prefetch list ([`Decoder::upcoming`]) never names bytes the decoder
/// already holds. With the row filter on and nothing measured yet, a row
/// group in flight lists its other chunks for prefetch; once those were
/// pushed (asked for, or taken from an earlier prefetch) listing them again
/// fetched them a second time, and the scan dropped the copy unread (the
/// 2026-12-11 trial: `Body` read twice). The decoder is driven here as
/// `ScanStream` drives it, with the list asked after every push.
#[test]
fn the_prefetch_list_never_names_bytes_already_pushed() {
    use crate::format::Step;
    for shape in [Shape::Spread, Shape::Clustered] {
        let env = Env::new();
        let (f, o) = file(&env, shape);
        let (bytes, mut decoder) = open(&env, &f, &o, &["s", "b"], RowFilterPolicy::On);
        // The ranges pushed since the last batch: what the row group in
        // flight holds.
        let mut held: Vec<Range<u64>> = Vec::new();
        let mut listed_any = false;
        let mut batches = Vec::new();
        loop {
            match decoder.step().unwrap() {
                Step::Done => break,
                Step::Batch(batch) => {
                    held.clear();
                    batches.push(batch);
                }
                Step::NeedData(ranges) => {
                    let data = ranges
                        .iter()
                        .map(|r| {
                            let (a, b) = (
                                usize::try_from(r.start).unwrap(),
                                usize::try_from(r.end).unwrap(),
                            );
                            (r.clone(), bytes.slice(a..b))
                        })
                        .collect();
                    decoder.push(data).unwrap();
                    held.extend(ranges);
                    let upcoming = decoder.upcoming(u64::MAX);
                    listed_any |= !upcoming.is_empty();
                    for u in &upcoming {
                        assert!(
                            !held.iter().any(|h| h.start <= u.start && u.end <= h.end),
                            "{shape:?}: {u:?} is listed for prefetch, but was pushed: {held:?}"
                        );
                    }
                }
            }
        }
        // The case under test: the row group in flight lists its other
        // chunk while the filter chunk is read.
        assert!(
            listed_any,
            "{shape:?}: nothing was ever listed for prefetch"
        );
        assert_eq!(
            scanned_bodies_of_x(&batches),
            bodies_of_x(shape),
            "{shape:?}"
        );
    }
}

/// With the offset indexes attached arrow-rs asks for a chunk's dictionary
/// page on its own, then the selected pages. The dictionary page the first
/// read fetched to prune by dictionary is served from what the decoder
/// holds, not read again. `k` is an integer (byte-array bounds take no part
/// in the page index), one value per page of 500 rows, and has a dictionary.
#[test]
fn a_page_read_takes_the_held_dictionary_page() {
    use arrow_array::Int32Array;
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int32Type;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let k = (0..ROWS).map(|i| Some(i32::try_from(i / 500).unwrap()));
    let b = (0..ROWS).map(|i| Some(format!("body {i} {}", "z".repeat(40))));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from_iter(k)) as ArrayRef,
            Arc::new(StringArray::from_iter(b)),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_column_dictionary_enabled("b".into(), false)
        .set_max_row_group_row_count(Some(ROWS / 4))
        .set_data_page_row_count_limit(500)
        .set_write_batch_size(500)
        .build();
    for columns in [vec!["k"], vec!["k", "b"]] {
        let env = Env::with_io_runtime();
        let f = env.put(
            "keys.parquet",
            write(std::slice::from_ref(&batch), props.clone()),
        );
        let o = env.options(&[]);
        let meta = env
            .rt
            .block_on(
                env.io
                    .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
            )
            .unwrap();
        env.fault.take_get_log();
        let mut req = ScanRequest::new(
            meta.schema(),
            columns.iter().map(|c| ColumnPath::new(*c)).collect(),
        );
        req.predicate = Some(PushdownExpr::cmp(
            ColumnPath::new("k"),
            CmpOp::Eq,
            ScalarValue::Int32(12),
        ));
        let rows: usize = env
            .scan(&f, &req, &o)
            .unwrap()
            .iter()
            .map(|b| {
                b.column(0)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .filter(|v| *v == Some(12))
                    .count()
            })
            .sum();
        env.rt
            .block_on(async { tokio::time::sleep(std::time::Duration::from_secs(1)).await });
        let reads = data_reads(&env.fault.take_get_log());
        assert_eq!(rows, 500, "{columns:?}: {reads:?}");
        for (i, a) in reads.iter().enumerate() {
            for b in &reads[..i] {
                assert!(
                    a.end <= b.start || b.end <= a.start,
                    "{columns:?}: {a:?} was read before, in {b:?}: {reads:?}"
                );
            }
        }
    }
}

/// A take (a sparse row selection) under a predicate the dictionary checks
/// but that prunes no page: `k` holds all seven values in every page, so the
/// page stage makes no decision, and the take alone attaches the offset
/// indexes (#1259 merged with main's held dictionary pages). The held
/// dictionary page is served, never fetched twice, every row returned lies
/// in the selection with its own `k`, and the rows with `k = 3` are all
/// there.
#[test]
fn a_take_under_a_dictionary_checked_predicate_reads_each_byte_once() {
    use crate::request::RowSelection;
    use arrow_array::Int32Array;
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::{Int32Type, Int64Type};
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let k = (0..ROWS).map(|i| Some(i32::try_from(i % 7).unwrap()));
    let b = (0..ROWS).map(|i| Some(format!("body {i} {}", "z".repeat(40))));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from_iter(k)) as ArrayRef,
            Arc::new(StringArray::from_iter(b)),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_column_dictionary_enabled("b".into(), false)
        .set_max_row_group_row_count(Some(ROWS / 4))
        .set_data_page_row_count_limit(500)
        .set_write_batch_size(500)
        .build();
    // Two short runs in the first row group and one in the third: a few
    // pages of 40 per column.
    let take: Vec<Range<u64>> = vec![1_000..1_010, 3_200..3_214, 11_000..11_021];
    let want: Vec<i64> = take
        .iter()
        .flat_map(Clone::clone)
        .filter(|r| r % 7 == 3)
        .map(|r| i64::try_from(r).unwrap())
        .collect();
    for columns in [vec!["k"], vec!["k", "b"]] {
        let env = Env::with_io_runtime();
        let f = env.put(
            "keys.parquet",
            write(std::slice::from_ref(&batch), props.clone()),
        );
        let o = env.options(&[]);
        let meta = env
            .rt
            .block_on(
                env.io
                    .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
            )
            .unwrap();
        env.fault.take_get_log();
        let mut req = ScanRequest::new(
            meta.schema(),
            columns.iter().map(|c| ColumnPath::new(*c)).collect(),
        );
        req.predicate = Some(PushdownExpr::cmp(
            ColumnPath::new("k"),
            CmpOp::Eq,
            ScalarValue::Int32(3),
        ));
        req.selection = Some(RowSelection::from_ranges(take.clone()));
        req.metadata_cols.row_index = true;
        let out = env.scan(&f, &req, &o).unwrap();
        env.rt
            .block_on(async { tokio::time::sleep(std::time::Duration::from_secs(1)).await });
        let reads = data_reads(&env.fault.take_get_log());
        let mut got: Vec<i64> = Vec::new();
        for b in &out {
            let ks = b.column(0).as_primitive::<Int32Type>();
            let ix = b.column(b.num_columns() - 1).as_primitive::<Int64Type>();
            for (k, i) in ks.iter().zip(ix.iter()) {
                // The predicate prunes; it is not a row filter here, so
                // other rows of the selection may come back, never a row
                // outside it.
                let i = i.unwrap();
                let at = u64::try_from(i).unwrap();
                assert!(take.iter().any(|r| r.contains(&at)), "{columns:?}: row {i}");
                assert_eq!(
                    k,
                    Some(i32::try_from(i % 7).unwrap()),
                    "{columns:?}: row {i}"
                );
                if k == Some(3) {
                    got.push(i);
                }
            }
        }
        got.sort_unstable();
        assert_eq!(got, want, "{columns:?}: {reads:?}");
        for (i, a) in reads.iter().enumerate() {
            for b in &reads[..i] {
                assert!(
                    a.end <= b.start || b.end <= a.start,
                    "{columns:?}: {a:?} was read before, in {b:?}: {reads:?}"
                );
            }
        }
    }
}

/// A dictionary page the first read fetched is joined with the rest of its
/// chunk only when that rest is small: the join copies both, and the copy is
/// not reserved. Past the cap the page is released and the chunk is fetched
/// whole, so a scan holds no unreserved copy of a large chunk. `k` (1,000
/// values, a dictionary) has one chunk of about 1.4 MiB and no page index
/// (statistics per chunk), so arrow-rs asks for the chunk in one range.
#[test]
fn a_large_chunk_is_fetched_whole_instead_of_joined_to_its_held_dictionary_page() {
    use arrow_array::Int32Array;
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int32Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::reader::FileReader as _;
    const N: usize = 1_200_000;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let k = (0..N).map(|i| Some(i32::try_from(i % 1_000).unwrap()));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from_iter(k)) as ArrayRef],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(N))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let bytes = write(&[batch], props);
    let (start, len) = parquet::file::serialized_reader::SerializedFileReader::new(
        bytes::Bytes::from(bytes.clone()),
    )
    .unwrap()
    .metadata()
    .row_group(0)
    .column(0)
    .byte_range();
    assert!(
        len > super::decode::MAX_JOINED_REST_BYTES + 4096,
        "chunk of {len} bytes"
    );
    let env = Env::with_io_runtime();
    let f = env.put("large.parquet", bytes);
    let o = env.options(&[]);
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
        )
        .unwrap();
    env.fault.take_get_log();
    let mut req = ScanRequest::new(meta.schema(), vec![ColumnPath::new("k")]);
    req.predicate = Some(PushdownExpr::cmp(
        ColumnPath::new("k"),
        CmpOp::Eq,
        ScalarValue::Int32(7),
    ));
    let batches = env.scan(&f, &req, &o).unwrap();
    let rows: usize = batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .iter()
                .filter(|v| *v == Some(7))
                .count()
        })
        .sum();
    env.rt
        .block_on(async { tokio::time::sleep(std::time::Duration::from_secs(1)).await });
    let reads = data_reads(&env.fault.take_get_log());
    assert_eq!(rows, N / 1_000, "{reads:?}");
    // The page stage's read: the dictionary page alone, at the chunk's start.
    assert!(
        reads
            .iter()
            .any(|r| r.start == start && r.end < start + len),
        "the first read fetched no dictionary page: {reads:?}"
    );
    assert!(
        reads.contains(&(start..start + len)),
        "the chunk {start}..{} was not fetched whole: {reads:?}",
        start + len
    );
}

/// A chunk whose dictionary page the first read already holds is checked
/// whole when the rest arrives: a malformed page header after the held page
/// fails the scan, and every later step, as a malformed chunk read in one
/// piece does.
#[test]
fn a_malformed_page_after_a_held_dictionary_page_fails_the_scan() {
    use crate::format::Step;
    let env = Env::new();
    let (f, o) = file(&env, Shape::Spread);
    let (bytes, mut decoder) = open(&env, &f, &o, &["s"], RowFilterPolicy::Auto);
    let mut reads = 0;
    let err = loop {
        let step = match decoder.step() {
            Ok(step) => step,
            Err(e) => break e,
        };
        match step {
            Step::Done => panic!("the scan ended without reading the malformed page"),
            Step::Batch(_) => {}
            Step::NeedData(ranges) => {
                reads += 1;
                let data = ranges
                    .iter()
                    .map(|r| {
                        let (a, b) = (
                            usize::try_from(r.start).unwrap(),
                            usize::try_from(r.end).unwrap(),
                        );
                        let mut piece = bytes.slice(a..b).to_vec();
                        // The first read is the page stage's (indexes and the
                        // dictionary page); later reads start after the held
                        // page, at a data page header: its first field (the
                        // page type) gets a varint longer than ten bytes.
                        if reads > 1 {
                            piece[0] = 0x15;
                            piece[1..12].fill(0xFF);
                        }
                        (r.clone(), bytes::Bytes::from(piece))
                    })
                    .collect();
                if let Err(e) = decoder.push(data) {
                    break e;
                }
            }
        }
    };
    assert!(reads > 1, "the chunk was never asked for");
    assert!(
        err.to_string().contains("page header is malformed"),
        "{err}"
    );
    assert!(decoder.step().is_err(), "a poisoned decoder steps on");
}

/// A file no larger than the footer's tail read is read once: the tail
/// covers the whole file, and the scan takes its column chunks from those
/// bytes (the metadata keeps them) instead of fetching them again. A later
/// statement, served from the metadata cache, reads nothing.
#[test]
fn a_file_inside_the_tail_read_is_read_once() {
    let env = Env::with_io_runtime();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(
                (0..200).map(|i| Some(if i % 10 == 0 { "x" } else { "y" })),
            )) as ArrayRef,
            Arc::new(StringArray::from_iter(
                (0..200).map(|i| Some(format!("body {i}"))),
            )),
        ],
    )
    .unwrap();
    let f = env.put(
        "small.parquet",
        write(&[batch], WriterProperties::default()),
    );
    let o = env.options(&[]);
    assert!(f.size < 64 << 10, "{} bytes is not a small file", f.size);
    for run in 0..2 {
        env.fault.take_get_log();
        let meta = env
            .rt
            .block_on(
                env.io
                    .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
            )
            .unwrap();
        let mut req = ScanRequest::new(
            meta.schema(),
            vec![ColumnPath::new("s"), ColumnPath::new("b")],
        );
        req.predicate = Some(PushdownExpr::cmp(
            ColumnPath::new("s"),
            CmpOp::Eq,
            ScalarValue::Utf8("x".to_owned()),
        ));
        let rows: usize = env
            .scan(&f, &req, &o)
            .unwrap()
            .iter()
            .map(|b| {
                b.column(0)
                    .as_string_view()
                    .iter()
                    .filter(|v| *v == Some("x"))
                    .count()
            })
            .sum();
        assert_eq!(rows, 20, "run {run}");
        env.rt
            .block_on(async { tokio::time::sleep(std::time::Duration::from_millis(200)).await });
        let log = env.fault.take_get_log();
        let reads = data_reads(&log);
        if run == 0 {
            assert_eq!(reads.len(), 1, "run {run}: {log:?}");
            assert_eq!(reads[0], 0..f.size, "run {run}: {log:?}");
        } else {
            assert!(reads.is_empty(), "run {run}: {log:?}");
        }
        assert!(log.iter().all(|r| !r.head), "run {run}: {log:?}");
    }
    // The object replaced after its bytes were read (every row now "x"): a
    // scan of the listed version reads those bytes, never the new object,
    // and asks the store for nothing.
    let replaced = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter((0..200).map(|_| Some("x")))) as ArrayRef,
            Arc::new(StringArray::from_iter(
                (0..200).map(|i| Some(format!("body {i}"))),
            )),
        ],
    )
    .unwrap();
    let newer = env.put(
        "small.parquet",
        write(&[replaced], WriterProperties::default()),
    );
    assert_ne!(newer.version, f.version, "the object was not replaced");
    env.fault.take_get_log();
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
        )
        .unwrap();
    let mut req = ScanRequest::new(
        meta.schema(),
        vec![ColumnPath::new("s"), ColumnPath::new("b")],
    );
    req.predicate = Some(PushdownExpr::cmp(
        ColumnPath::new("s"),
        CmpOp::Eq,
        ScalarValue::Utf8("x".to_owned()),
    ));
    let rows: usize = env
        .scan(&f, &req, &o)
        .unwrap()
        .iter()
        .map(|b| {
            b.column(0)
                .as_string_view()
                .iter()
                .filter(|v| *v == Some("x"))
                .count()
        })
        .sum();
    assert_eq!(rows, 20, "the replaced object was read");
    assert!(
        data_reads(&env.fault.take_get_log()).is_empty(),
        "the listed version was read again"
    );
}

/// A planning read of `s` (the first rows only, as a distinct-value sample
/// reads) keeps what it fetched; a later scan of `s` and `b` takes `s`'s
/// chunk from there and fetches only `b`'s. A scan over another version of
/// the file is not served.
#[test]
fn a_scan_takes_the_ranges_an_earlier_read_kept() {
    use crate::io::ByteRange;
    use crate::{HeldReads, ScanOptions, ScanStream};
    let env = Env::with_io_runtime();
    let (f, o) = file(&env, Shape::Spread);
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
    let reservation = || {
        let id = pool.register("scan", None);
        krishiv_memory::Reservation::new(Arc::clone(&pool), id)
    };
    let held = Arc::new(HeldReads::new(16 << 20, reservation()));
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, &f, MetadataNeeds::default(), &o),
        )
        .unwrap();
    let read = |file: &FileRef, columns: &[&str], limit: Option<u64>, serve: bool, keep: bool| {
        let mut req = ScanRequest::new(
            meta.schema(),
            columns.iter().map(|c| ColumnPath::new(*c)).collect(),
        );
        req.limit = limit;
        env.rt.block_on(async {
            let mut s = ScanStream::open(
                &env.io,
                &ParquetFormat,
                file.clone(),
                ByteRange::whole(file.size),
                &req,
                &o,
                reservation(),
                ScanOptions::default(),
            )
            .await
            .unwrap();
            if serve {
                s = s.serving_from(Arc::clone(&held));
            }
            if keep {
                s = s.recording_into(Arc::clone(&held));
            }
            let mut rows = 0;
            while let Some(b) = s.next_batch().await.unwrap() {
                rows += b.num_rows();
            }
            rows
        })
    };
    env.fault.take_get_log();
    assert!(read(&f, &["s"], Some(100), false, true) >= 100);
    let sampled = data_reads(&env.fault.take_get_log());
    assert!(held.bytes() > 0 && !sampled.is_empty());

    assert_eq!(read(&f, &["s", "b"], None, true, false), ROWS);
    let scanned = data_reads(&env.fault.take_get_log());
    assert!(!scanned.is_empty(), "b's chunk is fetched");
    for a in &scanned {
        for b in &sampled {
            assert!(
                a.end <= b.start || b.end <= a.start,
                "{a:?} read again: {b:?}"
            );
        }
    }

    // Another version of the file is fetched whole, never served.
    let mut other = f.clone();
    other.version = crate::io::VersionToken::Immutable;
    assert_eq!(read(&other, &["s"], None, true, false), ROWS);
    let again = data_reads(&env.fault.take_get_log());
    assert!(
        sampled
            .iter()
            .all(|s| again.iter().any(|a| a.start <= s.start && s.end <= a.end)),
        "{sampled:?} not read again: {again:?}"
    );
}

/// Reads `columns` of all of `file` through `io`, taking what `held` holds of it: the rows read.
fn rows_read(
    env: &Env,
    io: &crate::IoContext,
    file: &FileRef,
    o: &FormatOptions,
    columns: &[&str],
    held: Option<&Arc<crate::HeldReads>>,
) -> usize {
    use crate::io::ByteRange;
    use crate::{ScanOptions, ScanStream};
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
    let id = pool.register("scan", None);
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let req = ScanRequest::new(
        schema,
        columns.iter().map(|c| ColumnPath::new(*c)).collect(),
    );
    env.rt.block_on(async {
        let mut s = ScanStream::open(
            io,
            &ParquetFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &req,
            o,
            krishiv_memory::Reservation::new(pool, id),
            ScanOptions::default(),
        )
        .await
        .unwrap();
        if let Some(held) = held {
            s = s.serving_from(Arc::clone(held));
        }
        let mut rows = 0;
        while let Some(b) = s.next_batch().await.unwrap() {
            rows += b.num_rows();
        }
        rows
    })
}

/// The bytes of `reads`.
fn total(reads: &[Range<u64>]) -> u64 {
    reads.iter().map(|r| r.end - r.start).sum()
}

/// A query's read budget counts the data its scan takes from a whole file that an earlier read
/// (its planning, another query) left in the metadata cache, and counts once the bytes of a file
/// the query's own footer read fetched whole.
#[test]
fn a_whole_file_from_memory_counts_toward_the_read_budget_once() {
    use crate::ReadBudget;
    let env = Env::with_io_runtime();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter((0..200).map(|_| Some("x")))) as ArrayRef,
            Arc::new(StringArray::from_iter(
                (0..200).map(|i| Some(format!("body {i}"))),
            )),
        ],
    )
    .unwrap();
    let f = env.put(
        "small.parquet",
        write(&[batch], WriterProperties::default()),
    );
    let o = env.options(&[]);
    let budget = || ReadBudget::new(u64::MAX, Box::new(|_| ()));

    // The execution reads the footer itself: the whole file, charged as it arrives, and nothing
    // more for either of its two scans.
    let own = budget();
    let io = env.io.charging(Some(&own));
    env.fault.take_get_log();
    for _ in 0..2 {
        assert_eq!(rows_read(&env, &io, &f, &o, &["s", "b"], None), 200);
    }
    assert_eq!(total(&data_reads(&env.fault.take_get_log())), f.size);
    assert_eq!(own.used(), f.size);

    // A later execution asks the store for nothing and is charged the columns it takes.
    let (one, both) = (budget(), budget());
    for (b, columns) in [(&one, &["s"][..]), (&both, &["s", "b"][..])] {
        let io = env.io.charging(Some(b));
        assert_eq!(rows_read(&env, &io, &f, &o, columns, None), 200);
    }
    assert!(data_reads(&env.fault.take_get_log()).is_empty());
    assert!(
        0 < one.used() && one.used() < both.used() && both.used() < f.size,
        "{} {} of {}",
        one.used(),
        both.used(),
        f.size
    );
    // The first one is charged nothing for the others' scans.
    assert_eq!(own.used(), f.size);
}

/// The ranges a planning read kept count toward the budget of the query whose scan takes them,
/// beside what the scan fetches.
#[test]
fn held_ranges_count_toward_the_read_budget() {
    use crate::{HeldReads, ReadBudget};
    let env = Env::with_io_runtime();
    let (f, o) = file(&env, Shape::Spread);
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
    let id = pool.register("held", None);
    let held = Arc::new(HeldReads::new(
        16 << 20,
        krishiv_memory::Reservation::new(Arc::clone(&pool), id),
    ));
    // Planning caches the footer and keeps the chunk of `s`.
    assert_eq!(rows_read(&env, &env.io, &f, &o, &["s"], None), ROWS);
    let chunks = data_reads(&env.fault.take_get_log());
    let chunk = chunks.last().unwrap().clone();
    let bytes = env
        .rt
        .block_on(env.io.get_ranges(&f, std::slice::from_ref(&chunk)))
        .unwrap();
    assert!(held.keep(&f, chunk.clone(), &bytes[0]));
    env.fault.take_get_log();

    let budget = ReadBudget::new(u64::MAX, Box::new(|_| ()));
    let io = env.io.charging(Some(&budget));
    assert_eq!(rows_read(&env, &io, &f, &o, &["s", "b"], Some(&held)), ROWS);
    let fetched = total(&data_reads(&env.fault.take_get_log()));
    assert!(fetched > 0, "b's chunk is fetched");
    assert_eq!(budget.used(), fetched + (chunk.end - chunk.start));
}
