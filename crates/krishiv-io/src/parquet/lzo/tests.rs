// SPDX-License-Identifier: Apache-2.0
//! Files Spark 4.2.0 wrote with parquet-java and an LZO codec
//! (`tests/scripts/gen_parquet_lzo.py`) read as their uncompressed twins do,
//! and damaged ones are errors.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::basic::Compression;

use super::super::ParquetFormat;
use super::super::decode;
use super::super::meta::ParquetMetadata;
use super::super::tests::{Env, rows};
use super::{
    GAP, LzoChunk, PAD_OVERHEAD, decompress, length, pad, remap, rewrite, unframe, varint,
};
use crate::error::{FormatError, FormatResult};
use crate::request::{CmpOp, ColumnPath, PushdownExpr, RowFilterPolicy, ScalarValue};
use crate::{
    ByteRange, FileFormat, FileRef, FilterId, FilterSnapshot, KeyFilterBuilder, KeyFilterOptions,
    MetadataNeeds, RuntimeFilter, ScanFilter, ScanRequest, Step, UnitPlan,
};

const VARIANTS: [&str; 5] = ["v1", "v1_plain", "v2", "v2_plain", "groups"];

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/parquet/lzo")
            .join(name),
    )
    .unwrap()
}

/// What a read of a whole file did.
struct Read {
    batches: Vec<RecordBatch>,
    /// `buffered_bytes` at each request for memory alone.
    asked: Vec<usize>,
    bytes_pushed: u64,
    bytes_read: u64,
}

fn planned(
    env: &Env,
    file: &FileRef,
) -> FormatResult<(Arc<ParquetMetadata>, UnitPlan, ScanRequest)> {
    let o = env.options(&[]);
    let meta = env.rt.block_on(env.io.read_metadata(
        &ParquetFormat,
        file,
        MetadataNeeds::default(),
        &o,
    ))?;
    let req = ScanRequest::all(meta.schema());
    let units = ParquetFormat.plan_units(meta.as_ref(), &ByteRange::whole(file.size), &req)?;
    Ok((super::super::downcast(meta)?, units, req))
}

/// [`remap`] for a scan of every column.
fn remap_all(
    meta: &ParquetMetadata,
    units: &UnitPlan,
) -> FormatResult<Option<(ParquetMetadata, Vec<LzoChunk>)>> {
    let leaves: Vec<usize> = (0..meta.reader.parquet_schema().num_columns()).collect();
    remap(meta, units, &leaves)
}

fn read(env: &Env, file: &FileRef) -> FormatResult<Read> {
    read_as(env, file, &planned(env, file)?.2)
}

fn read_as(env: &Env, file: &FileRef, req: &ScanRequest) -> FormatResult<Read> {
    let o = env.options(&[]);
    let (meta, units, _) = planned(env, file)?;
    let mut d = env
        .rt
        .block_on(ParquetFormat.open(&env.io, meta, units, req, &o))?;
    let mut read = Read {
        batches: Vec::new(),
        asked: Vec::new(),
        bytes_pushed: 0,
        bytes_read: 0,
    };
    for _ in 0..100_000 {
        match d.step()? {
            Step::NeedData(ranges) => {
                if ranges.is_empty() {
                    read.asked.push(d.buffered_bytes());
                }
                let data = env.rt.block_on(env.io.get_ranges(file, &ranges))?;
                read.bytes_read += ranges.iter().map(length).sum::<u64>();
                d.push(ranges.into_iter().zip(data).collect())?;
            }
            Step::Batch(b) => read.batches.push(b),
            Step::Done => {
                read.bytes_pushed = d.metrics().bytes_pushed;
                return Ok(read);
            }
        }
    }
    panic!("the decoder neither failed nor finished")
}

fn joined(batches: &[RecordBatch]) -> RecordBatch {
    arrow_select::concat::concat_batches(&batches[0].schema(), batches).unwrap()
}

#[test]
fn lzo_files_read_as_their_uncompressed_twins() {
    let env = Env::new();
    for v in VARIANTS {
        let lzo = env.put(
            &format!("{v}.lzo.parquet"),
            fixture(&format!("{v}.lzo.parquet")),
        );
        let plain = env.put(
            &format!("{v}.parquet"),
            fixture(&format!("{v}.uncompressed.parquet")),
        );
        let got = read(&env, &lzo).unwrap();
        let want = read(&env, &plain).unwrap();
        assert_eq!(rows(&got.batches), 8000, "{v}");
        assert_eq!(joined(&got.batches), joined(&want.batches), "{v}");
        // The bytes of the file, not of the rewritten chunks.
        assert_eq!(got.bytes_pushed, got.bytes_read, "{v}");
        assert!(want.asked.is_empty(), "{v}");
    }
}

/// The driver is asked for the memory of the decompressed chunks before
/// they are made, and gets control back between chunks.
#[test]
fn memory_is_asked_for_before_chunks_are_decompressed() {
    let env = Env::new();
    let file = env.put("a.parquet", fixture("groups.lzo.parquet"));
    let (meta, units, _) = planned(&env, &file).unwrap();
    let (_, chunks) = remap_all(&meta, &units).unwrap().unwrap();
    assert!(units.units.len() > 1);
    let grown: u64 = chunks.iter().map(|c| length(&c.remapped)).sum();
    let got = read(&env, &file).unwrap();
    assert_eq!(got.asked.len(), chunks.len());
    assert!(got.asked.iter().sum::<usize>() as u64 >= grown);
}

#[test]
fn files_without_lzo_are_left_alone() {
    let env = Env::new();
    let file = env.put("a.parquet", fixture("v1.uncompressed.parquet"));
    let (meta, units, _) = planned(&env, &file).unwrap();
    assert!(remap_all(&meta, &units).unwrap().is_none());
}

/// Every other column from the uncompressed twin: only the LZO chunks move.
#[test]
fn a_file_may_mix_lzo_with_other_codecs() {
    let env = Env::new();
    let (lzo, plain) = (
        fixture("v1.lzo.parquet"),
        fixture("v1.uncompressed.parquet"),
    );
    let a = env.put("a.parquet", lzo.clone());
    let b = env.put("b.parquet", plain.clone());
    let (lzo_meta, ..) = planned(&env, &a).unwrap();
    let (plain_meta, ..) = planned(&env, &b).unwrap();
    let footer = lzo_meta.reader.metadata().as_ref().clone();
    let shift = i64::try_from(lzo.len()).unwrap();
    let rg = footer.row_group(0).clone();
    let columns: Vec<_> = rg
        .columns()
        .iter()
        .zip(plain_meta.reader.metadata().row_group(0).columns())
        .enumerate()
        .map(|(i, (l, p))| {
            let (c, by) = if i % 2 == 0 { (l, 0) } else { (p, shift) };
            c.clone()
                .into_builder()
                .set_data_page_offset(c.data_page_offset() + by)
                .set_dictionary_page_offset(c.dictionary_page_offset().map(|o| o + by))
                .set_column_index_offset(None)
                .set_column_index_length(None)
                .set_offset_index_offset(None)
                .set_offset_index_length(None)
                .build()
                .unwrap()
        })
        .collect();
    let lzo_columns = columns.len().div_ceil(2);
    let rg = rg
        .into_builder()
        .set_column_metadata(columns)
        .build()
        .unwrap();
    let footer = footer.into_builder().set_row_groups(vec![rg]).build();
    let mut mixed = [lzo, plain].concat();
    parquet::file::metadata::ParquetMetaDataWriter::new(&mut mixed, &footer)
        .finish()
        .unwrap();
    let file = env.put("mixed.parquet", mixed);
    let (meta, units, _) = planned(&env, &file).unwrap();
    let (_, chunks) = remap_all(&meta, &units).unwrap().unwrap();
    assert_eq!(chunks.len(), lzo_columns);
    assert_eq!(
        joined(&read(&env, &file).unwrap().batches),
        joined(&read(&env, &b).unwrap().batches)
    );
}

/// Only the planned units are remapped, to ranges past the end of the file
/// which do not touch.
#[test]
fn planned_chunks_move_past_the_end_of_the_file() {
    let env = Env::new();
    let file = env.put("a.parquet", fixture("groups.lzo.parquet"));
    let (meta, mut units, _) = planned(&env, &file).unwrap();
    units.units.truncate(1);
    let (moved, chunks) = remap_all(&meta, &units).unwrap().unwrap();
    let footer = moved.reader.metadata();
    assert_eq!(chunks.len(), footer.row_group(0).num_columns());
    let mut last = file.size;
    for c in &chunks {
        assert!(c.remapped.start >= last + GAP);
        assert!(c.file.end <= file.size);
        last = c.remapped.end;
    }
    assert_eq!(footer.row_group(1), meta.reader.metadata().row_group(1));
}

/// The columns a scan projects or filters on are remapped, and no other.
#[test]
fn only_the_columns_a_scan_reads_are_remapped() {
    let env = Env::new();
    let file = env.put("a.parquet", fixture("v1.lzo.parquet"));
    let (meta, units, all) = planned(&env, &file).unwrap();
    let mut req = ScanRequest::all(Arc::clone(&meta.schema));
    req.projection.truncate(1);
    let leaves = decode::read_leaves(&meta, &req);
    assert!(leaves.len() < decode::read_leaves(&meta, &all).len());
    let (moved, chunks) = remap(&meta, &units, &leaves).unwrap().unwrap();
    assert_eq!(chunks.len(), leaves.len());
    for (i, c) in moved
        .reader
        .metadata()
        .row_group(0)
        .columns()
        .iter()
        .enumerate()
    {
        let lzo = matches!(c.compression(), Compression::LZO);
        assert_eq!(lzo, !leaves.contains(&i), "column {i}");
    }
    let whole = joined(&read(&env, &file).unwrap().batches);
    let one = joined(&read_as(&env, &file, &req).unwrap().batches);
    assert_eq!(one.columns(), &whole.columns()[..1]);
}

/// A damaged chunk fails the scans that read its column, and no other.
#[test]
fn a_damaged_column_the_scan_does_not_read_is_no_error() {
    let env = Env::new();
    let mut bytes = fixture("v1.lzo.parquet");
    let good = env.put("good.parquet", bytes.clone());
    let (meta, ..) = planned(&env, &good).unwrap();
    let footer = meta.reader.metadata();
    let (start, len) = footer.row_group(0).columns().last().unwrap().byte_range();
    let (start, len) = (
        usize::try_from(start).unwrap(),
        usize::try_from(len).unwrap(),
    );
    bytes[start..start + len].fill(0xff);
    let bad = env.put("bad.parquet", bytes);
    assert!(read(&env, &bad).is_err());
    let mut req = ScanRequest::all(Arc::clone(&meta.schema));
    req.projection.truncate(1);
    assert_eq!(
        joined(&read_as(&env, &bad, &req).unwrap().batches),
        joined(&read_as(&env, &good, &req).unwrap().batches)
    );
}

/// A column read only to filter rows, by a predicate or a runtime filter, is
/// remapped with the projected ones.
#[test]
fn a_column_only_a_filter_reads_is_remapped() {
    let env = Env::new();
    let lzo = env.put("lzo.parquet", fixture("v1.lzo.parquet"));
    let plain = env.put("plain.parquet", fixture("v1.uncompressed.parquet"));
    let (meta, _, _) = planned(&env, &lzo).unwrap();
    let column = ColumnPath::new("n");
    let mut id = ScanRequest::all(Arc::clone(&meta.schema));
    id.projection.truncate(1);
    id.row_filter = RowFilterPolicy::On;

    // Keeps 13 rows, all in the last batch: a batch that keeps over 1% of its
    // rows would pass whole.
    let mut by_predicate = id.clone();
    by_predicate.predicate = Some(PushdownExpr::cmp(
        column.clone(),
        CmpOp::GtEq,
        ScalarValue::Int32(7_980),
    ));

    let filter = Arc::new(RuntimeFilter::new(FilterId(1), column, DataType::Int64));
    let mut keys = KeyFilterBuilder::new(DataType::Int64, KeyFilterOptions::default()).unwrap();
    keys.add(&Int64Array::from(vec![4_000, 4_001]), None)
        .unwrap();
    filter.publish(FilterSnapshot::Final(Arc::new(keys.finish())));
    let mut by_keys = id;
    by_keys
        .dynamic
        .push(ScanFilter::new(filter, &meta.schema).unwrap());

    // The ids whose `n` (the id, null for every third) passes each filter.
    let big = vec![
        7_981, 7_982, 7_984, 7_985, 7_987, 7_988, 7_990, 7_991, 7_993, 7_994, 7_996, 7_997, 7_999,
    ];
    for (name, req, ids) in [
        ("predicate", by_predicate, big),
        ("keys", by_keys, vec![4_000, 4_001]),
    ] {
        assert_eq!(decode::read_leaves(&meta, &req).len(), 2, "{name}");
        let read = joined(&read_as(&env, &lzo, &req).unwrap().batches);
        assert_eq!(read.num_columns(), 1, "{name}");
        let kept = read.column(0).as_any().downcast_ref::<Int64Array>();
        let mut kept = kept.unwrap().values().to_vec();
        kept.sort_unstable();
        assert_eq!(kept, ids, "{name}");
        let twin = joined(&read_as(&env, &plain, &req).unwrap().batches);
        assert_eq!(read, twin, "{name}");
    }
}

fn refused<T>(r: FormatResult<T>, reason: &str) {
    match r {
        Err(FormatError::Corrupt(e)) => assert!(e.contains(reason), "{e}"),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("accepted"),
    }
}

#[test]
fn impossible_chunks_are_refused() {
    let env = Env::new();
    let file = env.put("a.parquet", fixture("v1.lzo.parquet"));
    let (meta, units, _) = planned(&env, &file).unwrap();
    let with_second = |edit: &dyn Fn(
        parquet::file::metadata::ColumnChunkMetaDataBuilder,
        &parquet::file::metadata::ColumnChunkMetaData,
    )
        -> parquet::file::metadata::ColumnChunkMetaDataBuilder| {
        let footer = meta.reader.metadata().as_ref().clone();
        let rg = footer.row_group(0).clone();
        let mut columns = rg.columns().to_vec();
        columns[1] = edit(columns[1].clone().into_builder(), &columns[0])
            .build()
            .unwrap();
        let rg = rg
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        meta.with_footer(footer.into_builder().set_row_groups(vec![rg]).build())
            .unwrap()
    };
    let twice = with_second(&|b, first| {
        b.set_data_page_offset(first.data_page_offset())
            .set_dictionary_page_offset(first.dictionary_page_offset())
            .set_total_compressed_size(first.compressed_size())
    });
    refused(remap_all(&twice, &units), "the same byte range");
    let bomb = with_second(&|b, _| b.set_total_uncompressed_size(i64::MAX));
    refused(
        remap_all(&bomb, &units),
        "cannot make the uncompressed size",
    );
    // A scan that does not read the column does not check it.
    let (_, chunks) = remap(&bomb, &units, &[0]).unwrap().unwrap();
    assert_eq!(chunks.len(), 1);
    assert!(remap(&bomb, &units, &[]).unwrap().is_none());
    let negative = with_second(&|b, _| b.set_total_uncompressed_size(-1));
    refused(remap_all(&negative, &units), "negative");
}

/// A chunk the footer calls smaller than its pages are.
#[test]
fn pages_larger_than_the_footer_says_are_refused() {
    let data = fixture("v1.lzo.parquet");
    let env = Env::new();
    let file = env.put("a.parquet", data.clone());
    let (meta, units, _) = planned(&env, &file).unwrap();
    let (_, chunks) = remap_all(&meta, &units).unwrap().unwrap();
    for c in &chunks {
        let at = |n: u64| usize::try_from(n).unwrap();
        let raw = &data[at(c.file.start)..at(c.file.end)];
        let len = at(length(&c.remapped));
        assert_eq!(rewrite(raw, len).unwrap().len(), len);
        assert_eq!(
            rewrite(raw, 20),
            Err("its pages are larger than the footer says")
        );
        assert!(rewrite(&raw[..raw.len() - 1], len).is_err());
    }
}

/// Damaged bytes are an error or other values, never a panic, and a decoder
/// that failed stays failed.
#[test]
fn damaged_files_never_panic() {
    let env = Env::new();
    for v in ["v1", "v2"] {
        let good = fixture(&format!("{v}.lzo.parquet"));
        let mut failed = 0;
        for i in 0..150 {
            let mut bad = good.clone();
            let at = (i * 7919) % (good.len() - 8);
            bad[at] ^= 1 << (i % 8);
            let file = env.put(&format!("{v}-{i}.parquet"), bad);
            failed += usize::from(read(&env, &file).is_err());
        }
        assert!(failed > 0, "{v}");
    }
}

#[test]
fn a_failed_decoder_stays_failed() {
    let env = Env::new();
    let o = env.options(&[]);
    let file = env.put("a.parquet", fixture("v1.lzo.parquet"));
    let (meta, units, req) = planned(&env, &file).unwrap();
    let mut d = env
        .rt
        .block_on(ParquetFormat.open(&env.io, meta, units, &req, &o))
        .unwrap();
    let Step::NeedData(ranges) = d.step().unwrap() else {
        panic!("no request")
    };
    let zeros = ranges
        .into_iter()
        .map(|r| {
            let n = usize::try_from(length(&r)).unwrap();
            (r, Bytes::from(vec![0xff; n]))
        })
        .collect();
    d.push(zeros).unwrap();
    // Without the driver's grant nothing is decompressed.
    for _ in 0..2 {
        assert!(matches!(d.step().unwrap(), Step::NeedData(r) if r.is_empty()));
    }
    d.push(Vec::new()).unwrap();
    assert!(d.step().is_err());
    refused(d.step(), "failed earlier");
}

/// `data` as one LZO1X block of literals (19 to 272 bytes).
fn literals(data: &[u8]) -> Vec<u8> {
    let mut out = vec![0, u8::try_from(data.len() - 18).unwrap()];
    out.extend_from_slice(data);
    out.extend_from_slice(&[0x11, 0, 0]);
    out
}

fn framed(block: usize, chunks: &[&[u8]]) -> Vec<u8> {
    let mut out = u32::try_from(block).unwrap().to_be_bytes().to_vec();
    for c in chunks {
        let packed = literals(c);
        out.extend_from_slice(&u32::try_from(packed.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&packed);
    }
    out
}

#[test]
fn blocks_and_chunks_of_a_page_are_joined() {
    let data: Vec<u8> = (0..150).collect();
    let mut src = framed(100, &[&data[..40], &data[40..100]]);
    src.extend(framed(50, &[&data[100..]]));
    let run = |src: &[u8], want: usize| {
        let mut out = vec![7];
        unframe(src, want, &mut Vec::new(), &mut out).map(|()| out.split_off(1))
    };
    let mut one = Vec::new();
    decompress(&literals(&data), 150, &mut one).unwrap();
    assert_eq!(one, data);
    assert_eq!(run(&src, 150).unwrap(), data);
    assert_eq!(run(&[], 0).unwrap(), Vec::<u8>::new());
    // Blocks of no bytes at the end hold nothing.
    assert_eq!(run(&[0; 4], 0).unwrap(), Vec::<u8>::new());
    assert_eq!(run(&[&src[..], &[0; 8]].concat(), 150).unwrap(), data);
    assert_eq!(run(&[0; 3], 0), Err("bytes after the last block of a page"));
    assert_eq!(run(&src, 100), Err("bytes after the last block of a page"));
    assert_eq!(run(&src, 120), Err("a block larger than its page"));
    assert_eq!(run(&src, 151), Err("a page that ends inside a block"));
    assert_eq!(
        run(&src[..60], 150),
        Err("a block past the end of its page")
    );
    assert_eq!(run(&[0; 8], 5), Err("a page smaller than its header says"));
    // A chunk of more bytes than its block has left.
    let over = framed(30, &[&data[..40]]);
    assert_eq!(run(&over, 30), Err("a block does not decompress"));
    // An empty chunk would never fill its block.
    let empty = [0, 0, 0, 5, 0, 0, 0, 3, 0x11, 0, 0];
    assert!(run(&empty, 5).is_err());
}

#[test]
fn padding_fills_a_chunk_or_is_refused() {
    let mut full = vec![1; 10];
    pad(&mut full, 10).unwrap();
    assert_eq!(full.len(), 10);
    for left in 1..PAD_OVERHEAD {
        assert!(pad(&mut vec![1; 10], 10 + left).is_err());
    }
    for left in [PAD_OVERHEAD, 16, 100, 70_000] {
        let mut out = vec![1; 10];
        pad(&mut out, 10 + left).unwrap();
        assert_eq!(out.len(), 10 + left);
        let header = super::super::thrift_guard::page_header(&out[10..], &mut 0, 1024).unwrap();
        assert_eq!(header.len, left);
        assert_eq!(header.compressed, 0);
    }
}

#[test]
fn sizes_are_zigzag_varints() {
    for (n, want) in [
        (0, vec![0]),
        (63, vec![126]),
        (64, vec![0x80, 1]),
        (300, vec![0xd8, 4]),
    ] {
        let mut out = Vec::new();
        varint(n, &mut out);
        assert_eq!(out, want);
    }
}
