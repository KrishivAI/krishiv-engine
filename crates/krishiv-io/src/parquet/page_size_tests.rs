// SPDX-License-Identifier: Apache-2.0
//! The page guard's size checks (`thrift_guard::check_pages`) through the
//! decoder: a page whose declared size its bytes cannot make is refused with
//! the guard's reason before arrow-rs allocates it, and the pages real
//! writers make (v1 and v2, every codec) still read.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

use super::ParquetFormat;
use super::tests::{Env, rows, write};
use crate::error::FormatError;
use crate::{ByteRange, FileFormat, FileRef, MetadataNeeds, ScanRequest};

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/parquet/corrupt")
            .join(name),
    )
    .unwrap()
}

/// Drives a `ParquetDecoder` over the whole of `file` and returns the error
/// it stops with, before the scan reduces it to an error class.
fn decoder_error(env: &Env, file: &FileRef) -> FormatError {
    let o = env.options(&[]);
    let meta = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, file, MetadataNeeds::default(), &o),
        )
        .unwrap();
    let req = ScanRequest::all(meta.schema());
    let units = ParquetFormat
        .plan_units(meta.as_ref(), &ByteRange::whole(file.size), &req)
        .unwrap();
    let pm = super::downcast(Arc::clone(&meta)).unwrap();
    let mut d = super::decode::ParquetDecoder::new(&pm, &units, &req, &o).unwrap();
    for _ in 0..256 {
        match crate::Decoder::step(&mut d) {
            Ok(crate::Step::NeedData(ranges)) => {
                let data = env.rt.block_on(env.io.get_ranges(file, &ranges)).unwrap();
                if let Err(e) = crate::Decoder::push(&mut d, ranges.into_iter().zip(data).collect())
                {
                    return e;
                }
            }
            Ok(crate::Step::Done) => panic!("the decoder read the file"),
            Ok(_) => {}
            Err(e) => return e,
        }
    }
    panic!("the decoder neither failed nor finished")
}

/// A fuzzer-found file (nightly 2026-12-13, 33 KB) whose first page header
/// declares 1,922,591,308 uncompressed bytes: arrow-rs allocated and zeroed
/// them before decompressing. The same file with the chunks' codec set to
/// Brotli (no ratio bounds it: the page is decompressed and measured) and to
/// Zstandard (`fuzz/regressions/parquet_read/oom-bec4d7a5bb54ff0f-*`). The
/// decoder fails with the guard's own reason, so it is the guard that
/// refuses the page (arrow-rs would fail too, but after the allocation).
#[test]
fn a_page_size_past_what_its_bytes_decompress_to_is_refused_by_the_guard() {
    let env = Env::new();
    for (name, reason) in [
        (
            "page-size-past-codec.parquet",
            "a page larger than its compressed bytes can decompress to",
        ),
        (
            "page-size-past-codec-zstd.parquet",
            "a page larger than its compressed bytes can decompress to",
        ),
        (
            "page-size-past-codec-brotli.parquet",
            "a page whose compressed bytes do not decompress to its size",
        ),
    ] {
        let file = env.put(name, fixture(name));
        match decoder_error(&env, &file) {
            FormatError::Corrupt(why) => assert_eq!(
                why,
                format!("a page header is malformed: {reason}"),
                "{name}"
            ),
            other => panic!("{name}: {other:?}"),
        }
        let o = env.options(&[]);
        let meta = env
            .rt
            .block_on(
                env.io
                    .read_metadata(&ParquetFormat, &file, MetadataNeeds::default(), &o),
            )
            .unwrap();
        let e = env
            .scan(&file, &ScanRequest::all(meta.schema()), &o)
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{name}");
    }
}

/// What arrow-rs writes reads back under every codec, with v1 and v2 data
/// pages (v2 keeps its level bytes uncompressed in front of the data), with
/// and without dictionaries: the guard refuses no real page.
#[test]
fn pages_real_writers_make_pass_the_guard() {
    let env = Env::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let n = 20_000_i64;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter(
                (0..n).map(|i| (i % 7 != 0).then_some(i / 3)),
            )),
            Arc::new(StringArray::from_iter((0..n).map(|i| {
                (i % 5 != 0).then(|| format!("value {} {}", i % 100, "x".repeat(40)))
            }))),
        ],
    )
    .unwrap();
    for codec in [
        Compression::SNAPPY,
        Compression::LZ4_RAW,
        Compression::GZIP(GzipLevel::default()),
        Compression::ZSTD(ZstdLevel::default()),
        Compression::BROTLI(BrotliLevel::default()),
    ] {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dictionary in [true, false] {
                let props = WriterProperties::builder()
                    .set_compression(codec)
                    .set_writer_version(version)
                    .set_dictionary_enabled(dictionary)
                    .set_data_page_row_count_limit(3000)
                    .build();
                let name = format!("{codec:?}-{version:?}-{dictionary}.parquet");
                let file = env.put(&name, write(std::slice::from_ref(&batch), props));
                let o = env.options(&[]);
                let meta = env
                    .rt
                    .block_on(env.io.read_metadata(
                        &ParquetFormat,
                        &file,
                        MetadataNeeds::default(),
                        &o,
                    ))
                    .unwrap();
                let out = env
                    .scan(&file, &ScanRequest::all(meta.schema()), &o)
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(rows(&out), 20_000, "{name}");
            }
        }
    }
}

/// The decoding estimate of a row group that converts variants (pushed
/// extractions, whole-variant reads) holds one more batch than a plain read:
/// `finish` builds the converted columns beside the decoded ones.
#[test]
fn a_row_group_that_converts_variants_reserves_a_second_batch() {
    let strings = StringArray::from_iter_values((0..1000).map(|i| format!("{i:0>200}")));
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(strings)]).unwrap();
    let bytes = bytes::Bytes::from(write(&[batch], WriterProperties::builder().build()));
    let meta = parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .unwrap();
    let rg = meta.row_group(0);
    let plain = super::decode::decode_bytes(rg, &[0], false);
    let converting = super::decode::decode_bytes(rg, &[0], true);
    // plain = one page + one batch (1000 rows fit a batch, so it is the
    // whole column); converting adds that batch again
    let unc = usize::try_from(rg.column(0).uncompressed_size()).unwrap();
    assert_eq!(converting - plain, unc / 1000 * 1000);
    assert!(converting > plain);
}
