// SPDX-License-Identifier: Apache-2.0
//! Runtime filters on dictionary codes through the whole scan: the rows
//! left after the filter are the same with the stage on and off, for each
//! key type, page version and codec, with NULLs and own selections; a
//! chunk the stage does not handle is read as before.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch,
    StringViewArray,
};
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::{DataType, Field, Schema};
use parquet::basic::Compression;
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder, WriterVersion};

use super::super::ParquetFormat;
use super::super::tests::{Env, write};
use super::{Runs, append_page};
use crate::request::{ColumnPath, RowLevel, RowSelection, ScanRequest};
use crate::runtime_filter::{
    FilterId, FilterSnapshot, KeyFilterBuilder, KeyFilterOptions, RuntimeFilter, ScanFilter,
};
use crate::{FileRef, FormatOptions, MetadataNeeds, ScanUnitMetrics};

const ROWS: i64 = 30_000;

/// Three row groups of 10,000 rows over a key `k` and the row number `n`.
/// The keys are `key(i)` for a number below 100 that repeats in runs of
/// `1 + i / 10_000 * 20` rows, so that the pages hold bit-packed and RLE
/// runs; every seventh is NULL when `nulls`.
fn file(
    env: &Env,
    name: &str,
    data_type: &DataType,
    nulls: bool,
    props: WriterPropertiesBuilder,
) -> FileRef {
    let numbers: Vec<Option<i64>> = (0..ROWS)
        .map(|i| {
            let run = 1 + i / 10_000 * 20;
            let v = i / run * 37 % 100;
            (!nulls || v % 7 != 0).then_some(v)
        })
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", data_type.clone(), nulls),
        Field::new("n", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            keys(&numbers, data_type),
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
        ],
    )
    .unwrap();
    env.put(name, write(&[batch], props.build()))
}

/// `numbers` as an array of `data_type`.
fn keys(numbers: &[Option<i64>], data_type: &DataType) -> ArrayRef {
    let it = numbers.iter().copied();
    match data_type {
        DataType::Int8 => Arc::new(
            it.map(|v| v.map(|v| i8::try_from(v).unwrap()))
                .collect::<Int8Array>(),
        ),
        DataType::Int16 => Arc::new(
            it.map(|v| v.map(|v| i16::try_from(v).unwrap()))
                .collect::<Int16Array>(),
        ),
        DataType::Int32 => Arc::new(
            it.map(|v| v.map(|v| i32::try_from(v).unwrap()))
                .collect::<Int32Array>(),
        ),
        DataType::Int64 => Arc::new(it.collect::<Int64Array>()),
        DataType::BinaryView => Arc::new(
            it.map(|v| v.map(|v| format!("key-{v:03}").into_bytes()))
                .collect::<BinaryViewArray>(),
        ),
        _ => Arc::new(
            it.map(|v| v.map(|v| format!("key-{v:03}")))
                .collect::<StringViewArray>(),
        ),
    }
}

fn props() -> WriterPropertiesBuilder {
    WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .set_data_page_row_count_limit(3_000)
        .set_write_batch_size(500)
        .set_dictionary_enabled(true)
}

/// A request for both columns with a final runtime filter over `members`.
fn request(env: &Env, f: &FileRef, data_type: &DataType, members: &[i64]) -> ScanRequest {
    let schema = env
        .rt
        .block_on(env.io.read_metadata(
            &ParquetFormat,
            f,
            MetadataNeeds::default(),
            &env.options(&[]),
        ))
        .unwrap()
        .schema();
    let members: Vec<Option<i64>> = members.iter().copied().map(Some).collect();
    let mut b = KeyFilterBuilder::new(data_type.clone(), KeyFilterOptions::default()).unwrap();
    b.add(&keys(&members, data_type), None).unwrap();
    let filter = Arc::new(RuntimeFilter::new(
        FilterId(1),
        ColumnPath::new("k"),
        data_type.clone(),
    ));
    filter.publish(FilterSnapshot::Final(Arc::new(b.finish())));
    let mut req = ScanRequest::new(
        Arc::clone(&schema),
        vec![ColumnPath::new("k"), ColumnPath::new("n")],
    );
    req.dynamic = vec![ScanFilter::new(filter, &schema).unwrap()];
    req
}

/// The rows of a scan that pass its runtime filter, by `n`, how many rows
/// it returned, and its counters.
fn scan(
    env: &Env,
    f: &FileRef,
    req: &ScanRequest,
    o: &FormatOptions,
) -> (Vec<i64>, usize, ScanUnitMetrics) {
    let filter = req.dynamic[0].current().unwrap();
    let (out, m) = env.scan_metered(f, req, o).unwrap();
    let mut rows = Vec::new();
    for b in &out {
        let pass = filter.evaluate(b.column(0)).unwrap();
        let n = b.column(1).as_primitive::<Int64Type>();
        rows.extend(
            (0..b.num_rows())
                .filter(|&i| pass.is_valid(i) && pass.value(i))
                .map(|i| n.value(i)),
        );
    }
    (rows, out.iter().map(RecordBatch::num_rows).sum(), m)
}

/// Checks that the stage changes no passing row and returns its counters
/// and the rows it returned.
fn same(env: &Env, f: &FileRef, req: &ScanRequest) -> (usize, ScanUnitMetrics) {
    let (off, _, m) = scan(env, f, req, &env.options(&[]));
    assert_eq!((m.units_code_filtered, m.code_rows_dropped), (0, 0));
    let (on, returned, m) = scan(env, f, req, &on(env));
    assert_eq!(on, off);
    (returned, m)
}

fn on(env: &Env) -> FormatOptions {
    env.options(&[("dictionaryCodeFilter", "true")])
}

#[test]
fn every_key_type_and_page_version_keeps_the_same_rows() {
    let env = Env::new();
    let types = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Utf8View,
        DataType::BinaryView,
    ];
    for (i, t) in types.iter().enumerate() {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for nulls in [false, true] {
                let props = props()
                    .set_writer_version(version)
                    .set_compression(Compression::SNAPPY);
                let name = format!("t{i}-{version:?}-{nulls}.parquet");
                let f = file(&env, &name, t, nulls, props);
                let req = request(&env, &f, t, &[3, 40, 41, 98]);
                let (returned, m) = same(&env, &f, &req);
                assert_eq!(m.units_code_filtered, 3, "{name}");
                assert_eq!(m.code_rows_dropped, 30_000 - returned as u64, "{name}");
                assert!((1..3_000).contains(&returned), "{name}: {returned}");
            }
        }
    }
}

#[test]
fn a_row_group_without_a_passing_row_reads_only_its_key() {
    let env = Env::new();
    let t = DataType::Int64;
    let f = file(&env, "none.parquet", &t, true, props());
    // Within the range of the keys, but NULL in the file (a multiple of 7).
    let req = request(&env, &f, &t, &[14, 49, 77]);
    // The baseline reads both columns: the row filter alone also reads only the key.
    let off = env.options(&[("lateMaterialization", "off")]);
    let (_, _, off) = scan(&env, &f, &req, &off);
    let (returned, m) = same(&env, &f, &req);
    assert_eq!(returned, 0);
    assert_eq!(m.units_pruned, 3);
    assert_eq!(m.code_rows_dropped, 30_000);
    assert!(m.bytes_pushed < off.bytes_pushed / 2, "{m:?} {off:?}");
    assert!(req.dynamic[0].filter().stats().counts().units_pruned >= 3);
}

#[test]
fn a_chunk_is_read_once() {
    let env = Env::new();
    let t = DataType::Int32;
    let f = file(&env, "once.parquet", &t, false, props());
    let req = request(&env, &f, &t, &[3, 40]);
    let (_, _, off) = scan(&env, &f, &req, &env.options(&[]));
    let (_, m) = same(&env, &f, &req);
    assert_eq!(m.units_code_filtered, 3);
    assert_eq!(m.bytes_pushed, off.bytes_pushed);
}

#[test]
fn an_own_selection_is_kept() {
    let env = Env::new();
    let t = DataType::Utf8View;
    let f = file(&env, "own.parquet", &t, false, props());
    let mut req = request(&env, &f, &t, &[3, 40]);
    req.selection = Some(RowSelection::from_ranges(
        (0..30_000).step_by(3).map(|i| i..i + 1),
    ));
    let (off, _, _) = scan(&env, &f, &req, &env.options(&[]));
    assert!(!off.is_empty() && off.iter().all(|n| n % 3 == 0));
    same(&env, &f, &req);
}

#[test]
fn a_filter_that_keeps_most_rows_turns_the_stage_off() {
    let env = Env::new();
    let t = DataType::Int64;
    let f = file(&env, "most.parquet", &t, false, props());
    let members: Vec<i64> = (0..100).filter(|v| v % 50 != 1).collect();
    let req = request(&env, &f, &t, &members);
    let (returned, m) = same(&env, &f, &req);
    assert_eq!((returned, m.units_code_filtered), (30_000, 0));
}

#[test]
fn a_chunk_with_plain_pages_is_read_as_before() {
    let env = Env::new();
    let t = DataType::Utf8View;
    for (name, props) in [
        ("plain.parquet", props().set_dictionary_enabled(false)),
        ("mixed.parquet", props().set_dictionary_page_size_limit(64)),
    ] {
        let f = file(&env, name, &t, false, props);
        let req = request(&env, &f, &t, &[3, 40]);
        let (_, m) = same(&env, &f, &req);
        assert_eq!(m.units_code_filtered, 0, "{name}");
    }
}

#[test]
fn no_row_is_dropped_when_a_filter_above_may_raise() {
    let env = Env::new();
    let t = DataType::Int64;
    let f = file(&env, "prefix.parquet", &t, false, props());
    let mut req = request(&env, &f, &t, &[3, 40]);
    req.row_level = RowLevel::Prefix(None);
    let (returned, m) = same(&env, &f, &req);
    assert_eq!((returned, m.units_code_filtered), (30_000, 0));
}

/// The bits `append_page` gives for `n` rows.
fn bits(
    levels: Option<&[u8]>,
    codes: &[u8],
    n: usize,
    pass: &[bool],
    nulls_pass: bool,
) -> Result<Vec<bool>, String> {
    let mut out = BooleanBufferBuilder::new(n);
    append_page(levels, codes, 1, n, pass, nulls_pass, &mut out).map_err(|e| e.0)?;
    Ok(out.finish().iter().collect())
}

#[test]
fn runs_and_levels_decode() {
    let pass = [true, false, true, false];
    // Width 2: an RLE run of three 1s, then eight packed codes 0..=3 twice.
    let codes = [2, 3 << 1, 1, 0b11, 0b1110_0100, 0b1110_0100];
    let want = [
        false, false, false, true, false, true, false, true, false, true, false,
    ];
    assert_eq!(bits(None, &codes, 11, &pass, false).unwrap(), want);
    // Levels 1, 1, 0, 0, 1: the NULLs take no code.
    let levels = [2 << 1, 1, 2 << 1, 0, 1 << 1, 1];
    let codes = [2, 2 << 1, 0, 1 << 1, 1];
    assert_eq!(
        bits(Some(&levels), &codes, 5, &pass, true).unwrap(),
        [true, true, true, true, false]
    );
    // A page of NULLs without a code part.
    assert_eq!(
        bits(Some(&[4 << 1, 0]), &[], 4, &pass, false).unwrap(),
        [false; 4]
    );
    // Width 0: one entry.
    assert_eq!(
        bits(None, &[0, 3 << 1], 3, &[true], false).unwrap(),
        [true; 3]
    );
}

#[test]
fn damaged_runs_are_rejected() {
    let pass = [true, false];
    for (codes, why) in [
        (&[1u8, 3 << 1, 2][..], "outside the dictionary"),
        (&[2, 0b11, 0b1110_0100, 0], "outside the dictionary"),
        (&[1, 2 << 1, 0], "past the end"),
        (&[1, 3 << 1], "past the end"),
        (&[], "past the end"),
        (&[1, 0xff, 0xff, 0xff, 0xff, 0xff, 1], "too long"),
        (&[33, 3 << 1, 0], "above 32"),
        (&[1, 0, 0, 0, 0], "past the end"),
    ] {
        let e = bits(None, codes, 3, &pass, false).unwrap_err();
        assert!(e.contains(why), "{codes:?}: {e}");
    }
    let e = bits(Some(&[3 << 1]), &[1, 3 << 1, 0], 3, &pass, false).unwrap_err();
    assert!(e.contains("past the end"), "{e}");
}

#[test]
fn packed_values_of_every_width_decode() {
    for width in 1..=32u32 {
        let max = u32::MAX >> (32 - width);
        let values: Vec<u32> = (0..16u32)
            .map(|i| i.wrapping_mul(0x9e37_79b9) & max)
            .collect();
        let mut packed = vec![0u8; 2 * width as usize];
        for (i, v) in values.iter().enumerate() {
            for b in 0..width as usize {
                if v >> b & 1 == 1 {
                    let at = i * width as usize + b;
                    packed[at / 8] |= 1 << (at % 8);
                }
            }
        }
        packed.insert(0, 2 << 1 | 1);
        let mut runs = Runs::new(&packed, width).unwrap();
        let mut got = Vec::new();
        while got.len() < 16 {
            let (v, n) = runs.next_equal(16 - got.len()).unwrap();
            got.extend(std::iter::repeat_n(v, n));
        }
        assert_eq!(got, values, "width {width}");
    }
}
