// SPDX-License-Identifier: Apache-2.0
//! W2a (`research/formats/2026-12-lance-vs-tuned-parquet.md` §W2): a scan
//! with a row selection (a take, a deletion-vector scan) attaches the offset
//! indexes of its projected leaves without a pushed filter, so arrow-rs
//! fetches only the selected pages; and `_metadata.row_index` stays the row's
//! position in the file when pages are skipped.
//!
//! The files hold `k = position in the file`, so every output row's
//! `row_index` must equal its `k` (Spark's `_metadata.row_index` is the
//! 0-based row position in the file, `ParquetRowIndexUtil`).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use super::super::ParquetFormat;
use super::super::tests::{Env, write};
use crate::request::{
    CmpOp, ColumnPath, PushdownExpr, RowFilterPolicy, RowSelection, ScalarValue, ScanRequest,
};
use crate::{FileRef, FormatOptions, MetadataNeeds, ScanUnitMetrics};

const ROWS: i64 = 20_000;
const PAGE_ROWS: usize = 500;

/// `k` (the row's position), `u` (scrambled) and a wide `w`, in pages of
/// `PAGE_ROWS` rows and row groups of `group_rows` rows.
fn file(env: &Env, name: &str, group_rows: usize) -> FileRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("u", DataType::Int64, false),
        Field::new("w", DataType::Utf8, false),
    ]));
    let k = Int64Array::from_iter_values(0..ROWS);
    let u = Int64Array::from_iter_values((0..ROWS).map(|i| (i * 7919) % ROWS));
    let w = arrow_array::StringArray::from_iter_values((0..ROWS).map(|i| format!("{i:0>64}")));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(k) as ArrayRef,
            Arc::new(u) as ArrayRef,
            Arc::new(w) as ArrayRef,
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group_rows))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    env.put(name, write(&[batch], props))
}

fn request(env: &Env, f: &FileRef, o: &FormatOptions) -> ScanRequest {
    let schema = env
        .rt
        .block_on(
            env.io
                .read_metadata(&ParquetFormat, f, MetadataNeeds::default(), o),
        )
        .unwrap()
        .schema();
    ScanRequest::new(
        schema,
        vec![
            ColumnPath::new("k"),
            ColumnPath::new("u"),
            ColumnPath::new("w"),
        ],
    )
}

/// `(k, row_index)` per output row (`row_index` is `None` without the
/// metadata column), after checking `u` and `w` against `k`.
fn rows_of(out: &[RecordBatch], row_index: bool) -> Vec<(i64, Option<i64>)> {
    let mut got = Vec::new();
    for b in out {
        let k = b.column(0).as_primitive::<Int64Type>().values();
        let u = b.column(1).as_primitive::<Int64Type>().values();
        let w = string_values(b.column(2));
        let ri = row_index.then(|| b.column(3).as_primitive::<Int64Type>().values());
        for (n, &kv) in k.iter().enumerate() {
            assert_eq!(u[n], (kv * 7919) % ROWS, "u of k={kv}");
            assert_eq!(w[n], format!("{kv:0>64}"), "w of k={kv}");
            got.push((kv, ri.map(|r| r[n])));
        }
    }
    got
}

/// A string column's values, whichever string type the reader returns.
fn string_values(c: &ArrayRef) -> Vec<String> {
    match c.data_type() {
        DataType::Utf8View => c
            .as_string_view()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        DataType::LargeUtf8 => c
            .as_string::<i64>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        _ => c
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
    }
}

fn scan(
    env: &Env,
    f: &FileRef,
    page_index: bool,
    shape: impl Fn(&mut ScanRequest),
) -> (Vec<RecordBatch>, ScanUnitMetrics) {
    let o = env.options(&[("pageIndex", if page_index { "true" } else { "false" })]);
    let mut req = request(env, f, &o);
    shape(&mut req);
    env.scan_metered(f, &req, &o).unwrap()
}

fn k_between(lo: i64, hi: i64) -> PushdownExpr {
    PushdownExpr::And(vec![
        PushdownExpr::cmp(ColumnPath::new("k"), CmpOp::GtEq, ScalarValue::Int64(lo)),
        PushdownExpr::cmp(ColumnPath::new("k"), CmpOp::LtEq, ScalarValue::Int64(hi)),
    ])
}

fn positions(ranges: &[Range<u64>]) -> Vec<i64> {
    ranges
        .iter()
        .flat_map(Clone::clone)
        .map(|p| i64::try_from(p).unwrap())
        .collect()
}

/// A take of a few rows with no filter reads the selected pages only.
#[test]
fn a_selection_without_a_filter_reads_only_its_pages() {
    let env = Env::new();
    let f = file(&env, "take.parquet", 20_000);
    let take = [10..12, 15_000..15_002];
    let shape = |r: &mut ScanRequest| r.selection = Some(RowSelection::from_ranges(take.clone()));
    let (on, m_on) = scan(&env, &f, true, shape);
    let (off, m_off) = scan(&env, &f, false, shape);
    let want: Vec<(i64, Option<i64>)> = positions(&take).into_iter().map(|k| (k, None)).collect();
    assert_eq!(rows_of(&on, false), want);
    assert_eq!(rows_of(&off, false), want);
    assert!(m_on.index_bytes > 0, "{m_on:?}");
    // Two pages of 40 per column, plus the offset indexes.
    assert!(
        m_on.bytes_pushed * 8 < m_off.bytes_pushed,
        "{} vs {}",
        m_on.bytes_pushed,
        m_off.bytes_pushed
    );
}

/// The row index of a take is the row's position, with pages skipped.
#[test]
fn row_index_of_a_take_with_skipped_pages() {
    let env = Env::new();
    let f = file(&env, "take_ri.parquet", 20_000);
    let take = [0..1, 499..502, 9_999..10_001, 19_998..20_000];
    let shape = |r: &mut ScanRequest| {
        r.selection = Some(RowSelection::from_ranges(take.clone()));
        r.metadata_cols.row_index = true;
    };
    let (on, m_on) = scan(&env, &f, true, shape);
    let (off, m_off) = scan(&env, &f, false, shape);
    let want: Vec<(i64, Option<i64>)> =
        positions(&take).into_iter().map(|k| (k, Some(k))).collect();
    assert_eq!(rows_of(&on, true), want);
    assert_eq!(rows_of(&off, true), want);
    assert!(
        m_on.bytes_pushed * 4 < m_off.bytes_pushed,
        "{} vs {}",
        m_on.bytes_pushed,
        m_off.bytes_pushed
    );
}

/// A pushed filter that skips pages, with the row index asked for: the
/// page stage now runs, and each row keeps its position. With the row
/// filter on and off.
#[test]
fn row_index_under_a_filter_that_skips_pages() {
    let env = Env::new();
    let f = file(&env, "filter_ri.parquet", 20_000);
    for policy in [RowFilterPolicy::On, RowFilterPolicy::Off] {
        let shape = |r: &mut ScanRequest| {
            r.predicate = Some(k_between(9_000, 9_700));
            r.metadata_cols.row_index = true;
            r.row_filter = policy;
        };
        let (on, m_on) = scan(&env, &f, true, shape);
        let (off, m_off) = scan(&env, &f, false, shape);
        let got = rows_of(&on, true);
        assert!(got.iter().all(|(k, ri)| Some(*k) == *ri), "{policy:?}");
        assert!((9_000..=9_700).all(|k| got.iter().any(|(g, _)| *g == k)));
        assert!(rows_of(&off, true).iter().all(|(k, ri)| Some(*k) == *ri));
        assert!(m_on.pages_pruned >= 38, "{policy:?} {m_on:?}");
        assert!(
            m_on.bytes_pushed * 2 < m_off.bytes_pushed,
            "{policy:?} {} vs {}",
            m_on.bytes_pushed,
            m_off.bytes_pushed
        );
    }
}

/// Several row groups, a take touching some of them, and a filter on top:
/// positions are file-relative across groups.
#[test]
fn row_index_across_row_groups_with_a_take_and_a_filter() {
    let env = Env::new();
    let f = file(&env, "groups_ri.parquet", 5_000);
    let take = [3..5, 4_999..5_001, 12_345..12_350, 19_000..19_600];
    for filtered in [false, true] {
        let shape = |r: &mut ScanRequest| {
            r.selection = Some(RowSelection::from_ranges(take.clone()));
            r.metadata_cols.row_index = true;
            if filtered {
                r.predicate = Some(k_between(12_000, 19_100));
            }
        };
        let (on, m_on) = scan(&env, &f, true, shape);
        let (off, _) = scan(&env, &f, false, shape);
        let got = rows_of(&on, true);
        let all = rows_of(&off, true);
        // Pages the filter rules out inside the selection drop rows the
        // stage-off scan keeps for the filter above: a subset, never more.
        if filtered {
            assert!(got.iter().all(|r| all.contains(r)), "filtered");
        } else {
            assert_eq!(got, all);
        }
        assert!(got.iter().all(|(k, ri)| Some(*k) == *ri));
        assert!(all.iter().all(|(k, ri)| Some(*k) == *ri));
        let must: Vec<i64> = positions(&take)
            .into_iter()
            .filter(|k| !filtered || (12_000..=19_100).contains(k))
            .collect();
        assert!(must.iter().all(|k| got.iter().any(|(g, _)| g == k)));
        assert!(m_on.index_bytes > 0, "filtered={filtered} {m_on:?}");
    }
}

/// A deletion-vector shape: every page keeps most of its rows. Nothing
/// could be saved, so the offset indexes are not read (no round trip,
/// review of b79e8ac9a), and nothing changes.
#[test]
fn a_selection_touching_every_page_changes_no_row() {
    let env = Env::new();
    let f = file(&env, "dv.parquet", 20_000);
    let keep: Vec<Range<u64>> = (0..20_000_u64)
        .step_by(250)
        .map(|s| s + 1..s + 249)
        .collect();
    let shape = |r: &mut ScanRequest| {
        r.selection = Some(RowSelection::from_ranges(keep.clone()));
        r.metadata_cols.row_index = true;
    };
    let (on, m_on) = scan(&env, &f, true, shape);
    let (off, _) = scan(&env, &f, false, shape);
    assert_eq!(
        m_on.index_bytes, 0,
        "a dense selection reads no index {m_on:?}"
    );
    let got = rows_of(&on, true);
    assert_eq!(got, rows_of(&off, true));
    assert_eq!(got.len(), 80 * 248);
    assert!(got.iter().all(|(k, ri)| Some(*k) == *ri));
}

/// One row group with a dense selection and one with a sparse take: the
/// sparse one makes the stage read offset indexes, and then every unit with
/// a selection gets them (attached all or nothing), so the dense one is read
/// through its pages too and both keep their file positions.
#[test]
fn a_sparse_take_brings_a_dense_unit_with_it() {
    let env = Env::new();
    let f = file(&env, "mixed.parquet", 10_000);
    let mut keep: Vec<Range<u64>> = (0..10_000_u64)
        .step_by(500)
        .map(|s| s + 1..s + 500)
        .collect();
    keep.push(17_000..17_003);
    let shape = |r: &mut ScanRequest| {
        r.selection = Some(RowSelection::from_ranges(keep.clone()));
        r.metadata_cols.row_index = true;
    };
    let (on, m_on) = scan(&env, &f, true, shape);
    let (off, _) = scan(&env, &f, false, shape);
    assert!(m_on.index_bytes > 0, "{m_on:?}");
    let got = rows_of(&on, true);
    assert_eq!(got, rows_of(&off, true));
    assert_eq!(got.len(), 20 * 499 + 3);
    assert!(got.iter().all(|(k, ri)| Some(*k) == *ri));
}
