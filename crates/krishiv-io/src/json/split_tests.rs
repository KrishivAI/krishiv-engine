// SPDX-License-Identifier: Apache-2.0
//! JSON-lines reads cut into splits: every split reads each line once, and
//! row indexes (dropped records, comment-prefixed and top-level arrays, an
//! array lost to a quoted string) count across split boundaries.

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::JsonFormat;
use super::tests::{ddl, options, read, read_split, row_indexed, rows_of, syntax_of};
use crate::format::FileFormat;
use crate::io::ByteRange;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};

#[test]
fn dropped_records_keep_their_row_index_across_splits() {
    let text = "{\"a\":0}\n{\"a\":oops}\n{\"a\":2}\n{\"a\":bad}\n{\"a\":4}\n";
    let bytes = text.as_bytes();
    let o = options(&serde_json::json!({"mode": "DROPMALFORMED"}));
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let indexes = |range: ByteRange| -> Vec<(i64, i32)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend((0..b.num_rows()).map(|i| (idx.value(i), a.value(i))));
        }
        seen
    };
    // The index is the record's place in the file, dropped records included.
    let want = vec![(0, 0), (2, 2), (4, 4)];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    let mut halves = indexes(ByteRange::new(0, 18));
    halves.extend(indexes(ByteRange::new(18, size)));
    halves.sort_unstable();
    assert_eq!(halves, want);
}

#[test]
fn only_json_white_space_hides_a_comment_only_line() {
    // Spark's parser skips space, tab, CR and LF: a vertical tab before a comment is a malformed record.
    let syntax = syntax_of(&serde_json::json!({ "allowComments": "true" }));
    assert!(super::decode::no_record(" \t\r// c", syntax));
    assert!(!super::decode::no_record("\u{b}// c", syntax));
    assert!(!super::decode::no_record("\u{0}", syntax));
}

#[test]
fn comment_prefixed_arrays_number_each_row_across_splits() {
    // With allowComments a comment before a top-level array does not hide
    // it: a split that starts later counts its rows as the main loop does.
    let text = "/* c */[{\"a\":0},{\"a\":1}]\n/* d */ []\n{\"a\":2}\n";
    let bytes = text.as_bytes();
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let o = options(&serde_json::json!({ "allowComments": "true" }));
    let indexes = |range: ByteRange| -> Vec<(i64, i32)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend((0..b.num_rows()).map(|i| (idx.value(i), a.value(i))));
        }
        seen
    };
    let want = vec![(0, 0), (1, 1), (2, 2)];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    for cut in 1..size {
        let mut halves = indexes(ByteRange::new(0, cut));
        halves.extend(indexes(ByteRange::new(cut, size)));
        halves.sort_unstable();
        assert_eq!(halves, want, "cut at {cut}");
    }
}

#[test]
fn a_large_list_column_reads_with_large_offsets() {
    // A caller's schema may hold a LargeList; it builds like a List.
    let item = Arc::new(Field::new("element", DataType::Int64, true));
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
        "xs",
        DataType::LargeList(item),
        true,
    )]));
    let o = options(&serde_json::json!({}));
    let text = "{\"xs\":[1,2]}\n{\"xs\":null}\n{\"xs\":[]}\n{\"xs\":[3]}\n";
    let got = read(text.as_bytes(), &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    let col = got[0].column(0).as_list::<i64>();
    assert_eq!(col.len(), 4);
    assert!(col.is_null(1));
    assert_eq!(col.value_offsets(), &[0, 2, 2, 2, 3]);
    let items = col.values().as_primitive::<Int64Type>();
    assert_eq!(items.values(), &[1, 2, 3]);
}

#[test]
fn top_level_arrays_number_each_row_across_splits() {
    // Each object of a top-level array is its own row with its own index; a
    // split that starts later counts the array lines before it the same way.
    let text =
        "[{\"a\":0},{\"a\":1}]\n[]\n{\"a\":2}\n[{\"a\":3},{\"a\":4},{\"a\":5}]\n[1]\n{\"a\":7}\n";
    let bytes = text.as_bytes();
    let schema = ddl("a int");
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    for mode in ["PERMISSIVE", "DROPMALFORMED"] {
        let o = options(&serde_json::json!({ "mode": mode }));
        let indexes = |range: ByteRange| -> Vec<(i64, Option<i32>)> {
            let got = read_split(bytes, &o, &req, range).expect("read");
            let mut seen = Vec::new();
            for b in &got {
                let a = b.column(0).as_primitive::<Int32Type>();
                let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
                let idx = idx.as_primitive::<Int64Type>();
                seen.extend(
                    (0..b.num_rows()).map(|i| (idx.value(i), (!a.is_null(i)).then(|| a.value(i)))),
                );
            }
            seen
        };
        let mut want: Vec<(i64, Option<i32>)> = (0..6).map(|i| (i64::from(i), Some(i))).collect();
        if mode == "PERMISSIVE" {
            want.push((6, None));
        }
        want.push((7, Some(7)));
        assert_eq!(indexes(ByteRange::new(0, size)), want, "{mode}");
        for cut in 1..size {
            let mut halves = indexes(ByteRange::new(0, cut));
            halves.extend(indexes(ByteRange::new(cut, size)));
            halves.sort_unstable();
            assert_eq!(halves, want, "{mode} cut at {cut}");
        }
    }
}

#[test]
fn an_array_lost_to_a_quoted_string_counts_one_row_across_splits() {
    // An element whose array string fails at its end parses (the quote is
    // stepped over) but the array is one malformed row: a split that starts
    // later counts it as one row too.
    let text = "{\"a\":0}\n[{\"a\":1,\"s\":{\"x\":[\"\u{1}\"]}},{\"a\":2}]\n{\"a\":3}\n";
    let bytes = text.as_bytes();
    let x = Field::new("x", DataType::Utf8View, true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("s", DataType::Struct(vec![x].into()), true),
    ]));
    let req = row_indexed(&schema);
    let size = bytes.len() as u64;
    let o = options(&serde_json::json!({}));
    let indexes = |range: ByteRange| -> Vec<(i64, Option<i32>)> {
        let got = read_split(bytes, &o, &req, range).expect("read");
        let mut seen = Vec::new();
        for b in &got {
            let a = b.column(0).as_primitive::<Int32Type>();
            let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
            let idx = idx.as_primitive::<Int64Type>();
            seen.extend(
                (0..b.num_rows()).map(|i| (idx.value(i), (!a.is_null(i)).then(|| a.value(i)))),
            );
        }
        seen
    };
    let want = vec![(0, Some(0)), (1, None), (2, Some(3))];
    assert_eq!(indexes(ByteRange::new(0, size)), want);
    for cut in 1..size {
        let mut halves = indexes(ByteRange::new(0, cut));
        halves.extend(indexes(ByteRange::new(cut, size)));
        halves.sort_unstable();
        assert_eq!(halves, want, "cut at {cut}");
    }
}

#[test]
fn splits_read_each_line_once() {
    let mut text = String::new();
    for i in 0..600 {
        if i % 11 == 0 {
            text.push('\n');
        } else if i % 13 == 0 {
            text.push_str(&format!("{{\"a\":broken{i}}}\n"));
        } else {
            text.push_str(&format!("{{\"a\":{i},\"s\":\"v{i}\"}}\n"));
        }
    }
    let bytes = text.as_bytes();
    let o = options(&serde_json::json!({}));
    let schema = ddl("a int, s string");
    let req = row_indexed(&schema);
    let whole = read(bytes, &o, &req).expect("read");
    let size = bytes.len() as u64;
    for cuts in [
        vec![0, size],
        vec![0, 7, 100, size / 2, size - 3, size],
        vec![0, 1, 2, 3, size],
    ] {
        let mut seen = Vec::new();
        for w in cuts.windows(2) {
            let got = read_split(bytes, &o, &req, ByteRange::new(w[0], w[1])).expect("read");
            for b in &got {
                let a = b.column(0).as_primitive::<Int32Type>();
                let idx = b.column_by_name(ROW_INDEX_COLUMN).expect("row index");
                let idx = idx.as_primitive::<Int64Type>();
                seen.extend(
                    (0..b.num_rows())
                        .filter(|i| !a.is_null(*i))
                        .map(|i| (idx.value(i), a.value(i))),
                );
            }
        }
        seen.sort_unstable();
        let mut want: Vec<(i64, i32)> = rows_of(&whole)
            .iter()
            .enumerate()
            .filter_map(|(n, r)| r[0].as_deref().map(|v| (n as i64, v.parse().expect("int"))))
            .collect();
        want.sort_unstable();
        assert_eq!(seen, want, "cuts {cuts:?}");
    }
    let o = options(&serde_json::json!({"multiLine": "true"}));
    let all = read(bytes, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    assert!(!all.is_empty());
    let later = read_split(
        bytes,
        &o,
        &ScanRequest::all(Arc::clone(&schema)),
        ByteRange::new(3, size),
    )
    .expect("read");
    assert!(later.is_empty());
    assert_eq!(
        JsonFormat.capabilities(&o).splittable,
        crate::format::Splittable::No
    );
    assert_eq!(
        JsonFormat
            .capabilities(&options(&serde_json::json!({})))
            .splittable,
        crate::format::Splittable::ByCodec
    );
}
