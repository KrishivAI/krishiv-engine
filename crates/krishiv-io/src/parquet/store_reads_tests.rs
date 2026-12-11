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

/// The bounded ranges of the data GETs in `log` (HEADs and the footer's
/// reads are checked apart).
fn data_reads(log: &[GetRecord]) -> Vec<Range<u64>> {
    log.iter()
        .filter(|r| !r.head)
        .filter_map(|r| match &r.range {
            Some(GetRange::Bounded(b)) => Some(b.clone()),
            _ => None,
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
        // Dropped prefetches finish on the runtime.
        env.rt
            .block_on(async { tokio::time::sleep(std::time::Duration::from_secs(1)).await });
        let log = env.fault.take_get_log();
        let want = match (shape, predicate) {
            (Shape::Spread, PushdownExpr::And(_)) => (0..ROWS)
                .filter(|i| i.is_multiple_of(100) && format!("body {i}").contains('7'))
                .count(),
            (Shape::Spread, _) => ROWS / 100,
            (Shape::Clustered, PushdownExpr::And(_)) => (6_000..6_400)
                .filter(|i| format!("body {i}").contains('7'))
                .count(),
            (Shape::Clustered, _) => 400,
        };
        assert!(
            rows >= want,
            "{predicate:?} {policy:?} {shape:?}: {rows} x rows, at least {want} expected"
        );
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
    use crate::format::{Decoder, Step};
    use crate::io::ByteRange;
    for shape in [Shape::Spread, Shape::Clustered] {
        let env = Env::new();
        let (f, o) = file(&env, shape);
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
        req.row_filter = RowFilterPolicy::On;
        let units = crate::FileFormat::plan_units(
            &ParquetFormat,
            meta.as_ref(),
            &ByteRange::whole(f.size),
            &req,
        )
        .unwrap();
        let mut decoder: Box<dyn Decoder> = env
            .rt
            .block_on(crate::FileFormat::open(
                &ParquetFormat,
                &env.io,
                Arc::clone(&meta),
                units,
                &req,
                &o,
            ))
            .unwrap();
        // The ranges pushed since the last batch: what the row group in
        // flight holds.
        let mut held: Vec<Range<u64>> = Vec::new();
        let mut listed_any = false;
        loop {
            match decoder.step().unwrap() {
                Step::Done => break,
                Step::Batch(_) => held.clear(),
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
    }
}
