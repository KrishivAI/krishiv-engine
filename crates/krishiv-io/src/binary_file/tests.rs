// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the `binaryFile` format: what a decoder asks to read.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use bytes::Bytes;
use krishiv_common::config::Config;
use object_store::path::Path;
use object_store::{ObjectStoreExt, memory::InMemory};

use super::*;
use crate::format::Step;
use crate::request::{CmpOp, ColumnPath, PushdownExpr, ScalarValue};
use crate::{IoConfig, IoScheduler, StoreId};

async fn file(size: u64) -> FileRef {
    let store = Arc::new(InMemory::new());
    let path = Path::from("d/a.bin");
    store
        .put(
            &path,
            Bytes::from(vec![7u8; usize::try_from(size).unwrap_or_default()]).into(),
        )
        .await
        .unwrap();
    let meta = store.head(&path).await.unwrap();
    FileRef::from_meta(StoreId::new("mem"), &meta)
}

async fn open(
    size: u64,
    projection: &[&str],
    predicate: Option<PushdownExpr>,
    max_length: Option<&str>,
) -> Box<dyn Decoder> {
    let f = BinaryFileFormat;
    let file = file(size).await;
    let io = IoScheduler::new(IoConfig::default()).context();
    let mut session = Config::new();
    if let Some(v) = max_length {
        session
            .set("spark.sql.sources.binaryFile.maxLength", v)
            .unwrap();
    }
    let (o, _) = OPTIONS.parse(&BTreeMap::new(), &session).unwrap();
    let mut req = ScanRequest::new(
        data_schema(),
        projection.iter().map(|c| ColumnPath::new(*c)).collect(),
    );
    req.predicate = predicate;
    let m = f
        .read_metadata(&io, &file, MetadataNeeds::default(), &o)
        .await
        .unwrap();
    let units = f
        .plan_units(m.as_ref(), &ByteRange::whole(size), &req)
        .unwrap();
    f.open(&io, m, units, &req, &o).await.unwrap()
}

#[tokio::test]
async fn a_scan_without_content_asks_for_no_bytes() {
    for projection in [&["path", "length", "modificationTime"][..], &[]] {
        let mut d = open(5, projection, None, None).await;
        let Step::Batch(b) = d.step().unwrap() else {
            panic!("expected the row without a read")
        };
        assert_eq!(b.num_rows(), 1);
        assert!(matches!(d.step().unwrap(), Step::Done));
        assert_eq!(d.metrics().bytes_pushed, 0);
    }
}

#[tokio::test]
async fn content_is_one_read_of_the_whole_file_and_is_held_until_its_batch() {
    let mut d = open(5, &["content"], None, None).await;
    let Step::NeedData(ranges) = d.step().unwrap() else {
        panic!("expected a read")
    };
    assert_eq!(ranges, vec![0..5]);
    d.push(vec![(0..5, Bytes::from_static(b"hello"))]).unwrap();
    assert_eq!(d.buffered_bytes(), 5);
    let Step::Batch(b) = d.step().unwrap() else {
        panic!("expected the row")
    };
    assert_eq!(b.column(0).as_binary_view().value(0), b"hello");
    assert_eq!(b.column(0).len(), 1);
    assert_eq!(d.buffered_bytes(), 0);
    assert!(matches!(d.step().unwrap(), Step::Done));
}

#[tokio::test]
async fn a_file_over_max_length_fails_before_any_read() {
    let mut d = open(11, &["content"], None, Some("10")).await;
    let FormatError::Failed(e) = d.step().unwrap_err() else {
        panic!("expected a classified read failure")
    };
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_2076");
    let mut d = open(10, &["content"], None, Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::NeedData(_)));
    let mut d = open(11, &["length"], None, Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::Batch(_)));
}

#[tokio::test]
async fn length_comparisons_drop_the_file_before_the_length_check() {
    let le = PushdownExpr::cmp(
        ColumnPath::new("length"),
        CmpOp::LtEq,
        ScalarValue::Int64(10),
    );
    let mut d = open(11, &["content"], Some(le), Some("10")).await;
    assert!(matches!(d.step().unwrap(), Step::Done));
}

#[test]
fn only_sparks_file_filters_drop_a_file() {
    let cmp = |c: &str, op, v| PushdownExpr::cmp(ColumnPath::new(c), op, v);
    let len = |op, v| cmp("length", op, ScalarValue::Int64(v));
    let path = cmp("path", CmpOp::Eq, ScalarValue::Utf8("x".to_owned()));
    let keeps = |p: PushdownExpr| filter::keeps(Some(&p), 20, Some(999));
    assert!(!keeps(len(CmpOp::Lt, 11)));
    assert!(!keeps(PushdownExpr::Not(Box::new(len(CmpOp::Gt, 10)))));
    assert!(!keeps(PushdownExpr::And(vec![
        len(CmpOp::Lt, 11),
        path.clone()
    ])));
    assert!(!keeps(PushdownExpr::Or(vec![
        len(CmpOp::Eq, 3),
        len(CmpOp::Eq, 10)
    ])));
    assert!(keeps(PushdownExpr::Or(vec![
        len(CmpOp::Eq, 3),
        path.clone()
    ])));
    assert!(keeps(path.clone()));
    assert!(keeps(PushdownExpr::Not(Box::new(PushdownExpr::And(vec![
        len(CmpOp::Gt, 3),
        path,
    ])))));
    assert!(keeps(PushdownExpr::In {
        column: ColumnPath::new("length"),
        values: vec![ScalarValue::Int64(3), ScalarValue::Int64(10)],
        collation: crate::request::Collation::Utf8Binary,
    }));
}

#[test]
fn a_timestamp_literal_is_compared_in_milliseconds() {
    let at = |op, micros| {
        let p = PushdownExpr::cmp(
            ColumnPath::new("modificationTime"),
            op,
            ScalarValue::TimestampMicros(micros),
        );
        filter::keeps(Some(&p), 1, Some(0))
    };
    // Spark drops this file although its time is before the literal.
    assert!(!at(CmpOp::Lt, 500));
    assert!(at(CmpOp::LtEq, 500));
    assert!(at(CmpOp::Eq, 500));
    assert!(at(CmpOp::Lt, 1000));
}

#[test]
fn writes_are_refused() {
    let (o, _) = OPTIONS.parse(&BTreeMap::new(), &Config::new()).unwrap();
    let e = BinaryFileFormat
        .check_write(&data_schema(), &o)
        .unwrap_err()
        .into_error("out");
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE"
    );
}
