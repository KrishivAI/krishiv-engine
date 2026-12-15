// SPDX-License-Identifier: Apache-2.0
//! What the JSON decoder holds is reserved from the query's pool before it is
//! built: a file read whole (`multiLine`) holds its bytes, the decoded text
//! and, with a corrupt column, the text shown there; a line holds its bytes,
//! its text and, when the text has marks, the raw text of the record; both
//! also hold the value tree parsed from the text (`tree_size`).

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};

use super::JsonFormat;
use super::tests::{ddl, in_memory_file, options, rows_of};
use crate::csv::charset_tests::utf16;
use crate::io::{ByteRange, IoScheduler};
use crate::request::ScanRequest;
use crate::{FileRef, ScanOptions, ScanStream};

/// Scans `file` whole with a reservation from `pool`.
fn scan(
    rt: &tokio::runtime::Runtime,
    sched: &Arc<IoScheduler>,
    file: &FileRef,
    split: ByteRange,
    req: &ScanRequest,
    o: &crate::options::FormatOptions,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<arrow_array::RecordBatch>, krishiv_common::error::KrishivError> {
    rt.block_on(async {
        let id = pool.register("scan", None);
        let mut s = ScanStream::open(
            &sched.context(),
            &JsonFormat,
            file.clone(),
            split,
            req,
            o,
            Reservation::new(Arc::clone(pool), id),
            ScanOptions::default(),
        )
        .await?;
        let mut out = Vec::new();
        while let Some(b) = s.next_batch().await? {
            out.push(b);
        }
        Ok(out)
    })
}

/// A file read whole reserves its bytes, its decoded text and the shown text
/// before they are built (review of #1140: only a malformed file's text was
/// reserved), and a pool that cannot hold them refuses the scan.
#[test]
fn a_file_read_whole_reserves_its_decoded_and_shown_text() {
    let long = "x".repeat(1 << 20);
    let doc = format!("{{\"a\":1,\"b\":\"{long}\"}}");
    let cases = [
        // UTF-8: the bytes and the decoded text; the corrupt column shows
        // the decoded text itself.
        (
            doc.clone().into_bytes(),
            "",
            2 * doc.len(),
            "a bigint, b string, _corrupt_record string",
        ),
        // UTF-16LE: the bytes, the decoded text, and the bytes read as UTF-8
        // for the corrupt column.
        (
            utf16(&doc, true, false),
            "UTF-16LE",
            2 * doc.len() + doc.len() + 2 * doc.len(),
            "a bigint, b string, _corrupt_record string",
        ),
        // Without a corrupt column nothing is shown.
        (
            utf16(&doc, true, false),
            "UTF-16LE",
            2 * doc.len() + doc.len(),
            "a bigint, b string",
        ),
    ];
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    for (bytes, encoding, held, columns) in cases {
        let mut map = serde_json::json!({"multiLine": "true"});
        if !encoding.is_empty() {
            map["encoding"] = encoding.into();
        }
        let o = options(&map);
        let req = ScanRequest::all(ddl(columns));
        let (sched, file) = in_memory_file(&bytes, "f.json");
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let got = scan(
            &rt,
            &sched,
            &file,
            ByteRange::whole(file.size),
            &req,
            &o,
            &query,
        )
        .expect("scan");
        let rows = rows_of(&got);
        assert_eq!(rows.len(), 1, "{encoding} {columns}");
        assert_eq!(rows[0][1].as_deref(), Some(long.as_str()));
        assert!(
            query.peak_reserved() >= held,
            "{encoding} {columns}: {} < {held}",
            query.peak_reserved()
        );
        assert_eq!(query.reserved(), 0, "everything is released");
        // A pool that holds the bytes but not the text refuses the scan.
        let tiny = TreePool::new(&MemoryConfig {
            limit: Some(bytes.len() + (held - bytes.len()) / 2),
            ..MemoryConfig::default()
        });
        let e = scan(
            &rt,
            &sched,
            &file,
            ByteRange::whole(file.size),
            &req,
            &o,
            &tiny.child("q", None),
        )
        .expect_err("the pool cannot hold the text");
        assert!(
            std::iter::once(&e)
                .chain(e.causes())
                .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
            "{e}"
        );
    }
}

/// A line reserves its bytes, its text and the raw text built beside a
/// marked text before they are built (follow-up of #1140: a line reserved
/// nothing), in the main reader and in the reader of the rows before a split
/// (`_metadata.row_index`); a pool that cannot hold them refuses the scan.
#[test]
fn a_line_reserves_its_text_before_it_is_built() {
    let long = "x".repeat(1 << 20);
    // Malformed UTF-8 without an `encoding`: the text with its marks and
    // the record's raw text are both built.
    let mut line = format!("{{\"a\":2,\"b\":\"{long}").into_bytes();
    line.extend_from_slice(b"\xFF\"}");
    let mut bytes = b"{\"a\":1}\n".to_vec();
    bytes.extend_from_slice(&line);
    bytes.extend_from_slice(b"\n{\"a\":3}\n");
    // Bytes, text and raw text, each about the line's length.
    let held = 3 * line.len();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let o = options(&serde_json::json!({}));
    let (sched, file) = in_memory_file(&bytes, "f.json");
    let mut indexed = ScanRequest::all(ddl("a bigint, _corrupt_record string"));
    indexed.metadata_cols.row_index = true;
    // The whole file, and a split whose prefix reader reads the
    // long line (it starts at byte 8, before the split; the split reads only
    // the last line).
    let runs = [
        (
            ScanRequest::all(ddl("a bigint, _corrupt_record string")),
            ByteRange::whole(file.size),
            3,
        ),
        (indexed, ByteRange::new(9, file.size), 1),
    ];
    for (req, split, rows) in runs {
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let got = scan(&rt, &sched, &file, split, &req, &o, &query).expect("scan");
        assert_eq!(rows_of(&got).len(), rows, "{split:?}");
        assert!(
            query.peak_reserved() >= held,
            "{split:?}: {} < {held}",
            query.peak_reserved()
        );
        assert_eq!(query.reserved(), 0, "everything is released");
        let tiny = TreePool::new(&MemoryConfig {
            limit: Some(2 * line.len()),
            ..MemoryConfig::default()
        });
        let e = scan(&rt, &sched, &file, split, &req, &o, &tiny.child("q", None))
            .expect_err("the pool cannot hold the line's text");
        assert!(
            std::iter::once(&e)
                .chain(e.causes())
                .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
            "{split:?}: {e}"
        );
    }
}

/// Under `timeParserPolicy=EXCEPTION` a line also reserves what a second reading of it holds (`moved.rs`), when a
/// date or timestamp is read: the tokens of every value, read or not (CodeRabbit on #1248).
#[test]
fn a_line_reserves_its_second_reading_under_exception() {
    let line = format!(
        "{{\"d\":\"01/02/2020\",\"b\":[{}1],\"a\":2}}",
        "1,".repeat(100_000)
    );
    let bytes = format!("{line}\n").into_bytes();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let (sched, file) = in_memory_file(&bytes, "f.json");
    let peak = |schema: &str, policy: &str| {
        let o = options(&serde_json::json!({
            "dateFormat": "dd/MM/yyyy",
            "spark.sql.legacy.timeParserPolicy": policy,
        }));
        let query = TreePool::new(&MemoryConfig::default()).child("q", None);
        let req = ScanRequest::all(ddl(schema));
        let split = ByteRange::whole(file.size);
        let got = scan(&rt, &sched, &file, split, &req, &o, &query).expect("scan");
        assert_eq!(rows_of(&got).len(), 1);
        assert_eq!(query.reserved(), 0, "everything is released");
        query.peak_reserved()
    };
    let dated = "d date, a bigint";
    let corrected = peak(dated, "CORRECTED");
    let second = super::moved::size(100_000, line.len());
    assert!(second > 8 * line.len(), "{second}");
    let exception = peak(dated, "EXCEPTION");
    assert!(
        exception >= corrected + second,
        "{exception} < {corrected} + {second}"
    );
    assert_eq!(peak("a bigint", "EXCEPTION"), peak("a bigint", "CORRECTED"));
}

/// A line also reserves the value tree parsed from it (CodeRabbit on
/// #1167): `[1,1,...]` builds a node per two bytes, so a pool that holds
/// the line's bytes and text but not its tree refuses the scan.
#[test]
fn a_line_reserves_its_value_tree_before_it_is_built() {
    let line = format!("{{\"b\":[{}1],\"a\":2}}", "1,".repeat(100_000));
    let bytes = format!("{{\"a\":1}}\n{line}\n{{\"a\":3}}\n").into_bytes();
    let tree = super::tree_size::tree_size(
        super::tests::syntax_of(&serde_json::json!({})),
        crate::text::Charset::Utf8,
        line.as_bytes(),
        line.len(),
    );
    assert!(tree > 8 * line.len(), "the tree outweighs the text: {tree}");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let o = options(&serde_json::json!({}));
    let (sched, file) = in_memory_file(&bytes, "f.json");
    let req = ScanRequest::all(ddl("a bigint"));
    let split = ByteRange::whole(file.size);
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let got = scan(&rt, &sched, &file, split, &req, &o, &query).expect("scan");
    assert_eq!(rows_of(&got).len(), 3);
    assert!(
        query.peak_reserved() >= tree,
        "{} < {tree}",
        query.peak_reserved()
    );
    assert_eq!(query.reserved(), 0, "everything is released");
    let tiny = TreePool::new(&MemoryConfig {
        limit: Some(4 * line.len()),
        ..MemoryConfig::default()
    });
    let e = scan(&rt, &sched, &file, split, &req, &o, &tiny.child("q", None))
        .expect_err("the pool cannot hold the line's tree");
    assert!(
        std::iter::once(&e)
            .chain(e.causes())
            .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
        "{e}"
    );
}
