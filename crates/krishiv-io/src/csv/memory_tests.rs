// SPDX-License-Identifier: Apache-2.0
//! A CSV line is reserved from the query's pool with its text and tokens
//! before they are built: in a scan (the main reader and the reader of the
//! rows before a split) and in schema inference (the first line and the
//! sampled lines).

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};

use super::CsvFormat;
use super::tests::{ddl, in_memory_file, options, rows_of};
use crate::format::FileFormat;
use crate::io::{ByteRange, IoScheduler};
use crate::request::ScanRequest;
use crate::{FileRef, ScanOptions, ScanStream};

/// Scans `split` of `file` with a reservation from `pool`.
fn scan(
    rt: &tokio::runtime::Runtime,
    sched: &Arc<IoScheduler>,
    file: &FileRef,
    split: ByteRange,
    req: &ScanRequest,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<arrow_array::RecordBatch>, krishiv_common::error::KrishivError> {
    let o = options(&serde_json::json!({}));
    rt.block_on(async {
        let id = pool.register("scan", None);
        let mut s = ScanStream::open(
            &sched.context(),
            &CsvFormat,
            file.clone(),
            split,
            req,
            &o,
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

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
}

fn refused(e: &krishiv_common::error::KrishivError) -> bool {
    std::iter::once(e)
        .chain(e.causes())
        .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory)
}

/// A long line past one read: its bytes, text and tokens are reserved
/// before they are built (a line reserved nothing), in the main reader and
/// in the reader of the rows before a split (`_metadata.row_index`).
#[test]
fn a_scanned_line_reserves_its_text_and_tokens() {
    let line = format!("2,{}\n", "x".repeat(4 << 20));
    let bytes = format!("1,a\n{line}3,c\n").into_bytes();
    let (sched, file) = in_memory_file(&bytes, "f.csv");
    let mut indexed = ScanRequest::all(ddl("a int, b string"));
    indexed.metadata_cols.row_index = true;
    // The whole file, and a split whose prefix reader reads the long line
    // (it starts at byte 4, before the split; the split reads the last line).
    let runs = [
        (
            ScanRequest::all(ddl("a int, b string")),
            ByteRange::whole(file.size),
            3,
        ),
        (indexed, ByteRange::new(5, file.size), 1),
    ];
    let rt = runtime();
    for (req, split, rows) in runs {
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let got = scan(&rt, &sched, &file, split, &req, &query).expect("scan");
        assert_eq!(rows_of(&got).len(), rows, "{split:?}");
        // The reader's bytes, and the line with its text and tokens.
        assert!(
            query.peak_reserved() >= 4 * line.len(),
            "{split:?}: {}",
            query.peak_reserved()
        );
        assert_eq!(query.reserved(), 0, "everything is released");
        let tiny = TreePool::new(&MemoryConfig {
            limit: Some(3 * line.len()),
            ..MemoryConfig::default()
        });
        let e = scan(&rt, &sched, &file, split, &req, &tiny.child("q", None))
            .expect_err("the pool cannot hold the line's text");
        assert!(refused(&e), "{split:?}: {e}");
    }
}

/// Inference reserves the first line with its text, and each sampled line
/// with its text and tokens, before building them.
#[test]
fn inference_reserves_a_line_before_it_is_built() {
    let line = format!("2,{}\n", "x".repeat(4 << 20));
    let (sched, file) = in_memory_file(line.as_bytes(), "f.csv");
    let o = options(&serde_json::json!({"inferSchema": "true"}));
    let rt = runtime();
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    let schema = rt
        .block_on(CsvFormat.infer_schema(&io, std::slice::from_ref(&file), &o))
        .map_err(|e| e.into_error("f.csv"))
        .expect("infer");
    assert_eq!(schema.fields().len(), 2);
    assert!(
        query.peak_reserved() >= 4 * line.len(),
        "{}",
        query.peak_reserved()
    );
    assert_eq!(query.reserved(), 0, "everything is released");
    let tiny = TreePool::new(&MemoryConfig {
        limit: Some(3 * line.len()),
        ..MemoryConfig::default()
    });
    let io = sched.context().with_memory(tiny.child("q", None));
    let e = rt
        .block_on(CsvFormat.infer_schema(&io, std::slice::from_ref(&file), &o))
        .expect_err("the pool cannot hold the line's text")
        .into_error("f.csv");
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
}
