// SPDX-License-Identifier: Apache-2.0
//! What the JSON decoder holds is reserved from the query's pool before it is
//! built: a file read whole (`multiLine`) holds its bytes, the decoded text
//! and, with a corrupt column, the text shown there.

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
            ByteRange::whole(file.size),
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
        let got = scan(&rt, &sched, &file, &req, &o, &query).expect("scan");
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
        let e = scan(&rt, &sched, &file, &req, &o, &tiny.child("q", None))
            .expect_err("the pool cannot hold the text");
        assert!(
            std::iter::once(&e)
                .chain(e.causes())
                .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
            "{e}"
        );
    }
}
