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

/// Scans no column of `file` (`count()`) with `extra` options under a pool
/// of `limit` bytes; the number of rows read.
fn bare_count(
    rt: &tokio::runtime::Runtime,
    sched: &Arc<IoScheduler>,
    file: &FileRef,
    extra: &serde_json::Value,
    limit: usize,
) -> Result<usize, krishiv_common::error::KrishivError> {
    let o = options(extra);
    let req = ScanRequest::new(ddl("a int, b string"), Vec::new());
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let pool = root.child("q", None);
    rt.block_on(async {
        let id = pool.register("scan", None);
        let mut s = ScanStream::open(
            &sched.context(),
            &CsvFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &req,
            &o,
            Reservation::new(Arc::clone(&pool), id),
            ScanOptions::default(),
        )
        .await?;
        let mut rows = 0;
        while let Some(b) = s.next_batch().await? {
            rows += b.num_rows();
        }
        Ok(rows)
    })
}

/// A bare scan (`count()`) builds no text or tokens from a line, so it
/// reserves only the line; with a non-ASCII comment character it decodes
/// each line to look for it, and reserves that text too.
#[test]
fn a_bare_scan_reserves_only_what_it_builds() {
    let line = format!("2,{}\n", "x".repeat(4 << 20));
    let bytes = format!("1,a\n{line}3,c\n").into_bytes();
    let (sched, file) = in_memory_file(&bytes, "f.csv");
    let rt = runtime();
    // The reader holds up to twice the line while it spans reads.
    let limit = 7 * line.len() / 2;
    let rows = bare_count(&rt, &sched, &file, &serde_json::json!({}), limit)
        .expect("a bare scan holds the line and the reader's bytes");
    assert_eq!(rows, 3);
    let e = bare_count(
        &rt,
        &sched,
        &file,
        &serde_json::json!({"comment": "§"}),
        limit,
    )
    .expect_err("the decoded text does not fit");
    assert!(refused(&e), "{e}");
}

/// A line of empty fields builds a token slot per field, far more than its
/// text: inference and a scan reserve the slots before tokenizing.
#[test]
fn token_slots_of_empty_fields_are_reserved() {
    let fields = 1 << 20;
    let line = format!("{}\n", ",".repeat(fields - 1));
    let (sched, file) = in_memory_file(line.as_bytes(), "f.csv");
    let extra = serde_json::json!({"maxColumns": (2 * fields).to_string()});
    let slots = fields * size_of::<super::tokenizer::Token>();
    let rt = runtime();
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    let o = options(
        &serde_json::json!({"inferSchema": "true", "maxColumns": (2 * fields).to_string()}),
    );
    let schema = rt
        .block_on(CsvFormat.infer_schema(&io, std::slice::from_ref(&file), &o))
        .map_err(|e| e.into_error("f.csv"))
        .expect("infer");
    assert_eq!(schema.fields().len(), fields);
    assert!(query.peak_reserved() >= slots, "{}", query.peak_reserved());
    assert_eq!(query.reserved(), 0, "everything is released");
    // A scan of a narrow schema grows its token vector to the line's fields.
    let o = options(&extra);
    let req = ScanRequest::all(ddl("a string"));
    let pool = root.child("s", None);
    let id = pool.register("scan", None);
    rt.block_on(async {
        let mut s = ScanStream::open(
            &sched.context(),
            &CsvFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &req,
            &o,
            Reservation::new(Arc::clone(&pool), id),
            ScanOptions::default(),
        )
        .await
        .expect("open");
        while s.next_batch().await.expect("scan").is_some() {}
    });
    assert!(pool.peak_reserved() >= slots, "{}", pool.peak_reserved());
    assert_eq!(pool.reserved(), 0, "everything is released");
}

/// A comment line is dropped before it is tokenized, so a scan and
/// inference reserve no token slots for it: a comment of a million commas
/// reads in a pool far smaller than those slots would be.
#[test]
fn a_comment_line_reserves_no_token_slots() {
    let fields = 1 << 20;
    let comment = format!("#{}\n", ",".repeat(fields - 1));
    let bytes = format!("1,a\n{comment}2,b\n").into_bytes();
    let (sched, file) = in_memory_file(&bytes, "f.csv");
    let extra = serde_json::json!({"comment": "#", "maxColumns": (2 * fields).to_string()});
    let slots = fields * size_of::<super::tokenizer::Token>();
    // The reader holds the line while it spans reads; the line room is its text.
    let limit = 8 * comment.len();
    assert!(limit < slots, "the slots alone would not fit");
    let rt = runtime();
    let rows = bare_count(&rt, &sched, &file, &extra, usize::MAX).expect("count");
    assert_eq!(rows, 2);
    // A scan of both columns tokenizes the data lines only.
    let o = options(&extra);
    let req = ScanRequest::all(ddl("a int, b string"));
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let pool = root.child("s", None);
    let id = pool.register("scan", None);
    let rows = rt.block_on(async {
        let mut s = ScanStream::open(
            &sched.context(),
            &CsvFormat,
            file.clone(),
            ByteRange::whole(file.size),
            &req,
            &o,
            Reservation::new(Arc::clone(&pool), id),
            ScanOptions::default(),
        )
        .await
        .expect("open");
        let mut rows = 0;
        while let Some(b) = s
            .next_batch()
            .await
            .expect("the comment's slots are not reserved")
        {
            rows += b.num_rows();
        }
        rows
    });
    assert_eq!(rows, 2);
    assert_eq!(pool.reserved(), 0, "everything is released");
    // Inference skips the comment the same way.
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    let o = options(&serde_json::json!({
        "inferSchema": "true", "comment": "#", "maxColumns": (2 * fields).to_string()
    }));
    let schema = rt
        .block_on(CsvFormat.infer_schema(&io, std::slice::from_ref(&file), &o))
        .map_err(|e| e.into_error("f.csv"))
        .expect("the comment's slots are not reserved in inference");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(query.reserved(), 0, "everything is released");
}

/// What tokenizing `line` holds beside its bytes: the decoded copy (none
/// for valid UTF-8), the token vector and each token's buffer.
fn held(copy: usize, tokens: &[super::tokenizer::Token], slots: usize) -> usize {
    let text: usize = tokens.iter().flatten().map(String::capacity).sum();
    copy + text + slots * size_of::<super::tokenizer::Token>()
}

/// A first UTF-8 line's byte order mark is dropped in place: the line's
/// text is its own buffer, as [`super::decode::line_built`] reserves it (no
/// decoded copy), however long a comment follows the mark.
#[test]
fn a_byte_order_mark_is_dropped_in_place() {
    let line = [&b"\xEF\xBB\xBF#"[..], &b"c".repeat(1 << 20)].concat();
    let at = line.as_ptr();
    let text = super::decode::line_text(crate::text::Charset::Utf8, line, true);
    assert_eq!(text.as_ptr(), at, "no copy");
    assert_eq!(text.len(), 1 + (1 << 20));
    assert!(text.starts_with('#'));
}

/// A value past `maxColumns` is built before the full token vector refuses
/// it: with one column and a 1 MiB `emptyValue`, `"",""` holds two copies of
/// it at once, and a scan and inference reserve both.
#[test]
fn a_value_past_max_columns_is_reserved() {
    let empty = "e".repeat(1 << 20);
    let extra = serde_json::json!({"emptyValue": empty, "maxColumns": "1"});
    let o = super::options::CsvOptions::new(&options(&extra), false).expect("options");
    let bytes = b"\"\",\"\"";
    let tok = super::tokenizer::Tokenizer::new(o.syntax.clone());
    let mut tokens = Vec::new();
    assert!(tok.record("\"\",\"\"", 0, &mut tokens).is_err());
    let both = 2 * empty.len();
    let scan = super::decode::line_built(&o, bytes, 1);
    assert!(scan >= both, "{scan} reserved");
    let infer = super::infer::sampled_built(&o, bytes, 0);
    assert!(infer >= both, "{infer} reserved");
}

/// A line's reservation covers what its tokens hold: a quoted value built a
/// character at a time sits in a buffer grown by doubling, and malformed
/// UTF-8 is decoded as Java does (an encoded surrogate is one U+FFFD).
#[test]
fn a_line_reserves_the_buffers_its_tokens_grow() {
    let field = (1 << 20) + 1;
    let empties = 100_000;
    let long_empty = "e".repeat(32);
    let cases: Vec<(serde_json::Value, Vec<u8>)> = vec![
        (
            serde_json::json!({}),
            format!("\"{}\",1", "x".repeat(field)).into_bytes(),
        ),
        (
            serde_json::json!({}),
            format!("\"{}\",1", "a\"\"".repeat(field / 3)).into_bytes(),
        ),
        (
            serde_json::json!({}),
            [
                &b"\""[..],
                &b"\xed\xa0\x80".repeat(field / 3),
                b"\",",
                &b"\xed\xa0\x80".repeat(field / 3),
            ]
            .concat(),
        ),
        // Each empty quoted value is a clone of `emptyValue`, longer than
        // the 3 bytes the value takes in the line.
        (
            serde_json::json!({"emptyValue": long_empty, "maxColumns": (2 * empties).to_string()}),
            vec!["\"\""; empties].join(",").into_bytes(),
        ),
    ];
    for (extra, bytes) in cases {
        let o = super::options::CsvOptions::new(&options(&extra), false).expect("options");
        let tok = super::tokenizer::Tokenizer::new(o.syntax.clone());
        let copied = std::str::from_utf8(&bytes).is_err();
        let line = o.charset.decode(&bytes).into_owned();
        let mut tokens = Vec::with_capacity(2);
        tok.record(&line, 0, &mut tokens).expect("record");
        // A scan copies only malformed UTF-8; inference always decodes.
        let held_scan = held(
            if copied { line.capacity() } else { 0 },
            &tokens,
            tokens.capacity(),
        );
        let reserved = super::decode::line_built(&o, &bytes, 2);
        assert!(
            held_scan <= reserved,
            "{extra}: {held_scan} held, {reserved} reserved"
        );
        let held_infer = held(line.capacity(), &tokens, tokens.capacity());
        let reserved = super::infer::sampled_built(&o, &bytes, 0);
        assert!(
            held_infer <= reserved,
            "{extra}: {held_infer} held, {reserved} reserved"
        );
    }
}

/// Inference keeps its token vector from line to line: a long line after a
/// wide one is reserved with the slots the vector kept.
#[test]
fn a_sampled_line_reserves_the_slots_kept_from_earlier_lines() {
    let wide = ",".repeat(1 << 16).into_bytes();
    let long = format!("\"{}\"", "x".repeat(1 << 20)).into_bytes();
    let o = super::options::CsvOptions::new(
        &options(&serde_json::json!({"maxColumns": "100000"})),
        false,
    )
    .expect("options");
    let tok = super::tokenizer::Tokenizer::new(o.syntax.clone());
    let mut tokens = Vec::new();
    let mut room = 0;
    for bytes in [wide, long] {
        room = room.max(bytes.len() + super::infer::sampled_built(&o, &bytes, tokens.capacity()));
        let line = o.charset.decode(&bytes).into_owned();
        tokens.clear();
        tok.record(&line, 0, &mut tokens).expect("record");
        let held = bytes.len() + held(line.capacity(), &tokens, tokens.capacity());
        assert!(held <= room, "{held} held, {room} reserved");
    }
}
