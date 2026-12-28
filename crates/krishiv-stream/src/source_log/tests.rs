// SPDX-License-Identifier: Apache-2.0
//! Tests of the source log: the entry's file form, the options that count, adoption of a taken
//! number, a gap or damage in the sequence, and the refusal of changed options.

use std::error::Error;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;

type TestResult = Result<(), Box<dyn Error>>;

const SOURCE: SourceId = SourceId(2);
const WRITER: WriterId = WriterId([1; 16]);

fn root() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q"))
}

fn entry(hash: &str, file: &str, voids: &[u64]) -> SourceLogEntry {
    SourceLogEntry {
        start_slot: 4,
        options_hash: hash.to_owned(),
        voids: voids.iter().copied().collect(),
        files: vec![FileEntry {
            path: file.to_owned(),
            size: 7,
            modified_ms: -1,
        }],
    }
}

fn text(e: &KrishivError) -> String {
    let mut out = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        out.push_str(&c.to_string());
        cause = c.source();
    }
    out
}

#[test]
fn an_entry_reads_back_and_damage_is_found() -> TestResult {
    let written = entry("h", "a", &[0, 1]);
    let mut bytes = written.encode(WRITER)?;
    assert_eq!(SourceLogEntry::decode(2, &bytes)?, written);
    // Entry 1 cannot void itself.
    assert!(SourceLogEntry::decode(1, &bytes).is_err());
    let last = bytes.len() - 3;
    bytes[last] ^= 1;
    assert!(SourceLogEntry::decode(2, &bytes).is_err_and(|e| e.is_corrupt()));
    Ok(())
}

#[test]
fn only_the_options_that_select_files_count() {
    let base = options_hash("/in", []);
    assert_eq!(
        options_hash(
            "/in",
            [
                ("maxFilesPerTrigger", "1"),
                ("maxBytesPerTrigger", "9"),
                ("latestFirst", "true"),
                ("maxFileAge", "1d"),
                ("fileNameOnly", "False"),
            ]
        ),
        base
    );
    for changed in [
        options_hash("/in2", []),
        options_hash("/in", [("pathGlobFilter", "*.csv")]),
        options_hash("/in", [("recursiveFileLookup", "true")]),
        options_hash("/in", [("modifiedAfter", "2026-01-01T00:00:00")]),
        options_hash("/in", [("modifiedBefore", "2026-01-01T00:00:00")]),
        options_hash("/in", [("fileNameOnly", "true")]),
    ] {
        assert_ne!(changed, base);
    }
    // Neither the order nor the case of the names matters.
    assert_eq!(
        options_hash("/in", [("pathGlobFilter", "x"), ("fileNameOnly", "TRUE")]),
        options_hash("/in", [("filenameonly", "true"), ("PATHGLOBFILTER", "x")])
    );
}

#[tokio::test]
async fn a_taken_number_is_adopted() -> TestResult {
    let root = root();
    let mut old = SourceLog::read(&root, SOURCE).await?;
    let mut new = old.clone();
    assert_eq!(old.next(), 0);
    assert!(old.append(&root, entry("h", "a", &[]), WRITER).await?);
    let other = WriterId([2; 16]);
    assert!(!new.append(&root, entry("h", "b", &[]), other).await?);
    assert_eq!(new.next(), 0);
    let mut new = SourceLog::read(&root, SOURCE).await?;
    assert_eq!(new, old);
    assert!(new.append(&root, entry("h", "b", &[]), other).await?);
    assert_eq!(SourceLog::read(&root, SOURCE).await?, new);
    Ok(())
}

#[tokio::test]
async fn numbers_are_ordered_as_numbers() -> TestResult {
    let root = root();
    let mut log = SourceLog::read(&root, SOURCE).await?;
    for n in 0..12 {
        assert!(
            log.append(&root, entry("h", &n.to_string(), &[]), WRITER)
                .await?
        );
    }
    assert_eq!(
        SourceLog::read(&root, SOURCE).await?.batches(),
        log.batches()
    );
    Ok(())
}

#[tokio::test]
async fn a_gap_or_a_damaged_entry_is_refused_with_its_path() -> TestResult {
    let root = root();
    let bytes = entry("h", "a", &[]).encode(WRITER)?;
    root.create("sources/2/0", bytes.clone()).await?;
    root.create("sources/2/2", bytes).await?;
    let e = SourceLog::read(&root, SOURCE).await.err().ok_or("read")?;
    assert!(text(&e).contains("sources/2/1"), "{}", text(&e));
    root.create("sources/2/1", b"junk".to_vec()).await?;
    let e = SourceLog::read(&root, SOURCE).await.err().ok_or("read")?;
    assert!(text(&e).contains("sources/2/1"), "{}", text(&e));
    Ok(())
}

#[tokio::test]
async fn unread_input_found_under_other_options_is_refused() -> TestResult {
    let root = root();
    let mut log = SourceLog::read(&root, SOURCE).await?;
    log.append(&root, entry("old", "a", &[]), WRITER).await?;
    log.append(&root, entry("old", "b", &[]), WRITER).await?;
    log.check_options("old", None, None)?;
    log.check_options("new", Some(1), None)?;
    let e = log
        .check_options("new", Some(0), None)
        .err()
        .ok_or("accepted")?;
    let message = text(&e);
    assert!(message.contains("sources/2/1"), "{message}");
    assert!(message.contains("new id"), "{message}");
    assert!(log.check_options("new", None, None).is_err());
    // A voided entry is not judged and gives no files.
    log.append(&root, entry("new", "c", &[1]), WRITER).await?;
    let mut log = SourceLog::read(&root, SOURCE).await?;
    log.check_options("new", Some(0), None)?;
    let sizes: Vec<usize> = log.batches().iter().map(Vec::len).collect();
    assert_eq!(sizes, [1, 0, 1]);
    Ok(())
}

#[tokio::test]
async fn a_rollback_voids_the_unread_entries_of_the_starts_it_undid() -> TestResult {
    let root = root();
    let mut log = SourceLog::read(&root, SOURCE).await?;
    for file in ["a", "b", "c"] {
        assert!(log.append(&root, entry("old", file, &[]), WRITER).await?);
    }
    // The entries are of the start in slot 4: a rollback there or below undid none of them.
    assert!(log.check_options("new", Some(0), Some(4)).is_err());
    let sizes: Vec<usize> = log.batches().iter().map(Vec::len).collect();
    assert_eq!(sizes, [1, 1, 1], "a refused start voids nothing");
    log.check_options("new", Some(0), Some(5))?;
    let sizes: Vec<usize> = log.batches().iter().map(Vec::len).collect();
    assert_eq!(sizes, [1, 0, 0], "the covered entry stays");

    // Another writer takes the next number. The log is read again and judged again, and the voids
    // are in the entry it creates then.
    let theirs = entry("new", "theirs", &[]).encode(WriterId([2; 16]))?;
    root.create("sources/2/3", theirs).await?;
    assert!(!log.append(&root, entry("new", "d", &[]), WRITER).await?);
    let mut log = SourceLog::read(&root, SOURCE).await?;
    log.check_options("new", Some(0), Some(5))?;
    assert!(log.append(&root, entry("new", "d", &[]), WRITER).await?);

    // They are on disk now: no rollback has to be named again.
    let mut log = SourceLog::read(&root, SOURCE).await?;
    log.check_options("new", Some(0), None)?;
    let sizes: Vec<usize> = log.batches().iter().map(Vec::len).collect();
    assert_eq!(sizes, [1, 0, 0, 1, 1]);
    Ok(())
}
