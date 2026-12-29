// SPDX-License-Identifier: Apache-2.0
//! Reads of a directory written by Spark's streaming file sink: its
//! `_spark_metadata` log names the files of the table (Spark 4.2.0
//! `MetadataLogFileIndex`).
#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::{Path, PathBuf};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::uri_path;
use krishiv_session::Session;

/// The data files under `root`, sorted.
fn data_files(root: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect();
    out.sort();
    out
}

/// Writes one file holding `id` into `root` and returns it.
fn append(s: &Session, root: &Path, id: i32) -> PathBuf {
    let before = if root.exists() {
        data_files(root)
    } else {
        Vec::new()
    };
    // These files stand for the sink's own: no commit protocol of the batch writer's.
    s.conf()
        .set("krishiv.sql.files.commitProtocol", "NONE")
        .unwrap();
    let df = block_on(s.sql(&format!("SELECT CAST({id} AS BIGINT) AS id"))).unwrap();
    block_on(df.write().mode("append").parquet(root.to_str().unwrap())).unwrap();
    let mut new = data_files(root);
    new.retain(|f| !before.contains(f));
    assert_eq!(new.len(), 1);
    new.remove(0)
}

fn log_batch(root: &Path, name: &str, files: &[&Path]) {
    let dir = root.join("_spark_metadata");
    std::fs::create_dir_all(&dir).unwrap();
    let mut text = String::from("v1");
    for f in files {
        let entry = serde_json::json!({
            "path": format!("file://{}", uri_path(&f.display().to_string())),
            "size": 1, "isDir": false, "modificationTime": 0,
            "blockReplication": 1, "blockSize": 33_554_432, "action": "add",
        });
        text.push_str(&format!("\n{entry}"));
    }
    std::fs::write(dir.join(name), text).unwrap();
}

fn ids(s: &Session, path: &Path) -> Result<Vec<i64>, KrishivError> {
    let sql = format!("SELECT id FROM parquet.`{}`", path.display());
    let df = block_on(s.sql(&sql))?;
    let mut out = Vec::new();
    for b in block_on(df.collect())? {
        let c = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        out.extend(c.iter().map(Option::unwrap));
    }
    out.sort_unstable();
    Ok(out)
}

#[test]
fn only_the_files_the_sink_log_names_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    let first = append(&s, &root, 1);
    append(&s, &root, 2);
    let third = append(&s, &root, 3);
    log_batch(&root, "0", &[&first]);
    log_batch(&root, "1", &[&third]);
    assert_eq!(ids(&s, &root).unwrap(), [1, 3]);

    s.conf()
        .set("spark.sql.streaming.fileStreamSink.ignoreMetadata", "true")
        .unwrap();
    assert_eq!(ids(&s, &root).unwrap(), [1, 2, 3]);
}

#[test]
fn an_ordinary_file_named_as_the_log_directory_is_not_a_log() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    append(&s, &root, 1);
    std::fs::write(root.join("_spark_metadata"), "not a log").unwrap();
    assert_eq!(ids(&s, &root).unwrap(), [1]);
}

#[test]
fn a_logged_file_that_is_gone_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    let first = append(&s, &root, 1);
    let second = append(&s, &root, 2);
    log_batch(&root, "0", &[&first, &second]);
    std::fs::remove_file(&second).unwrap();
    let error = ids(&s, &root).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::FailedReadFileFileNotExist,
        "{error}"
    );

    s.conf()
        .set("spark.sql.files.ignoreMissingFiles", "true")
        .unwrap();
    assert_eq!(ids(&s, &root).unwrap(), [1]);
}

#[test]
fn a_missing_batch_of_the_log_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    let first = append(&s, &root, 1);
    log_batch(&root, "1", &[&first]);
    let error = ids(&s, &root).unwrap_err();
    let missing = "/_spark_metadata/0 doesn't exist (latestId: 1, compactInterval: 10)";
    assert_eq!(error.error_class(), ErrorClass::InternalError, "{error}");
    assert!(error.to_string().contains(missing), "{error}");
}

/// A directory a Spark 4.2.0 stream wrote, with a compacted log and a data file the log does
/// not list (`tests/fixtures/spark-4.2.0/streaming-sink/generate.py`). The expected ids are
/// Spark's own reads of it.
#[test]
fn a_directory_written_by_spark_reads_as_spark_reads_it() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/streaming-sink/out");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let log = root.join("_spark_metadata");
    std::fs::create_dir_all(&log).unwrap();
    for data in data_files(&fixture) {
        std::fs::copy(&data, root.join(data.file_name().unwrap())).unwrap();
    }
    // The log names files by the path the generator wrote them at.
    let written_at = "file:///work/out";
    let here = format!("file://{}", uri_path(&root.display().to_string()));
    for entry in std::fs::read_dir(fixture.join("_spark_metadata")).unwrap() {
        let entry = entry.unwrap();
        let text = std::fs::read_to_string(entry.path()).unwrap();
        assert!(text.contains(written_at));
        std::fs::write(log.join(entry.file_name()), text.replace(written_at, &here)).unwrap();
    }
    let s = Session::new().unwrap();
    assert_eq!(ids(&s, &root).unwrap(), [0, 1, 2, 3]);
    s.conf()
        .set("spark.sql.streaming.fileStreamSink.ignoreMetadata", "true")
        .unwrap();
    assert_eq!(ids(&s, &root).unwrap(), [0, 1, 2, 3, 3]);
}
