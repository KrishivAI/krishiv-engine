// SPDX-License-Identifier: Apache-2.0
//! Reads of a directory written by Spark's streaming file sink: its
//! `_spark_metadata` log names the files of the table (Spark 4.2.0
//! `MetadataLogFileIndex`).
#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::{Path, PathBuf};

use futures::executor::block_on;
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
        text.push_str(&format!(
            "\n{{\"path\":\"file://{}\",\"size\":1,\"isDir\":false,\"modificationTime\":0,\
             \"blockReplication\":1,\"blockSize\":33554432,\"action\":\"add\"}}",
            f.display()
        ));
    }
    std::fs::write(dir.join(name), text).unwrap();
}

fn ids(s: &Session, path: &Path) -> Result<Vec<i64>, String> {
    let sql = format!("SELECT id FROM parquet.`{}`", path.display());
    let df = block_on(s.sql(&sql)).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for b in block_on(df.collect()).map_err(|e| e.to_string())? {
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
fn a_logged_file_that_is_gone_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    let first = append(&s, &root, 1);
    let second = append(&s, &root, 2);
    log_batch(&root, "0", &[&first, &second]);
    std::fs::remove_file(&second).unwrap();
    let error = ids(&s, &root).unwrap_err();
    assert!(error.contains("FILE_NOT_EXIST"), "{error}");
}

#[test]
fn a_missing_batch_of_the_log_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("out");
    let s = Session::new().unwrap();
    let first = append(&s, &root, 1);
    log_batch(&root, "1", &[&first]);
    let error = ids(&s, &root).unwrap_err();
    assert!(error.contains("doesn't exist"), "{error}");
}
