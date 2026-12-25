// SPDX-License-Identifier: Apache-2.0
//! A query whose listed files are replaced before it returned a row reads the new ones
//! (AUDIT-G22): the first run of a frame reads the files its analysis listed, so the tests swap
//! the files between `sql` and `collect`.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::{Path, PathBuf};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::{DataFrame, Session};

/// A directory `t` of Parquet files that a test fills and empties by hand.
struct Table {
    root: tempfile::TempDir,
}

impl Table {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("t")).unwrap();
        Self { root }
    }

    fn dir(&self) -> PathBuf {
        self.root.path().join("t")
    }

    /// Writes the rows of `query` as the one file `name`.
    fn put(&self, name: &str, query: &str) {
        let staged = self.root.path().join("staged");
        let writer = Session::new().unwrap();
        let sql = format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet {query}",
            staged.display()
        );
        block_on(async { writer.sql(&sql).await?.collect().await }).unwrap();
        let files = parquet_files(&staged);
        assert_eq!(files.len(), 1, "{files:?}");
        std::fs::rename(&files[0], self.dir().join(name)).unwrap();
    }

    fn remove(&self, name: &str) {
        std::fs::remove_file(self.dir().join(name)).unwrap();
    }

    fn frame(&self, s: &Session, select: &str) -> DataFrame {
        let sql = format!("SELECT {select} FROM parquet.`{}`", self.dir().display());
        block_on(s.sql(&sql)).unwrap()
    }
}

/// A session whose footer reads do not cover the file: a small file read whole with its footer is
/// kept in memory and answers the query after it was deleted.
fn reader() -> Session {
    Session::builder()
        .config("krishiv.io.footerReadBytes", "64")
        .build()
        .unwrap()
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .collect()
}

/// The rows of a frame of one `BIGINT` column, sorted.
fn longs(df: &DataFrame) -> Result<Vec<i64>, KrishivError> {
    let mut out = Vec::new();
    for b in block_on(df.collect())? {
        let column = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        out.extend(column.iter().map(Option::unwrap));
    }
    out.sort_unstable();
    Ok(out)
}

#[test]
fn a_query_reads_the_files_that_replaced_the_listed_ones() {
    let t = Table::new();
    t.put("old.parquet", "SELECT id AS v FROM range(0, 3, 1, 1)");
    let s = reader();
    let df = t.frame(&s, "v");
    t.put("new.parquet", "SELECT id AS v FROM range(10, 12, 1, 1)");
    t.remove("old.parquet");
    assert_eq!(longs(&df).unwrap(), [10, 11]);
}

/// `count(*)` is answered from the files' footers, which are read before the run has a stream.
#[test]
fn a_count_counts_the_files_that_replaced_the_listed_ones() {
    let t = Table::new();
    t.put("a.parquet", "SELECT id AS v FROM range(0, 3, 1, 1)");
    t.put("b.parquet", "SELECT id AS v FROM range(0, 4, 1, 1)");
    let s = reader();
    let df = t.frame(&s, "count(*)");
    t.put("c.parquet", "SELECT id AS v FROM range(0, 5, 1, 1)");
    t.remove("a.parquet");
    t.remove("b.parquet");
    assert_eq!(longs(&df).unwrap(), [5]);
}

/// The caller was given the first schema, so files of another one do not answer the query.
#[test]
fn files_of_another_type_are_not_read_in_place_of_the_listed_ones() {
    for select in ["v", "max(v)"] {
        let t = Table::new();
        t.put("old.parquet", "SELECT id AS v FROM range(0, 3, 1, 1)");
        let s = reader();
        let df = t.frame(&s, select);
        t.put("new.parquet", "SELECT 'x' AS v FROM range(0, 3, 1, 1)");
        t.remove("old.parquet");
        let e = longs(&df).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileFileNotExist);
        assert!(e.to_string().contains("old.parquet"), "{select}: {e}");
    }
}

#[test]
fn a_dropped_directory_is_reported_by_the_file_the_query_lost() {
    for select in ["v", "count(*)"] {
        let t = Table::new();
        t.put("a.parquet", "SELECT id AS v FROM range(0, 3, 1, 1)");
        t.put("b.parquet", "SELECT id AS v FROM range(0, 3, 1, 1)");
        let s = reader();
        let df = t.frame(&s, select);
        std::fs::remove_dir_all(t.dir()).unwrap();
        let e = longs(&df).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileFileNotExist,
            "{select}: {e}"
        );
        assert!(e.to_string().contains(".parquet"), "{select}: {e}");
    }
}
