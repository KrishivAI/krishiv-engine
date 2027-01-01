// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::input_files` (Spark's `Dataset.inputFiles`).
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::{DataFrame, Session};

fn sql(s: &Session, q: &str) -> DataFrame {
    block_on(s.sql(q)).unwrap()
}

/// Writes `n` as one Parquet file into the directory `name` (which holds a space) of `dir`.
fn write(s: &Session, dir: &std::path::Path, name: &str, n: i32) -> String {
    let path = dir.join(name).to_str().unwrap().to_owned();
    let q = format!("INSERT OVERWRITE DIRECTORY '{path}' USING parquet SELECT {n} AS id");
    block_on(sql(s, &q).collect()).unwrap();
    path
}

#[test]
fn lists_each_file_once_as_input_file_name_prints_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let a = write(&s, dir.path(), "a b", 1);
    let b = write(&s, dir.path(), "c", 2);
    let read = |p: &str| format!("SELECT id FROM parquet.`{p}`");
    let union = format!("{0} UNION ALL {1} UNION ALL {0}", read(&a), read(&b));
    let mut files = block_on(sql(&s, &union).input_files()).unwrap();
    files.sort();
    assert_eq!(files.len(), 2, "{files:?}");
    assert!(files[0].starts_with("file:///"), "{files:?}");
    assert!(files[0].contains("/a%20b/"), "{files:?}");
    // The same text as the function's.
    let shown = format!(
        "SELECT count(*) AS n FROM parquet.`{a}` WHERE input_file_name() = '{}'",
        files[0]
    );
    let rows = block_on(sql(&s, &shown).collect()).unwrap();
    let n = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
        rows[0].column(0).as_ref(),
    );
    assert_eq!(n.value(0), 1);
}

#[test]
fn a_filter_prunes_no_file_and_a_cached_frame_has_none() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let a = write(&s, dir.path(), "a", 1);
    let df = sql(&s, &format!("SELECT id FROM parquet.`{a}` WHERE id > 5"));
    assert_eq!(block_on(df.input_files()).unwrap().len(), 1);
    assert!(block_on(df.cache().input_files()).unwrap().is_empty());
}

#[test]
fn a_frame_without_files_has_none() {
    let s = Session::new().unwrap();
    assert!(
        block_on(sql(&s, "SELECT * FROM range(3)").input_files())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_file_no_reader_can_open_is_still_listed() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let a = write(&s, dir.path(), "a", 1);
    // Without Krishiv's commit log the directory is a plain one: every data file in it is read.
    std::fs::remove_dir_all(std::path::Path::new(&a).join("_krishiv_log")).unwrap();
    std::fs::write(std::path::Path::new(&a).join("z.parquet"), b"not parquet").unwrap();
    let ddl = format!("CREATE TABLE t (id INT) USING parquet LOCATION '{a}'");
    block_on(sql(&s, &ddl).collect()).unwrap();
    let files = block_on(sql(&s, "SELECT id FROM t").input_files()).unwrap();
    assert_eq!(files.len(), 2, "{files:?}");
}
