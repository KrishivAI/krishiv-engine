// SPDX-License-Identifier: Apache-2.0
//! PY-075: a write that cannot start (the path is under a file, or on a full device) fails as a
//! write, `TASK_WRITE_FAILED`, with the OS reason as its cause, never as "Reading the file".

#![cfg(test)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;

fn fail(target: &str, mode: &str) -> krishiv_common::error::KrishivError {
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("SELECT 1 AS a")
            .await?
            .write()
            .format("parquet")
            .mode(mode)
            .save(target)
            .await
    })
    .expect_err("the write cannot succeed")
}

#[test]
fn a_write_under_a_file_is_a_write_failure() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("f.csv"), b"x").unwrap();
    let target = tmp.path().join("f.csv/sub");
    for mode in ["overwrite", "append", "error", "ignore"] {
        let e = fail(target.to_str().unwrap(), mode);
        assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed, "{mode}: {e}");
        assert!(!e.to_string().contains("Reading the file"), "{mode}: {e}");
    }
}

#[test]
#[cfg(target_os = "linux")]
fn a_write_to_dev_full_is_a_write_failure() {
    let e = fail("/dev/full/x", "overwrite");
    assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed, "{e}");
}

/// Spark 3.5.9 to 4.3.0: a partition value holding NUL cannot be a directory, so the write is
/// `TASK_WRITE_FAILED` naming the output root; a NUL in a data column is written.
#[test]
fn a_partition_value_with_nul_is_a_write_failure_at_the_output_root() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let nul = "SELECT concat('a', char(0), 'b') AS p, 'x' AS v";
    let check = |e: krishiv_common::error::KrishivError, root: &str| {
        assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed, "{root}: {e}");
        let path = e
            .message_parameters()
            .iter()
            .find(|(k, _)| *k == "path")
            .map(|(_, v)| v.clone())
            .unwrap();
        assert_eq!(path, format!("file:{root}"));
    };
    for format in ["parquet", "csv", "json", "text"] {
        let target = tmp.path().join(format!("nul_{format}"));
        let target = target.to_str().unwrap();
        let e = block_on(async {
            s.sql(nul)
                .await?
                .write()
                .format(format)
                .partition_by(["p"])
                .save(target)
                .await
        })
        .expect_err(format);
        check(e, target);
    }
    let table = tmp.path().join("t");
    let location = table.to_str().unwrap();
    block_on(s.sql(&format!(
        "CREATE TABLE t (v STRING, p STRING) USING parquet PARTITIONED BY (p) LOCATION '{location}'"
    )))
    .unwrap();
    for insert in [
        "INSERT INTO t VALUES ('x', concat('a', char(0), 'b'))",
        "INSERT INTO t PARTITION (p = 'a\\0b') VALUES ('y')",
    ] {
        let e = block_on(async { s.sql(insert).await?.collect().await }).expect_err(insert);
        check(e, location);
    }
    let target = tmp.path().join("data_column");
    let target = target.to_str().unwrap();
    block_on(async { s.sql(nul).await?.write().parquet(target).await }).unwrap();
    let rows = block_on(async { s.read().parquet([target]).collect().await }).unwrap();
    let column = |name: &str| -> Vec<String> {
        rows.iter()
            .flat_map(|b| {
                let values = b.column_by_name(name).unwrap().as_string_view();
                values.iter().map(|v| v.unwrap().to_owned())
            })
            .collect()
    };
    assert_eq!(column("p"), ["a\u{0}b"]);
    assert_eq!(column("v"), ["x"]);
}
