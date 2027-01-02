// SPDX-License-Identifier: Apache-2.0
//! Paimon tables read through a session with `PaimonFormat` registered: tables written by paimon-spark on
//! Spark 4.1 (the connector's fixtures), by path in the `DataFrame` API and in SQL, at an older
//! snapshot, what a read refuses, and saves by path as paimon-spark 2.1.1 does them.
#![cfg(test)]

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_paimon::PaimonFormat;
use krishiv_session::Session;

fn session() -> Session {
    Session::builder()
        .table_format(Arc::new(PaimonFormat))
        .build()
        .unwrap()
}

/// The folder of the fixture table `name`; reading it writes nothing.
fn table(name: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/spark-4.1.db")
        .join(name)
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

/// The one row of BIGINTs `sql` gives.
fn row(s: &Session, sql: &str) -> Result<Vec<i64>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    assert_eq!(batch.num_rows(), 1);
    Ok(batch
        .columns()
        .iter()
        .map(|c| c.as_primitive::<Int64Type>().value(0))
        .collect())
}

fn rows(s: &Session, options: &[(&str, &str)]) -> Result<usize, KrishivError> {
    let mut reader = s.read().format("paimon");
    for (key, value) in options {
        reader = reader.option(key, value);
    }
    let batches = block_on(reader.load([&table("pk")]).collect())?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

#[test]
fn sql_reads_append_and_primary_key_tables() {
    let s = session();
    let pk = table("pk");
    let app = table("app");
    let dv = table("dv");
    for (sql, expected) in [
        (
            format!("SELECT count(*), sum(CAST(id AS BIGINT)) FROM paimon.`{app}`"),
            vec![1500, 1_124_250],
        ),
        (
            format!("SELECT count(*), sum(CAST(k AS BIGINT)) FROM paimon.`{pk}`"),
            vec![1100, 714_450],
        ),
        (
            format!("SELECT count(*), sum(CAST(k AS BIGINT)) FROM paimon.`{dv}`"),
            vec![1200, 719_400],
        ),
        (
            format!("SELECT count(*) FROM paimon.`{app}` a JOIN paimon.`{app}` b ON a.id = b.id"),
            vec![1500],
        ),
    ] {
        assert_eq!(row(&s, &sql).unwrap(), expected, "{sql}");
    }
}

#[test]
fn a_filter_in_the_query_gives_the_rows_a_filter_after_the_read_gives() {
    let s = session();
    let app = table("app");
    let pushed = format!("SELECT count(*) FROM paimon.`{app}` WHERE id < 100");
    let after = format!("SELECT count_if(id < 100) FROM paimon.`{app}`");
    assert_eq!(row(&s, &pushed).unwrap(), [100]);
    assert_eq!(row(&s, &after).unwrap(), [100]);
}

#[test]
fn an_option_names_an_older_snapshot() {
    let s = session();
    assert_eq!(rows(&s, &[]).unwrap(), 1100);
    assert_eq!(rows(&s, &[("scan.snapshot-id", "1")]).unwrap(), 1000);
}

#[test]
fn a_snapshot_the_table_lacks_and_two_at_once_are_errors() {
    let s = session();
    for (options, class) in [
        (
            &[("scan.snapshot-id", "99")][..],
            ErrorClass::KrishivTimeTravelNotFound,
        ),
        (
            &[("scan.snapshot-id", "0")],
            ErrorClass::KrishivInvalidFormatOptionValue,
        ),
        (
            &[("scan.snapshot-id", "1"), ("scan.tag-name", "t")],
            ErrorClass::MultipleTimeTravelSpec,
        ),
    ] {
        let e = rows(&s, options).unwrap_err();
        assert_eq!(e.error_class(), class, "{options:?}: {e}");
    }
}

#[test]
fn a_schema_of_the_users_and_a_folder_without_a_table_are_refused() {
    let s = session();
    let e = block_on(
        s.read()
            .format("paimon")
            .schema_ddl("id INT")
            .unwrap()
            .load([&table("app")])
            .collect(),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    let empty = tempfile::tempdir().unwrap();
    let path = empty.path().to_string_lossy().into_owned();
    let e = block_on(s.read().format("paimon").load([&path]).collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::PathNotFound, "{e}");
}

/// A copy of the fixture table `name` that a test may write to, and the folder that holds it.
fn writable(name: &str) -> (tempfile::TempDir, String) {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let to = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), &to).unwrap();
            }
        }
    }
    let folder = tempfile::tempdir().unwrap();
    let to = folder.path().canonicalize().unwrap().join(name);
    copy(Path::new(&table(name)), &to);
    (folder, to.to_string_lossy().into_owned())
}

/// Saves the rows of `sql` to the table in the folder `path`.
fn save(
    s: &Session,
    sql: &str,
    path: &str,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<(), KrishivError> {
    block_on(async {
        let mut writer = s.sql(sql).await?.write().format("paimon").mode(mode);
        for (key, value) in options {
            writer = writer.option(key, value);
        }
        writer.save(path).await.map(|_| ())
    })
}

/// The row count and the sum of the keys of the copy of `pk` at `path`.
fn keys(s: &Session, path: &str) -> Vec<i64> {
    let sql = format!("SELECT count(*), sum(CAST(k AS BIGINT)) FROM paimon.`{path}`");
    row(s, &sql).unwrap()
}

/// One row of `pk`'s types whose key no fixture row has.
const NEW_ROW: &str = "SELECT 5000 AS k, 'new' AS v, 7L AS n";

#[test]
fn append_adds_rows_and_replaces_those_with_the_same_key() {
    let s = session();
    let (_folder, path) = writable("pk");
    save(&s, NEW_ROW, &path, "append", &[]).unwrap();
    assert_eq!(keys(&s, &path), [1101, 719_450]);
    save(&s, "SELECT 5000, 'newer', 8L", &path, "append", &[]).unwrap();
    assert_eq!(keys(&s, &path), [1101, 719_450]);
    let n = format!("SELECT n FROM paimon.`{path}` WHERE k = 5000 AND v = 'newer'");
    assert_eq!(row(&s, &n).unwrap(), [8]);
}

#[test]
fn overwrite_replaces_the_whole_table_whatever_the_partition_mode() {
    let s = session();
    let (_folder, path) = writable("app");
    let one = "SELECT 1, 'a', CAST(1 AS DECIMAL(12,2)), TIMESTAMP'2026-01-01 00:00:00', 0";
    let options = [("partitionOverwriteMode", "dynamic")];
    save(&s, one, &path, "overwrite", &options).unwrap();
    let count = format!("SELECT count(*) FROM paimon.`{path}`");
    assert_eq!(row(&s, &count).unwrap(), [1]);
    save(&s, &format!("{one} WHERE false"), &path, "overwrite", &[]).unwrap();
    assert_eq!(row(&s, &count).unwrap(), [0]);
}

#[test]
fn columns_go_in_by_position_and_a_trailing_one_is_dropped() {
    // As paimon-spark 2.1.1 on Spark 4.1.0 does for `save(path)`, appending and overwriting.
    let s = session();
    let (_folder, path) = writable("pk");
    save(
        &s,
        "SELECT 5000 AS a, 'x' AS k, 7L AS v",
        &path,
        "append",
        &[],
    )
    .unwrap();
    save(&s, "SELECT 5001, 'y', 7L, 'extra'", &path, "append", &[]).unwrap();
    assert_eq!(keys(&s, &path), [1102, 724_451]);
}

#[test]
fn rows_that_do_not_fit_the_table_are_refused_and_change_nothing() {
    let s = session();
    let (_folder, path) = writable("pk");
    for (sql, class) in [
        // The key as BIGINT, the columns in another order, one column too few, no key.
        (
            "SELECT 1L, 'x', 7L",
            Some(ErrorClass::KrishivUnsupportedFeature),
        ),
        (
            "SELECT 'x', 1, 7L",
            Some(ErrorClass::KrishivUnsupportedFeature),
        ),
        (
            "SELECT 1, 'x'",
            Some(ErrorClass::InsertColumnArityMismatchNotEnoughDataColumns),
        ),
        ("SELECT CAST(NULL AS INT), 'x', 7L", None),
    ] {
        let error = save(&s, sql, &path, "append", &[]).unwrap_err();
        if let Some(class) = class {
            assert_eq!(error.error_class(), class, "{sql}: {error}");
        }
        assert_eq!(keys(&s, &path), [1100, 714_450], "{sql}");
    }
}

#[test]
fn a_save_makes_no_table_and_takes_two_modes_only() {
    let s = session();
    let folder = tempfile::tempdir().unwrap();
    let missing = folder.path().canonicalize().unwrap().join("none");
    for mode in ["append", "overwrite", "ignore", "errorifexists"] {
        let error = save(&s, NEW_ROW, &missing.to_string_lossy(), mode, &[]).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::PathNotFound,
            "{mode}: {error}"
        );
        assert!(!missing.exists(), "{mode}");
    }
    let (_folder, path) = writable("pk");
    for mode in ["ignore", "errorifexists"] {
        let error = save(&s, NEW_ROW, &path, mode, &[]).unwrap_err();
        let class = ErrorClass::KrishivUnsupportedFeature;
        assert_eq!(error.error_class(), class, "{mode}: {error}");
    }
    assert_eq!(keys(&s, &path), [1100, 714_450]);
}

#[test]
fn options_a_write_cannot_follow_are_refused() {
    let s = session();
    let (_folder, path) = writable("pk");
    for option in [
        ("scan.snapshot-id", "1"),
        ("branch", "b"),
        ("write.merge-schema", "true"),
    ] {
        let error = save(&s, NEW_ROW, &path, "append", &[option]).unwrap_err();
        let class = ErrorClass::KrishivUnsupportedFeature;
        assert_eq!(error.error_class(), class, "{option:?}: {error}");
    }
    assert_eq!(keys(&s, &path), [1100, 714_450]);
}

#[test]
fn a_write_repeated_with_its_idempotency_key_lands_once() {
    let s = session();
    let (_folder, path) = writable("ev");
    let count = format!("SELECT count(*) FROM paimon.`{path}`");
    let options = [("krishiv.write.idempotencyKey", "job-1")];
    for _ in 0..2 {
        save(&s, "SELECT 9, 9L, 'z'", &path, "append", &options).unwrap();
    }
    assert_eq!(row(&s, &count).unwrap(), [4]);
}
