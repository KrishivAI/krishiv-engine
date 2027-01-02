// SPDX-License-Identifier: Apache-2.0
//! `SHOW INDEXES` and the index actions of `ALTER TABLE` (feature `lance`) on a table without
//! indexes, on tables of other formats and on views. Tables with indexes are tested in the
//! connector (`src/tests/scans/indexes.rs`).
#![cfg(test)]

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn sql(s: &Session, text: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

fn refused(s: &Session, text: &str, class: ErrorClass, part: &str) {
    let e = sql(s, text).unwrap_err();
    assert_eq!(e.error_class(), class, "{text}: {e}");
    assert!(e.to_string().contains(part), "{text}: {e}");
}

/// A session with the Lance table `t (id INT, name STRING)` of one row, and the path of its folder.
fn with_table(folder: &tempfile::TempDir) -> (Session, std::path::PathBuf) {
    let path = folder.path().join("t.lance");
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("SELECT 1 AS id, 'a' AS name")
            .await?
            .write()
            .format("lance")
            .mode("errorifexists")
            .save(path.to_str().unwrap())
            .await
    })
    .unwrap();
    let create = format!("CREATE TABLE t USING lance LOCATION '{}'", path.display());
    sql(&s, &create).unwrap();
    (s, path)
}

fn versions(path: &std::path::Path) -> usize {
    std::fs::read_dir(path.join("_versions")).unwrap().count()
}

#[test]
fn a_table_without_indexes_lists_none() {
    let folder = tempfile::tempdir().unwrap();
    let (s, _) = with_table(&folder);
    for text in ["SHOW INDEXES FROM t", "SHOW INDEXES IN default.t"] {
        let rows = sql(&s, text).unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }
}

#[test]
fn refused_index_statements_commit_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = with_table(&folder);
    let before = versions(&path);
    let operation = ErrorClass::UnsupportedFeatureTableOperation;
    for (text, class, part) in [
        ("DROP INDEX i", ErrorClass::IndexNotFound, "`i`"),
        ("OPTIMIZE INDEX i", ErrorClass::IndexNotFound, "`i`"),
        ("CREATE INDEX i USING nosuch (id)", operation, "nosuch"),
        (
            "CREATE INDEX i USING ivf_flat (nosuch)",
            ErrorClass::UnresolvedColumnWithSuggestion,
            "nosuch",
        ),
        // A valid statement is refused too: this build cannot write the files of an index
        // (tested in the connector, on a table with a vector column).
        (
            "CREATE INDEX i USING ivf_flat (id)",
            operation,
            "array of float or double",
        ),
        (
            "CREATE INDEX i USING btree (id)",
            operation,
            "no Lance index builder",
        ),
        (
            "CREATE INDEX i USING zonemap (id) WITH (rows_per_zone = 0)",
            ErrorClass::KrishivInvalidFormatOptionValue,
            "rows_per_zone",
        ),
    ] {
        refused(&s, &format!("ALTER TABLE t {text}"), class, part);
    }
    assert_eq!(versions(&path), before);
}

#[test]
fn other_tables_and_views_have_no_indexes() {
    let s = Session::new().unwrap();
    sql(&s, "CREATE TABLE p (id INT) USING parquet").unwrap();
    let class = ErrorClass::UnsupportedFeatureTableOperation;
    for (text, operation) in [
        ("SHOW INDEXES FROM p", "SHOW INDEXES"),
        (
            "ALTER TABLE p CREATE INDEX i USING btree (id)",
            "CREATE INDEX",
        ),
        ("ALTER TABLE p DROP INDEX i", "DROP INDEX"),
        ("ALTER TABLE p OPTIMIZE INDEX i", "OPTIMIZE INDEX"),
    ] {
        refused(&s, text, class, operation);
    }
    sql(&s, "CREATE VIEW v AS SELECT 1 AS id").unwrap();
    refused(
        &s,
        "SHOW INDEXES FROM v",
        ErrorClass::ExpectTableNotViewNoAlternative,
        "v",
    );
    refused(
        &s,
        "ALTER TABLE v DROP INDEX i",
        ErrorClass::ExpectTableNotViewUseAlterView,
        "v",
    );
    refused(
        &s,
        "SHOW INDEXES FROM missing",
        ErrorClass::TableOrViewNotFound,
        "missing",
    );
}
