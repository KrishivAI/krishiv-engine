// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` and `COMMENT ON` on a catalog's Lance table (feature `lance`): what each
//! statement leaves in the table, read again by path, and what is refused by name.
#![cfg(test)]

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn sql(s: &Session, text: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

/// A session with the table `t (id INT, name STRING)` of one row, and the path of its folder.
fn with_table(folder: &tempfile::TempDir) -> (Session, String) {
    let path = folder.path().join("t.lance").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("SELECT 1 AS id, 'a' AS name")
            .await?
            .write()
            .format("lance")
            .mode("errorifexists")
            .save(&path)
            .await
    })
    .unwrap();
    sql(&s, &format!("CREATE TABLE t USING lance LOCATION '{path}'")).unwrap();
    (s, path)
}

/// The columns of the table at `path`, read by a session that has never seen it.
fn columns(path: &str) -> Vec<String> {
    let s = Session::new().unwrap();
    let rows = block_on(s.read().format("lance").load([path]).collect()).unwrap();
    names(&rows)
}

fn names(rows: &[RecordBatch]) -> Vec<String> {
    let schema = rows.first().unwrap().schema();
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

/// The strings of column `at` of `batch`, whichever Arrow string type holds them.
fn strings(batch: &RecordBatch, at: usize) -> Vec<Option<String>> {
    let column = arrow_cast::cast(batch.column(at), &DataType::Utf8).unwrap();
    let values = column.as_string::<i32>().iter();
    values.map(|v| v.map(str::to_owned)).collect()
}

/// The comment `DESCRIBE` prints for `column` of `t`.
fn comment(s: &Session, column: &str) -> Option<String> {
    sql(s, "DESCRIBE TABLE t").unwrap().iter().find_map(|b| {
        let names = strings(b, 0);
        let at = names.iter().position(|n| n.as_deref() == Some(column))?;
        strings(b, 2).swap_remove(at)
    })
}

#[test]
fn column_changes_reach_the_table_and_the_catalog() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = with_table(&folder);
    for (statement, expected) in [
        (
            "ALTER TABLE t ADD COLUMNS (n INT COMMENT 'how many')",
            &["id", "name", "n"][..],
        ),
        (
            "ALTER TABLE t ADD COLUMNS (z INT FIRST, m INT AFTER id)",
            &["z", "id", "m", "name", "n"],
        ),
        (
            "ALTER TABLE t RENAME COLUMN name TO label",
            &["z", "id", "m", "label", "n"],
        ),
        ("ALTER TABLE t DROP COLUMNS (z, m)", &["id", "label", "n"]),
        (
            "ALTER TABLE t ALTER COLUMN n AFTER id",
            &["id", "n", "label"],
        ),
    ] {
        sql(&s, statement).unwrap();
        assert_eq!(columns(&path), expected, "{statement}");
        assert_eq!(
            names(&sql(&s, "SELECT * FROM t").unwrap()),
            expected,
            "{statement}"
        );
    }
    // The row written before the changes keeps its values; a new column reads as null.
    let rows = sql(
        &s,
        "SELECT * FROM t WHERE id = 1 AND label = 'a' AND n IS NULL",
    )
    .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(comment(&s, "n").as_deref(), Some("how many"));
}

#[test]
fn comments_and_properties_change() {
    let folder = tempfile::tempdir().unwrap();
    let (s, _) = with_table(&folder);
    sql(&s, "ALTER TABLE t ALTER COLUMN id COMMENT 'the key'").unwrap();
    assert_eq!(comment(&s, "id").as_deref(), Some("the key"));
    sql(&s, "COMMENT ON TABLE t IS 'people'").unwrap();
    let described = sql(&s, "DESCRIBE TABLE EXTENDED t").unwrap();
    let comment = described.iter().find_map(|b| {
        let at = strings(b, 0)
            .iter()
            .position(|k| k.as_deref() == Some("Comment"))?;
        strings(b, 1).swap_remove(at)
    });
    assert_eq!(comment.as_deref(), Some("people"));
    sql(&s, "ALTER TABLE t SET TBLPROPERTIES ('a' = '1', 'b' = '2')").unwrap();
    sql(&s, "ALTER TABLE t UNSET TBLPROPERTIES ('a')").unwrap();
    let shown: Vec<(String, String)> = sql(&s, "SHOW TBLPROPERTIES t")
        .unwrap()
        .iter()
        .flat_map(|b| {
            let pairs = strings(b, 0).into_iter().zip(strings(b, 1));
            pairs
                .filter_map(|(k, v)| Some((k?, v?)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        shown.contains(&("b".to_owned(), "2".to_owned())),
        "{shown:?}"
    );
    assert!(!shown.iter().any(|(k, _)| k == "a"), "{shown:?}");
}

#[test]
fn what_a_lance_table_does_not_take_is_refused_and_changes_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = with_table(&folder);
    for statement in [
        "ALTER TABLE t ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE t ALTER COLUMN id SET DEFAULT 3",
        "ALTER TABLE t SET LOCATION '/elsewhere'",
    ] {
        let e = sql(&s, statement).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{statement}: {e}"
        );
    }
    for (statement, class) in [
        (
            "ALTER TABLE t ADD COLUMNS (n INT, n INT)",
            ErrorClass::ColumnAlreadyExists,
        ),
        (
            "ALTER TABLE t ADD COLUMNS (id INT)",
            ErrorClass::FieldAlreadyExists,
        ),
        (
            "ALTER TABLE t DROP COLUMN absent",
            ErrorClass::UnresolvedColumnWithSuggestion,
        ),
        (
            "ALTER TABLE t RENAME COLUMN absent TO other",
            ErrorClass::UnresolvedColumnWithSuggestion,
        ),
    ] {
        let refused = sql(&s, statement).unwrap_err();
        assert_eq!(refused.error_class(), class, "{statement}");
    }
    assert_eq!(columns(&path), ["id", "name"]);
}
