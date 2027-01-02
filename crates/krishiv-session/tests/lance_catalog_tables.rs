// SPDX-License-Identifier: Apache-2.0
//! Lance tables in the session catalog (feature `lance`): `CREATE TABLE .. USING lance LOCATION`
//! over tables lance-spark 0.9.0 wrote (`tests/fixtures/lance-spark-0.9.0/`), what the catalog
//! statements show of them, `DROP TABLE`, temporary views, and the refused writes and DDL.
#![cfg(test)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::{AllowAll, PathPrefixPolicy, Principal, PrincipalKind, Session};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/lance-spark-0.9.0")
        .canonicalize()
        .unwrap()
}

/// The table `refs`, whose latest version holds the id 2.
fn refs() -> String {
    text(&fixtures().join("refs"))
}

/// `path` as a SQL string or backquoted name takes it.
fn text(path: &Path) -> String {
    path.to_str().unwrap().replace('\\', "/")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The rows of `query`, each value as text, NULL as `null`.
fn run(s: &Session, query: &str) -> Result<Vec<Vec<String>>, KrishivError> {
    let batches = block_on(async { s.sql(query).await?.collect().await })?;
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let value = |c: &arrow_array::ArrayRef| match arrow_array::Array::is_valid(c, row) {
                true => c.as_string::<i32>().value(row).to_owned(),
                false => "null".to_owned(),
            };
            rows.push(columns.iter().map(value).collect());
        }
    }
    Ok(rows)
}

fn ok(s: &Session, query: &str) -> Vec<Vec<String>> {
    run(s, query).unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn error(s: &Session, query: &str) -> KrishivError {
    match run(s, query) {
        Ok(rows) => panic!("{query}: {rows:?}"),
        Err(e) => e,
    }
}

fn create(s: &Session, table: &str, location: &str) {
    ok(
        s,
        &format!("CREATE TABLE {table} USING lance LOCATION '{location}'"),
    );
}

#[test]
fn a_registered_table_is_read_and_described_with_its_manifests_columns() {
    let s = Session::new().unwrap();
    create(&s, "t", &refs());
    assert_eq!(ok(&s, "SELECT id FROM t"), [["2"]]);
    assert_eq!(ok(&s, "SELECT * FROM default.t"), [["2"]]);
    assert_eq!(
        ok(
            &s,
            "SELECT count(*) FROM t a JOIN default.t b ON a.id = b.id"
        ),
        [["1"]]
    );
    assert_eq!(ok(&s, "DESCRIBE t"), [["id", "int", "null"]]);
    assert_eq!(ok(&s, "SHOW COLUMNS IN t"), [["id"]]);
    let ddl = ok(&s, "SHOW CREATE TABLE t").remove(0).remove(0);
    for part in ["id INT", "USING lance", "LOCATION", "refs"] {
        assert!(ddl.contains(part), "{part}: {ddl}");
    }
    let extended = ok(&s, "DESCRIBE TABLE EXTENDED t");
    for (key, value) in [("Type", "EXTERNAL"), ("Provider", "lance")] {
        assert!(
            extended.iter().any(|r| r[0] == key && r[1] == value),
            "{key}: {extended:?}"
        );
    }
}

/// Another engine may change the table after `CREATE`: its columns come from the manifest, never
/// from the catalog's copy.
#[test]
fn a_table_changed_outside_shows_its_new_columns() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let s = Session::new().unwrap();
    create(&s, "t", &text(&table));
    assert_eq!(ok(&s, "DESCRIBE t"), [["id", "int", "null"]]);

    let other = fixtures().join("tables/vec_float");
    std::fs::remove_dir_all(&table).unwrap();
    copy_dir(&other, &table);
    let s2 = s.new_session();
    let direct = format!("SELECT * FROM lance.`{}`", text(&other));
    let width = |s: &Session, q: &str| {
        block_on(async { s.sql(q).await?.collect().await })
            .map(|b| {
                b[0].schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|e| panic!("{q}: {e}"))
    };
    let expected = width(&s2, &direct);
    assert!(expected.len() > 1, "{expected:?}");
    for s in [&s, &s2] {
        assert_eq!(width(s, "SELECT * FROM t"), expected);
        assert_eq!(width(s, "SELECT * FROM default.t"), expected);
        let described: Vec<_> = ok(s, "DESCRIBE t")
            .into_iter()
            .map(|r| r[0].clone())
            .collect();
        assert_eq!(described, expected);
    }
}

#[test]
fn declared_columns_must_be_the_tables() {
    let s = Session::new().unwrap();
    let at = refs();
    ok(
        &s,
        &format!("CREATE TABLE same (id INT) USING lance LOCATION '{at}'"),
    );
    assert_eq!(ok(&s, "SELECT id FROM same"), [["2"]]);
    for columns in ["id BIGINT", "id INT, more STRING", "other INT"] {
        let e = error(
            &s,
            &format!("CREATE TABLE d ({columns}) USING lance LOCATION '{at}'"),
        );
        assert!(
            e.to_string().contains("differs from the columns"),
            "{columns}: {e}"
        );
    }
    assert_eq!(
        error(&s, "SELECT * FROM d").error_class(),
        ErrorClass::TableOrViewNotFound
    );
}

#[test]
fn an_existing_name_and_a_location_without_a_table() {
    let s = Session::new().unwrap();
    let at = refs();
    create(&s, "t", &at);
    let e = error(&s, &format!("CREATE TABLE t USING lance LOCATION '{at}'"));
    assert_eq!(e.error_class(), ErrorClass::TableOrViewAlreadyExists, "{e}");
    ok(
        &s,
        &format!("CREATE TABLE IF NOT EXISTS t USING lance LOCATION '{at}'"),
    );

    let dir = tempfile::tempdir().unwrap();
    let missing = text(&dir.path().join("missing"));
    let e = error(
        &s,
        &format!("CREATE TABLE m USING lance LOCATION '{missing}'"),
    );
    assert_eq!(e.error_class(), ErrorClass::PathNotFound, "{e}");
}

/// The table's files go after `CREATE`: a read names the table, and `DROP TABLE` still works.
#[test]
fn a_table_whose_files_are_gone_is_still_listed_and_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let s = Session::new().unwrap();
    create(&s, "t", &text(&table));
    std::fs::remove_dir_all(&table).unwrap();
    let e = error(&s.new_session(), "SELECT * FROM t");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    assert!(
        e.to_string()
            .contains("no Lance table at the table's location"),
        "{e}"
    );
    assert_eq!(ok(&s, "SHOW TABLES").len(), 1);
    ok(&s, "DROP TABLE t");
    assert!(ok(&s, "SHOW TABLES").is_empty());
}

#[test]
fn drop_table_keeps_the_files_of_a_located_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let at = text(&table);
    let s = Session::new().unwrap();
    for statement in ["DROP TABLE t", "DROP TABLE t PURGE"] {
        create(&s, "t", &at);
        ok(&s, statement);
        assert_eq!(
            error(&s, "SELECT * FROM t").error_class(),
            ErrorClass::TableOrViewNotFound
        );
        assert_eq!(ok(&s, &format!("SELECT * FROM lance.`{at}`")), [["2"]]);
    }
}

#[test]
fn a_temporary_view_reads_the_table_and_takes_a_version() {
    let s = Session::new().unwrap();
    let at = refs();
    ok(
        &s,
        &format!("CREATE TEMPORARY VIEW v USING lance OPTIONS (path '{at}')"),
    );
    assert_eq!(ok(&s, "SELECT id FROM v"), [["2"]]);
    ok(
        &s,
        &format!(
            "CREATE OR REPLACE TEMPORARY VIEW v USING lance OPTIONS (path '{at}', version '2')"
        ),
    );
    assert_eq!(ok(&s, "SELECT id FROM v"), [["1"]]);
    for statement in [
        "CREATE TEMPORARY VIEW w USING lance".to_owned(),
        format!("CREATE TEMPORARY VIEW w (id INT) USING lance OPTIONS (path '{at}')"),
        format!("CREATE GLOBAL TEMPORARY VIEW w USING lance OPTIONS (path '{at}')"),
    ] {
        let e = error(&s, &statement);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
    }
}

/// A registered table takes row changes and `ALTER`, and a query sees them.
#[test]
fn a_registered_table_is_changed_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let s = Session::builder().build().unwrap();
    create(&s, "t", &text(&table));
    ok(&s, "UPDATE t SET id = 3 WHERE id = 2");
    assert_eq!(ok(&s, "SELECT * FROM t"), [["3"]]);
    // MERGE is refused by name, and changes nothing.
    let e = error(
        &s,
        "MERGE INTO t USING (SELECT 4 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
    );
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    let e = error(
        &s,
        &format!(
            "MERGE INTO lance.`{}` t USING (SELECT 4 AS id) s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT *",
            text(&table)
        ),
    );
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert_eq!(ok(&s, "SELECT * FROM t"), [["3"]]);
    block_on(async {
        s.sql("SELECT id + 1 AS id FROM t")
            .await?
            .write()
            .format("lance")
            .mode("append")
            .save(&text(&table))
            .await
    })
    .unwrap();
    assert_eq!(ok(&s, "SELECT id FROM t ORDER BY id"), [["3"], ["4"]]);
    ok(&s, "DELETE FROM t WHERE id = 3");
    ok(&s, "ALTER TABLE t ADD COLUMNS (x INT)");
    ok(&s, "ALTER TABLE t SET TBLPROPERTIES ('a' = 'b')");
    assert_eq!(ok(&s, "SELECT id FROM t WHERE x IS NULL"), [["4"]]);
}

/// The writes and DDL a Lance table does not take: each is refused by name, and the table is as it
/// was.
#[test]
fn writes_and_ddl_of_a_lance_table_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let at = text(&table);
    let warehouse = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", text(warehouse.path()))
        .build()
        .unwrap();
    create(&s, "t", &at);
    for statement in [
        "CREATE TABLE n (id INT) USING lance".to_owned(),
        "CREATE TABLE n USING lance AS SELECT 1 AS id".to_owned(),
        format!("CREATE TABLE n USING lance LOCATION '{at}' AS SELECT 1 AS id"),
        "CREATE TABLE n LIKE t".to_owned(),
        format!("CREATE TABLE n USING lance COMMENT 'c' LOCATION '{at}'"),
        format!("CREATE TABLE n USING lance LOCATION '{at}' TBLPROPERTIES ('a' = 'b')"),
        format!("CREATE TABLE n USING lance OPTIONS (version '1') LOCATION '{at}'"),
        "TRUNCATE TABLE t".to_owned(),
    ] {
        let e = error(&s, &statement);
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{statement}: {e}"
        );
        assert!(
            e.to_string().contains("on a Lance table"),
            "{statement}: {e}"
        );
    }
    assert_eq!(ok(&s, "SHOW TABLES").len(), 1);
    assert_eq!(ok(&s, "SELECT * FROM t"), [["2"]]);
    assert_eq!(std::fs::read_dir(warehouse.path()).unwrap().count(), 0);
}

/// The DataFrame writers: refused before an overwrite drops the table.
#[test]
fn dataframe_writes_of_a_lance_table_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&fixtures().join("refs"), &table);
    let warehouse = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", text(warehouse.path()))
        .build()
        .unwrap();
    create(&s, "t", &text(&table));
    let one = || block_on(s.sql("SELECT 3 AS id")).unwrap();
    let results = [
        (
            "new table",
            block_on(one().write().format("lance").save_as_table("n")),
        ),
        (
            "append",
            block_on(one().write().mode("append").save_as_table("t")),
        ),
        (
            "overwrite",
            block_on(one().write().mode("overwrite").save_as_table("t")),
        ),
        (
            "overwrite as lance",
            block_on(
                one()
                    .write()
                    .format("lance")
                    .mode("overwrite")
                    .save_as_table("t"),
            ),
        ),
    ];
    for (what, result) in results {
        assert_eq!(
            result.unwrap_err().error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{what}"
        );
    }
    assert_eq!(ok(&s, "SHOW TABLES").len(), 1);
    assert_eq!(ok(&s, "SELECT * FROM t"), [["2"]]);
}

/// Registering a table reads its manifest, so the principal must be allowed to read the location.
#[test]
fn the_policy_is_asked_for_the_location() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let config = Config::from_pairs([("krishiv.io.local.allowedRoots", root.to_str().unwrap())])
        .unwrap()
        .0;
    let policy = PathPrefixPolicy::from_config(&config, Arc::new(AllowAll)).unwrap();
    let s = Session::builder()
        .principal(Principal::new("reader", PrincipalKind::User))
        .access_policy(Arc::new(policy))
        .build()
        .unwrap();
    let at = refs();
    for statement in [
        format!("CREATE TABLE t USING lance LOCATION '{at}'"),
        format!("CREATE TEMPORARY VIEW v USING lance OPTIONS (path '{at}')"),
    ] {
        let e = error(&s, &statement);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{statement}: {e}"
        );
    }
}
