// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE` and `SHOW` of a declared Iceberg REST table through SQL, over the fake catalog of
//! `write_tests.rs`. The exact text is compared with Spark's answers in `krishiv-session`.

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::read_tests::session_with;
use super::write_tests::catalog;

/// The first two cells of each row of `sql`.
fn cells(s: &Session, sql: &str) -> Vec<(String, String)> {
    let shown = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    shown
        .iter()
        .flat_map(|batch| {
            let column = |i: usize| {
                let array = batch.column(i.min(batch.num_columns() - 1));
                array.as_string_view().clone()
            };
            let (a, b) = (column(0), column(1));
            (0..batch.num_rows()).map(move |r| (a.value(r).to_owned(), b.value(r).to_owned()))
        })
        .collect()
}

#[test]
fn a_declared_table_is_described_and_shown() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[],
    );
    let described = cells(&s, "DESCRIBE TABLE EXTENDED lake.db.t");
    assert_eq!(described[0], ("id".to_owned(), "bigint".to_owned()));
    assert!(described.contains(&("Name".to_owned(), "lake.db.t".to_owned())));
    assert!(described.contains(&("Provider".to_owned(), "iceberg".to_owned())));
    assert_eq!(
        cells(&s, "DESCRIBE lake.db.t name")[1],
        ("data_type".to_owned(), "string".to_owned())
    );
    let columns: Vec<String> = cells(&s, "SHOW COLUMNS IN lake.db.t")
        .into_iter()
        .map(|(c, _)| c)
        .collect();
    assert_eq!(columns, ["id", "name"]);
    let properties = cells(&s, "SHOW TBLPROPERTIES lake.db.t");
    assert!(properties.iter().any(|(k, _)| k == "format-version"));
    assert_eq!(
        cells(&s, "SHOW TBLPROPERTIES lake.db.t ('nope')")[0].1,
        "Table lake.db.t does not have property: nope"
    );
    let created = cells(&s, "SHOW CREATE TABLE lake.db.t");
    assert!(
        created[0]
            .0
            .starts_with("CREATE TABLE lake.db.t (\n  id BIGINT"),
        "{}",
        created[0].0
    );
    for sql in [
        "DESCRIBE TABLE lake.db.missing",
        "SHOW TBLPROPERTIES lake.db.missing",
        "SHOW COLUMNS IN lake.db.missing",
    ] {
        let e = block_on(async { s.sql(sql).await?.collect().await }).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "TABLE_OR_VIEW_NOT_FOUND",
            "{sql}: {e}"
        );
    }
}

#[test]
fn a_version_named_by_a_selector_is_not_described_as_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[],
    );
    let id = cells(&s, "SHOW TBLPROPERTIES lake.db.t ('current-snapshot-id')")[0]
        .1
        .clone();
    let name = format!("lake.db.t.snapshot_id_{id}");
    // The name is readable, so the refusals below are not those of a missing table.
    block_on(async { s.sql(&format!("SELECT id FROM {name}")).await }).unwrap();
    for sql in [
        format!("DESCRIBE TABLE EXTENDED {name}"),
        format!("SHOW TBLPROPERTIES {name}"),
        format!("SHOW CREATE TABLE {name}"),
    ] {
        let e = block_on(async { s.sql(&sql).await?.collect().await }).unwrap_err();
        assert_ne!(
            e.error_class().name(),
            "TABLE_OR_VIEW_NOT_FOUND",
            "{sql}: {e}"
        );
    }
}

#[test]
fn a_declared_namespace_is_described() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[],
    );
    let row = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    let mut expected = vec![
        row("Catalog Name", "lake"),
        row("Namespace Name", "db"),
        row("Comment", "c"),
        row("Location", "file:/w/db"),
        row("Owner", "me"),
    ];
    assert_eq!(cells(&s, "DESCRIBE NAMESPACE lake.db"), expected);
    expected.push(row(
        "Properties",
        "((api.token,*********(redacted)), (n,1))",
    ));
    assert_eq!(cells(&s, "DESCRIBE NAMESPACE EXTENDED lake.db"), expected);
    let e = block_on(async { s.sql("DESCRIBE NAMESPACE lake.gone").await?.collect().await })
        .unwrap_err();
    assert_eq!(e.error_class().name(), "SCHEMA_NOT_FOUND", "{e}");
}
