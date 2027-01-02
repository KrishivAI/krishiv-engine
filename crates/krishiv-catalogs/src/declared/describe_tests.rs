// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE` and `SHOW` of a declared Iceberg REST table through SQL, over the fake catalog of
//! `write_tests.rs`. The exact text is compared with Spark's answers in `krishiv-session`.

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, Privilege, Securable,
};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::read_tests::{session_under, session_with};
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::{Reply, Server, serve};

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

/// A catalog whose namespace `db` lists the tables `t` and `u`, and answers `t`'s metadata for both.
fn listed(table: &WrittenTable) -> Server {
    let load = serde_json::json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    serve(move |r| {
        match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces" => Reply::Json(200, r#"{"namespaces": [["db"]]}"#.into()),
        "/v1/namespaces/db" => Reply::Json(
            200,
            r#"{"namespace": ["db"], "properties": {
                "location": "s3://key:hidden@bucket/db?sig=hidden",
                "mirror": "https://u:hidden@h/db?sig=hidden"}}"#
                .into(),
        ),
        "/v1/namespaces/db/tables" => Reply::Json(
            200,
            r#"{"identifiers": [{"namespace": ["db"], "name": "t"}, {"namespace": ["db"], "name": "u"}]}"#
                .into(),
        ),
        "/v1/namespaces/db/tables/t" | "/v1/namespaces/db/tables/u" => {
            Reply::Json(200, load.clone())
        }
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    }
    })
}

/// A session with the catalog `lake` on `server`, its `storage` setting and a policy.
fn lake(server: &Server, storage: &str, policy: Option<Closed>) -> Session {
    session_under(
        policy.map(|p| std::sync::Arc::new(p) as _),
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", storage),
        ],
        &[],
    )
}

fn error(s: &Session, sql: &str) -> KrishivError {
    block_on(async { s.sql(sql).await?.collect().await }).expect_err(sql)
}

/// Denies the privilege on the table `db.t` and allows everything else.
struct Closed(Privilege);

impl AccessPolicy for Closed {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let closed = privilege == self.0
            && matches!(securable, Securable::Table(t) if t.name == "t" && t.namespace == ["db"]);
        Box::pin(async move {
            Ok(if closed {
                AccessDecision::Deny {
                    reason: "db.t is closed".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// A version of a table is described with the right on that table, and the refusal is the same
/// whether or not the version exists: the catalog is not asked.
#[test]
fn a_selector_is_checked_as_its_base_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let id = table.metadata["current-snapshot-id"].as_i64().unwrap();
    let server = listed(&table);
    let s = lake(&server, "allowed-prefixes", Some(Closed(Privilege::Select)));
    let refusal = |name: &str| error(&s, &format!("DESCRIBE TABLE EXTENDED lake.db.t.{name}"));
    let existing = refusal(&format!("snapshot_id_{id}"));
    assert_eq!(
        existing.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{existing}"
    );
    for missing in ["snapshot_id_1", "branch_none", "tag_none"] {
        assert_eq!(refusal(missing).to_string(), existing.to_string());
    }
    let asked: Vec<String> = server.seen().iter().map(|r| path(r).to_owned()).collect();
    assert!(!asked.iter().any(|p| p.contains("/tables/")), "{asked:?}");
}

/// `SHOW CREATE TABLE` needs `Browse`, as its target check asks.
#[test]
fn the_create_statement_needs_browse() {
    let dir = tempfile::tempdir().unwrap();
    let server = listed(&write_table(dir.path()).unwrap());
    let s = lake(&server, "allowed-prefixes", Some(Closed(Privilege::Select)));
    assert_eq!(cells(&s, "SHOW CREATE TABLE lake.db.t").len(), 1);
    let refused = error(&s, "DESCRIBE TABLE EXTENDED lake.db.t");
    assert_eq!(
        refused.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{refused}"
    );
}

/// The names of `SHOW TABLE EXTENDED`, a table the principal may not select left out.
#[test]
fn the_extended_listing_follows_the_current_namespace_and_the_rights() {
    let dir = tempfile::tempdir().unwrap();
    let server = listed(&write_table(dir.path()).unwrap());
    let names = |s: &Session, sql: &str| -> Vec<(String, String)> { cells(s, sql) };
    let row = |t: &str| ("db".to_owned(), t.to_owned());
    let s = lake(&server, "allowed-prefixes", None);
    let both = [row("t"), row("u")];
    assert_eq!(names(&s, "SHOW TABLE EXTENDED IN lake.db LIKE '*'"), both);
    let refused = error(&s, "SHOW TABLE EXTENDED IN db LIKE '*'");
    assert_eq!(refused.error_class().name(), "SCHEMA_NOT_FOUND");
    block_on(async { s.sql("USE lake.db").await?.collect().await }).unwrap();
    for sql in [
        "SHOW TABLE EXTENDED LIKE '*'",
        "SHOW TABLE EXTENDED IN db LIKE '*'",
        "SHOW TABLE EXTENDED IN lake.db LIKE '*'",
    ] {
        assert_eq!(names(&s, sql), both, "{sql}");
    }
    assert_eq!(names(&s, "SHOW TABLE EXTENDED LIKE 'u'"), [row("u")]);
    assert_eq!(
        cells(&s, "DESCRIBE NAMESPACE db")[..2],
        [
            ("Catalog Name".to_owned(), "lake".to_owned()),
            ("Namespace Name".to_owned(), "db".to_owned())
        ]
    );
    // The session catalog's own names are not the current catalog's.
    assert_eq!(
        cells(&s, "DESCRIBE NAMESPACE spark_catalog.default")[0].1,
        "spark_catalog"
    );

    let s = lake(&server, "allowed-prefixes", Some(Closed(Privilege::Select)));
    assert_eq!(
        names(&s, "SHOW TABLE EXTENDED IN lake.db LIKE '*'"),
        [row("u")]
    );
}

#[test]
fn a_namespace_is_described_without_the_credentials_of_its_urls() {
    let dir = tempfile::tempdir().unwrap();
    let server = listed(&write_table(dir.path()).unwrap());
    let s = lake(&server, "allowed-prefixes", None);
    let rows = cells(&s, "DESCRIBE NAMESPACE EXTENDED lake.db");
    let row = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert!(
        rows.contains(&row("Location", "s3://bucket/db")),
        "{rows:?}"
    );
    assert!(
        rows.contains(&row("Properties", "((mirror,https://h/db))")),
        "{rows:?}"
    );
}

/// Nothing is read, so a catalog with vended credentials is not asked for any.
#[test]
fn no_storage_credential_is_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let server = listed(&write_table(dir.path()).unwrap());
    let s = lake(&server, "vended", None);
    for sql in [
        "DESCRIBE TABLE EXTENDED lake.db.t",
        "SHOW CREATE TABLE lake.db.t",
        "SHOW TABLE EXTENDED IN lake.db LIKE 't'",
        "DESCRIBE NAMESPACE lake.db",
    ] {
        assert!(!cells(&s, sql).is_empty(), "{sql}");
    }
    let seen = server.seen();
    assert!(seen.iter().any(|r| path(r).ends_with("/tables/t")));
    for r in &seen {
        assert_eq!(r.header("x-iceberg-access-delegation"), None, "{}", path(r));
    }
}

/// A column is found by its name in any letter case, and by the name only.
#[test]
fn a_column_is_looked_up_by_the_sessions_case_rule() {
    let dir = tempfile::tempdir().unwrap();
    let server = listed(&write_table(dir.path()).unwrap());
    let s = lake(&server, "allowed-prefixes", None);
    for column in ["name", "NAME", "`name`"] {
        let sql = format!("DESCRIBE lake.db.t {column}");
        assert_eq!(cells(&s, &sql)[0].1, "name", "{sql}");
    }
    let quoted = error(&s, "DESCRIBE lake.db.t ```name```");
    assert!(
        quoted.error_class().name().starts_with("UNRESOLVED_COLUMN"),
        "{quoted}"
    );
    block_on(async {
        s.sql("SET spark.sql.caseSensitive = true")
            .await?
            .collect()
            .await
    })
    .unwrap();
    assert!(
        error(&s, "DESCRIBE lake.db.t NAME")
            .error_class()
            .name()
            .starts_with("UNRESOLVED_COLUMN")
    );
}
