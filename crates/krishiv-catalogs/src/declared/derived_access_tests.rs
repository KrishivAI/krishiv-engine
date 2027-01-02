// SPDX-License-Identifier: Apache-2.0
//! Access to the names that select a version or a metadata table of another table (`t.files`, `t.branch_b`), through a
//! session and the real catalog factory: grants and ownership, writes, and `EXPLAIN` without `SELECT`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, AllowAll, PolicyVersion, Principal, PrincipalKind, Privilege,
    Securable, SparkProfile,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{EngineRuntime, Session};

use super::IcebergRestFactory;
use super::changes_session_tests::catalog;
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Server, serve};

const DENIED: ErrorClass = ErrorClass::KrishivInsufficientPermissions;

/// A runtime with the writable catalog `o` on `server`.
fn runtime(server: &Server) -> Arc<EngineRuntime> {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(IcebergRestFactory))
        .setting("krishiv.catalog.o.type", "iceberg-rest")
        .setting("krishiv.catalog.o.uri", server.base.as_str())
        .setting("krishiv.catalog.o.storage", "allowed-prefixes")
        .setting("krishiv.catalog.o.option.write", "true");
    EngineRuntime::builder().catalogs(setup).build().unwrap()
}

fn with_policy(server: &Server, policy: Arc<dyn AccessPolicy>) -> Session {
    Session::builder()
        .profile(SparkProfile::V4_1)
        .runtime(runtime(server))
        .access_policy(policy)
        .build()
        .unwrap()
}

fn text(s: &Session, sql: &str) -> Result<String, KrishivError> {
    let rows = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(format!("{rows:?}"))
}

fn ok(s: &Session, sql: &str) -> String {
    text(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn denied(s: &Session, sql: &str) -> String {
    match text(s, sql) {
        Ok(rows) => panic!("{sql} succeeded: {rows}"),
        Err(e) => {
            assert_eq!(e.error_class(), DENIED, "{sql}: {e}");
            e.to_string()
        }
    }
}

/// A catalog whose principals hold what was granted to them.
struct Granted {
    _dir: tempfile::TempDir,
    _server: Server,
    runtime: Arc<EngineRuntime>,
    grants: Arc<Grants>,
}

impl Granted {
    /// With the table `o.db.t`, one row in it, when `table`.
    fn new(table: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let server = catalog(dir.path());
        let lake = Self {
            runtime: runtime(&server),
            _dir: dir,
            _server: server,
            grants: Grants::new(Arc::new(MemoryGrantStore::new())),
        };
        if table {
            let root = lake.session("root");
            ok(&root, "CREATE TABLE o.db.t (id BIGINT) USING iceberg");
            ok(&root, "INSERT INTO o.db.t VALUES (1)");
        }
        lake
    }

    /// `name`'s session; `root` is the admin.
    fn session(&self, name: &str) -> Session {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&self.grants),
            Arc::new(AllowAll),
            name == "root",
        ));
        Session::builder()
            .profile(SparkProfile::V4_1)
            .runtime(Arc::clone(&self.runtime))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    }
}

/// A grant on `t.files` or `t.branch_b` is no grant on `t`.
#[test]
fn a_grant_on_a_derived_name_gives_nothing_on_the_table() {
    let lake = Granted::new(true);
    let root = lake.session("root");
    ok(&root, "GRANT USAGE ON CATALOG o TO user:bob");
    let bob = lake.session("bob");
    for name in ["files", "changes", "branch_main", "files.branch_main"] {
        ok(
            &root,
            &format!("GRANT SELECT ON TABLE o.db.t.{name} TO user:bob"),
        );
        denied(&bob, "SELECT * FROM o.db.t");
        denied(&bob, &format!("SELECT * FROM o.db.t.{name}"));
    }
    // One on the table itself does.
    ok(&root, "GRANT SELECT ON TABLE o.db.t TO user:bob");
    ok(&bob, "SELECT * FROM o.db.t");
}

/// Who may grant nothing on `t.files` is refused in the same words whether there is a `t` or not.
#[test]
fn a_refused_grant_on_a_derived_name_does_not_tell_of_the_table() {
    let lakes = [Granted::new(true), Granted::new(false)];
    for name in ["files", "branch_main", "FILES"] {
        for sql in [
            format!("GRANT SELECT ON TABLE o.db.t.{name} TO user:carl"),
            format!("REVOKE SELECT ON TABLE o.db.t.{name} FROM user:carl"),
            format!("SHOW GRANTS ON TABLE o.db.t.{name}"),
        ] {
            let [with, without] = [&lakes[0], &lakes[1]].map(|l| {
                ok(&l.session("root"), "GRANT USAGE ON CATALOG o TO user:bob");
                match text(&l.session("bob"), &sql) {
                    // Without the time of each grant.
                    Ok(rows) => rows.replace(|c: char| c.is_ascii_digit(), ""),
                    Err(e) => e.to_string(),
                }
            });
            assert_eq!(with, without, "{sql}");
        }
    }
}

/// A table made under the name of a metadata table or a branch of `t` is its creator's, as any other.
#[test]
fn who_makes_a_table_of_a_derived_name_owns_it() {
    let lake = Granted::new(true);
    let root = lake.session("root");
    for user in ["ana", "bob"] {
        ok(&root, &format!("GRANT USAGE ON CATALOG o TO user:{user}"));
    }
    ok(&root, "GRANT CREATE ON SCHEMA o.db.t TO user:ana");
    let (ana, bob) = (lake.session("ana"), lake.session("bob"));
    for name in ["files", "branch_x"] {
        let table = format!("o.db.t.{name}");
        ok(
            &ana,
            &format!("CREATE TABLE {table} (id BIGINT) USING iceberg"),
        );
        ok(&ana, &format!("INSERT INTO {table} VALUES (7)"));
        ok(&ana, &format!("SELECT id FROM {table}"));
        denied(&bob, &format!("SELECT id FROM {table}"));
        ok(&ana, &format!("GRANT SELECT ON TABLE {table} TO user:bob"));
        ok(&bob, &format!("SELECT id FROM {table}"));
    }
    // Nothing of that reached `t`.
    denied(&ana, "SELECT * FROM o.db.t");
    denied(&bob, "SELECT * FROM o.db.t");
}

/// `CREATE TABLE .. AS` of a derived name by who may create there and not write `t` passes the access checks. A
/// declared catalog refuses the statement for another reason.
#[test]
fn a_create_as_of_a_derived_name_asks_nothing_of_the_table() {
    let lake = Granted::new(true);
    let root = lake.session("root");
    ok(&root, "GRANT USAGE ON CATALOG o TO user:ana");
    ok(&root, "GRANT CREATE ON SCHEMA o.db.t TO user:ana");
    let granted = lake.session("ana");
    let server = &lake._server;
    let named = with_policy(server, Arc::new(Deny(&[&["db", "t"]], None)));
    for s in [&granted, &named] {
        for name in ["files", "history", "branch_x"] {
            let sql = format!("CREATE TABLE o.db.t.{name} USING iceberg AS SELECT 1L AS id");
            let e = text(s, &sql).unwrap_err();
            let class = ErrorClass::KrishivUnsupportedFeature;
            assert_eq!(e.error_class(), class, "{sql}: {e}");
        }
    }
}

/// Denies `privilege` (`None`: every one) on these tables, and allows the rest.
struct Deny(&'static [&'static [&'static str]], Option<Privilege>);

impl AccessPolicy for Deny {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let named = |t: &krishiv_plan::analyzer::TableIdent| {
            let parts: Vec<&str> = t.namespace.iter().chain([&t.name]).map(|p| &**p).collect();
            self.0.contains(&&parts[..])
        };
        let denied = self.1.is_none_or(|p| p == privilege)
            && matches!(securable, Securable::Table(t) if named(t));
        Box::pin(std::future::ready(Ok(if denied {
            AccessDecision::Deny {
                reason: "closed".to_owned(),
            }
        } else {
            AccessDecision::Allow
        })))
    }
}

/// A catalog with `db.t` when `table`, and no table `db.t.files`.
fn maybe(root: &Path, table: bool) -> Server {
    let written = write_table(root).unwrap();
    let load = serde_json::json!({
        "metadata-location": written.metadata_location,
        "metadata": written.metadata,
        "config": {},
    })
    .to_string();
    serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces/db/tables/t" if table => Reply::Json(200, load.clone()),
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    })
}

/// Who may write the name `t.files` and not the table `t` is not told whether there is a `t`.
#[test]
fn a_write_of_a_derived_name_does_not_tell_of_the_table() {
    for sql in [
        "INSERT INTO o.db.t.files VALUES (1)",
        "INSERT INTO o.db.t.history VALUES (1)",
        "INSERT INTO o.db.t.branch_b VALUES (1)",
        "DELETE FROM o.db.t.files",
    ] {
        let [with, without] = [true, false].map(|table| {
            let dir = tempfile::tempdir().unwrap();
            let server = maybe(dir.path(), table);
            let closed = Deny(&[&["db", "t"]], Some(Privilege::Modify));
            denied(&with_policy(&server, Arc::new(closed)), sql)
        });
        assert_eq!(with, without, "{sql}");
    }
}

/// The manifests and manifest lists below `dir`.
fn manifests(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(manifests(&path));
        } else if path.extension().is_some_and(|e| e == "avro") {
            found.push(path);
        }
    }
    found
}

/// `EXPLAIN` by who may only browse `t` reads no manifest and is the same text whatever the range names or holds.
#[test]
fn an_explain_without_select_opens_no_metadata_table() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path());
    let owner = with_policy(&server, Arc::new(AllowAll));
    for sql in [
        "CREATE TABLE o.db.t (id BIGINT) USING iceberg",
        "INSERT INTO o.db.t VALUES (1), (2), (3)",
        "INSERT INTO o.db.t VALUES (4)",
        "ALTER TABLE o.db.t SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
        "DELETE FROM o.db.t WHERE id = 2",
    ] {
        ok(&owner, sql);
    }
    let browser = with_policy(
        &server,
        Arc::new(Deny(&[&["db", "t"]], Some(Privilege::Select))),
    );
    let of = |s: &Session, mode: &str, name: &str, options: &str| {
        let sql = format!("EXPLAIN {mode} SELECT count(*) FROM o.db.t.{name} {options}");
        ok(s, &sql)
    };
    let ids = {
        let sql = "SELECT snapshot_id FROM o.db.t.snapshots ORDER BY committed_at";
        let rows = block_on(async { owner.sql(sql).await?.collect().await }).unwrap();
        let ids = rows.iter().flat_map(|b| {
            use arrow_array::cast::AsArray;
            let ids = b.column(0).as_primitive::<arrow_array::types::Int64Type>();
            ids.values().to_vec()
        });
        ids.collect::<Vec<i64>>()
    };
    let range = |key: &str, value: i64| (format!("WITH ('{key}' = '{value}')"), value.to_string());
    let ranges = [
        range("end-snapshot-id", ids[1]),
        // No such snapshot, and the range whose snapshot has a delete file.
        range("end-snapshot-id", 987_654_321),
        range("start-snapshot-id", ids[1]),
        // Before the first snapshot.
        range("end-timestamp", 86_400_001),
    ];
    let texts = |mode: &str| -> Vec<String> {
        let changes = ranges.iter().map(|(options, value)| {
            let text = of(&browser, mode, "changes", options);
            let key = options.split('\'').nth(1).unwrap();
            text.replace(value, "?").replace(key, "?")
        });
        let files = ["all_files", "files", "manifests"].map(|t| of(&browser, mode, t, ""));
        changes.chain(files).collect()
    };
    let modes = ["", "FORMATTED", "EXTENDED"];
    let before = modes.map(texts);
    for (mode, found) in modes.iter().zip(&before) {
        for (text, (options, _)) in found.iter().zip(&ranges) {
            assert!(text.contains("Statistics withheld"), "{mode}: {text}");
            assert_eq!(*text, found[0], "{mode} {options}");
        }
    }
    // With `SELECT` the range is resolved, and one that is not there is refused.
    assert!(of(&owner, "", "changes", &ranges[0].0).contains("Physical"));
    let missing = of(&owner, "", "changes", &ranges[1].0);
    assert_ne!(missing, of(&owner, "", "changes", &ranges[0].0));
    // No manifest is read: the plans are the same without them.
    let gone = manifests(dir.path());
    assert!(gone.len() > 3, "{gone:?}");
    for file in gone {
        std::fs::remove_file(file).unwrap();
    }
    assert_eq!(modes.map(texts), before);
}
