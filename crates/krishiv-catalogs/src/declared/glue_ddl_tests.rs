// SPDX-License-Identifier: Apache-2.0
//! DDL on a declared Glue catalog, through SQL, over a fake of the Glue service with several tables.
#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeMap;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use serde_json::{Value, json};

use super::GlueFactory;
use super::read_tests::{pairs, rows};
use crate::http_test_server::{Reply, Server, serve};

/// What the fake service holds.
#[derive(Default)]
struct Held {
    databases: BTreeMap<String, Value>,
    /// By database and name: the entry and its version.
    tables: BTreeMap<(String, String), (Value, u64)>,
    calls: Vec<String>,
    /// Applies the next call of this name, then loses its answer.
    lose_answer: Option<String>,
    /// Commits to this table right after the next `CreateTable`, before its caller looks again.
    commit_after_create: Option<(String, String)>,
    /// `commit_after_create` commits twice.
    commit_twice: bool,
    /// Applies the next `CreateTable`, answers that the table exists, and sets `blind`.
    create_exists_then_blind: bool,
    /// Every `GetTable` fails.
    blind: bool,
}

struct Fake {
    server: Server,
    held: Arc<Mutex<Held>>,
    dir: tempfile::TempDir,
}

fn refuse(code: &str) -> Reply {
    Reply::Json(
        400,
        json!({"__type": format!("com.amazonaws.glue#{code}"), "Message": "no"}).to_string(),
    )
}

fn answer(held: &mut Held, call: &str, body: &Value) -> Reply {
    let text = |v: &Value| v.as_str().unwrap_or("").to_owned();
    let done = || Reply::Json(200, "{}".to_owned());
    let database = text(&body["DatabaseName"]);
    let key = (database.clone(), text(&body["Name"]));
    let input = body["TableInput"].clone();
    let named = (database.clone(), text(&input["Name"]));
    match call {
        "GetDatabase" => match held.databases.get(&key.1) {
            Some(d) => Reply::Json(200, json!({"Database": d}).to_string()),
            None => refuse("EntityNotFoundException"),
        },
        "CreateDatabase" => {
            let input = body["DatabaseInput"].clone();
            let name = text(&input["Name"]);
            if held.databases.contains_key(&name) {
                return refuse("AlreadyExistsException");
            }
            held.databases.insert(name, input);
            done()
        }
        "DeleteDatabase" => {
            // Glue deletes the tables with the database, so the catalog has to look first.
            held.tables.retain(|(d, _), _| *d != key.1);
            match held.databases.remove(&key.1) {
                Some(_) => done(),
                None => refuse("EntityNotFoundException"),
            }
        }
        "GetTables" => {
            let list: Vec<&Value> = held
                .tables
                .iter()
                .filter(|((d, _), _)| *d == database)
                .map(|(_, (t, _))| t)
                .collect();
            Reply::Json(200, json!({"TableList": list}).to_string())
        }
        "GetTable" if held.blind => refuse("InternalServiceException"),
        "GetTable" => match held.tables.get(&key) {
            Some((t, version)) => {
                let mut t = t.clone();
                t["DatabaseName"] = json!(database);
                t["VersionId"] = json!(version.to_string());
                Reply::Json(200, json!({"Table": t}).to_string())
            }
            None => refuse("EntityNotFoundException"),
        },
        "CreateTable" => {
            if !held.databases.contains_key(&database) {
                return refuse("EntityNotFoundException");
            }
            if held.tables.contains_key(&named) {
                return refuse("AlreadyExistsException");
            }
            held.tables.insert(named, (input, 0));
            if std::mem::take(&mut held.create_exists_then_blind) {
                held.blind = true;
                return refuse("AlreadyExistsException");
            }
            if let Some(other) = held.commit_after_create.take() {
                let (t, version) = held.tables.get_mut(&other).unwrap();
                t["Parameters"]["previous_metadata_location"] =
                    t["Parameters"]["metadata_location"].clone();
                t["Parameters"]["metadata_location"] = json!("file:///other/writer.metadata.json");
                *version += 1;
                if held.commit_twice {
                    let (t, version) = held.tables.get_mut(&other).unwrap();
                    t["Parameters"]["previous_metadata_location"] =
                        t["Parameters"]["metadata_location"].clone();
                    t["Parameters"]["metadata_location"] =
                        json!("file:///other/writer-2.metadata.json");
                    *version += 1;
                }
            }
            done()
        }
        "UpdateTable" => match held.tables.get_mut(&named) {
            None => refuse("EntityNotFoundException"),
            Some((_, version)) if text(&body["VersionId"]) != version.to_string() => {
                refuse("ConcurrentModificationException")
            }
            Some((t, version)) => {
                *t = input;
                *version += 1;
                done()
            }
        },
        "DeleteTable" => match held.tables.remove(&key) {
            Some(_) => done(),
            None => refuse("EntityNotFoundException"),
        },
        _ => refuse("InvalidInputException"),
    }
}

impl Fake {
    /// A service with the empty databases `db` and `other`.
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut held = Held::default();
        for name in ["db", "other"] {
            let location = format!("file://{}/{name}.db", dir.path().display());
            held.databases.insert(
                name.to_owned(),
                json!({"Name": name, "LocationUri": location}),
            );
        }
        let held = Arc::new(Mutex::new(held));
        let shared = Arc::clone(&held);
        let server = serve(move |r| {
            let call = r
                .header("x-amz-target")
                .and_then(|t| t.strip_prefix("AWSGlue."))
                .unwrap_or("")
                .to_owned();
            let body: Value = serde_json::from_str(&r.body).unwrap_or(Value::Null);
            let mut held = shared.lock().unwrap();
            held.calls.push(call.clone());
            let reply = answer(&mut held, &call, &body);
            if held.lose_answer.as_deref() == Some(call.as_str()) {
                held.lose_answer = None;
                return Reply::Json(
                    500,
                    r#"{"__type": "InternalServiceException", "Message": "lost"}"#.to_owned(),
                );
            }
            reply
        });
        Self { server, held, dir }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap()
    }

    fn tables(&self) -> Vec<(String, String)> {
        self.held().tables.keys().cloned().collect()
    }

    fn parameter(&self, database: &str, name: &str, key: &str) -> Option<String> {
        let held = self.held();
        let (t, _) = held.tables.get(&(database.to_owned(), name.to_owned()))?;
        Some(t["Parameters"][key].as_str()?.to_owned())
    }

    fn session_with(&self, extra: &[(&str, &str)]) -> Session {
        let secret = secret_file(self.dir.path());
        let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(GlueFactory));
        for (k, v) in [
            ("type", "glue"),
            ("option.region", "eu-west-1"),
            ("option.endpoint", self.server.base.as_str()),
            ("option.accessKeyId", "AKIDEXAMPLE"),
            ("option.secretAccessKey", secret.as_str()),
        ]
        .iter()
        .chain(extra)
        {
            setup = setup.setting(format!("krishiv.catalog.gl.{k}"), *v);
        }
        let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
        Session::builder().runtime(runtime).build().unwrap()
    }

    fn session(&self) -> Session {
        self.session_with(&[("option.write", "true")])
    }
}

/// `file:<path>` of an owner-only file with a test key.
fn secret_file(dir: &Path) -> String {
    let path = dir.join("secret");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(b"test-secret").unwrap();
    f.set_permissions(std::fs::Permissions::from_mode(0o600))
        .unwrap();
    format!("file:{}", path.display())
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

#[track_caller]
fn ok(s: &Session, sql: &str) {
    let ran = run(s, sql).map_err(|e| e.to_string());
    assert_eq!(ran, Ok(()), "{sql}");
}

/// The error class of a statement that must fail.
#[track_caller]
fn class(s: &Session, sql: &str) -> String {
    let ran = run(s, sql);
    assert!(ran.is_err(), "{sql}: expected an error");
    ran.unwrap_err().error_class().name().to_owned()
}

const CREATE: &str = "CREATE TABLE gl.db.t (id BIGINT, name STRING) USING iceberg";
const READ: &str = "SELECT id, name FROM gl.db.t ORDER BY id";

#[test]
fn a_created_table_takes_rows_and_is_dropped() {
    let fake = Fake::start();
    let s = fake.session();
    ok(&s, CREATE);
    assert_eq!(
        fake.parameter("db", "t", "table_type").as_deref(),
        Some("ICEBERG")
    );
    let first = fake.parameter("db", "t", "metadata_location").unwrap();
    assert!(first.contains("/db.db/t/metadata/00000-"), "{first}");
    ok(&s, "INSERT INTO gl.db.t VALUES (1, 'a'), (2, 'b')");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(class(&s, CREATE), "TABLE_OR_VIEW_ALREADY_EXISTS");
    ok(
        &s,
        "CREATE TABLE IF NOT EXISTS gl.db.t (x INT) USING iceberg",
    );
    ok(&s, "DROP TABLE gl.db.t");
    assert_eq!(fake.tables(), []);
    // The entry only: the files stay, as in Spark without PURGE.
    assert!(Path::new(first.trim_start_matches("file://")).exists());
    assert_eq!(class(&s, "DROP TABLE gl.db.t"), "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn a_create_whose_answer_is_lost_is_found_done() {
    let fake = Fake::start();
    let s = fake.session();
    fake.held().lose_answer = Some("CreateTable".to_owned());
    ok(&s, CREATE);
    assert_eq!(rows(&s, READ), pairs(&[]));
}

#[test]
fn a_create_that_was_built_on_before_its_answer_was_lost_is_found_done() {
    let fake = Fake::start();
    let s = fake.session();
    {
        let mut held = fake.held();
        held.lose_answer = Some("CreateTable".to_owned());
        held.commit_after_create = Some(("db".to_owned(), "t".to_owned()));
    }
    ok(&s, CREATE);
    // The other writer's metadata names the first file, so it must not be deleted as that of a failed create.
    let first = fake
        .parameter("db", "t", "previous_metadata_location")
        .unwrap();
    assert!(Path::new(first.trim_start_matches("file://")).exists());
}

#[test]
fn a_create_built_on_twice_before_its_answer_was_lost_is_found_done() {
    let fake = Fake::start();
    let s = fake.session();
    {
        let mut held = fake.held();
        held.lose_answer = Some("CreateTable".to_owned());
        held.commit_after_create = Some(("db".to_owned(), "t".to_owned()));
        held.commit_twice = true;
    }
    ok(&s, CREATE);
    // Neither location names the first file now, but it is committed and must stay.
    let location =
        fake.held().tables[&("db".to_owned(), "t".to_owned())].0["StorageDescriptor"]["Location"]
            .as_str()
            .unwrap()
            .to_owned();
    let metadata = Path::new(location.trim_start_matches("file://")).join("metadata");
    assert_eq!(std::fs::read_dir(metadata).unwrap().count(), 1);
}

/// "Already exists" may be the answer to a repeat of this very create: when the entry cannot be read, the outcome is
/// not known, and the file it may name stays.
#[test]
fn a_create_answered_exists_that_cannot_be_checked_keeps_its_file() {
    let fake = Fake::start();
    let s = fake.session();
    fake.held().create_exists_then_blind = true;
    assert_eq!(class(&s, CREATE), "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN");
    fake.held().blind = false;
    assert_eq!(rows(&fake.session(), READ), pairs(&[]));
}

#[test]
fn writers_in_two_sessions_both_land() {
    let fake = Fake::start();
    let (a, b) = (fake.session(), fake.session());
    ok(&a, CREATE);
    // `b` holds the table's first metadata when `a` commits.
    assert_eq!(rows(&b, READ), pairs(&[]));
    ok(&a, "INSERT INTO gl.db.t VALUES (1, 'a')");
    ok(&b, "INSERT INTO gl.db.t VALUES (2, 'b')");
    assert_eq!(rows(&fake.session(), READ), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn schemas_are_created_and_dropped_only_when_empty() {
    let fake = Fake::start();
    let warehouse = format!("file://{}", fake.dir.path().display());
    let s = fake.session_with(&[("option.write", "true"), ("warehouse", &warehouse)]);
    ok(&s, "CREATE SCHEMA gl.fresh COMMENT 'new'");
    assert_eq!(class(&s, "CREATE SCHEMA gl.fresh"), "SCHEMA_ALREADY_EXISTS");
    assert_eq!(fake.held().databases["fresh"]["Description"], "new");
    ok(&s, "CREATE TABLE gl.fresh.t (id BIGINT) USING iceberg");
    let at = fake.parameter("fresh", "t", "metadata_location").unwrap();
    assert!(
        at.starts_with(&format!("{warehouse}/fresh.db/t/metadata/")),
        "{at}"
    );
    for sql in ["DROP SCHEMA gl.fresh", "DROP SCHEMA gl.fresh CASCADE"] {
        assert_eq!(class(&s, sql), "SCHEMA_NOT_EMPTY", "{sql}");
    }
    // Glue would have deleted the table with the database.
    assert!(!fake.held().calls.iter().any(|c| c == "DeleteDatabase"));
    ok(&s, "DROP TABLE gl.fresh.t");
    ok(&s, "DROP SCHEMA gl.fresh");
    assert_eq!(class(&s, "DROP SCHEMA gl.fresh"), "SCHEMA_NOT_FOUND");
    assert_eq!(
        class(&s, "CREATE TABLE gl.fresh.t (id BIGINT) USING iceberg"),
        "SCHEMA_NOT_FOUND"
    );
}

#[test]
fn a_rename_moves_the_entry_and_keeps_the_rows() {
    let fake = Fake::start();
    let s = fake.session();
    ok(&s, CREATE);
    ok(&s, "INSERT INTO gl.db.t VALUES (1, 'a')");
    let pointer = fake.parameter("db", "t", "metadata_location");
    ok(&s, "ALTER TABLE gl.db.t RENAME TO other.t2");
    assert_eq!(fake.tables(), [("other".to_owned(), "t2".to_owned())]);
    assert_eq!(fake.parameter("other", "t2", "metadata_location"), pointer);
    assert_eq!(class(&s, READ), "TABLE_OR_VIEW_NOT_FOUND");
    ok(&s, "INSERT INTO gl.other.t2 VALUES (2, 'b')");
    ok(&s, "ALTER TABLE gl.other.t2 RENAME TO gl.db.t");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn a_rename_that_cannot_be_done_changes_nothing() {
    let fake = Fake::start();
    let s = fake.session();
    ok(&s, CREATE);
    ok(&s, "CREATE TABLE gl.db.u (id BIGINT) USING iceberg");
    let before = fake.tables();
    for (sql, expected) in [
        (
            "ALTER TABLE gl.db.t RENAME TO db.u",
            "TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        ("ALTER TABLE gl.db.t RENAME TO nope.t", "SCHEMA_NOT_FOUND"),
        (
            "ALTER TABLE gl.db.missing RENAME TO db.v",
            "TABLE_OR_VIEW_NOT_FOUND",
        ),
    ] {
        assert_eq!(class(&s, sql), expected, "{sql}");
    }
    assert_eq!(fake.tables(), before);
}

#[test]
fn a_commit_during_a_rename_is_not_lost() {
    let fake = Fake::start();
    let s = fake.session();
    ok(&s, CREATE);
    fake.held().commit_after_create = Some(("db".to_owned(), "t".to_owned()));
    assert!(run(&s, "ALTER TABLE gl.db.t RENAME TO db.t2").is_err());
    // The copy is gone and the other writer's commit stands under the old name.
    assert_eq!(fake.tables(), [("db".to_owned(), "t".to_owned())]);
    assert_eq!(
        fake.parameter("db", "t", "metadata_location").as_deref(),
        Some("file:///other/writer.metadata.json")
    );
}

#[test]
fn what_is_not_supported_is_refused_before_any_change() {
    let fake = Fake::start();
    let s = fake.session();
    ok(&s, CREATE);
    fake.held().tables.insert(
        ("db".to_owned(), "h".to_owned()),
        (
            json!({"Name": "h", "TableType": "EXTERNAL_TABLE", "Parameters": {},
                "StorageDescriptor": {"Location": "file:///nowhere/h"}}),
            0,
        ),
    );
    let before = fake.tables();
    for sql in [
        "DROP TABLE gl.db.t PURGE",
        "DROP TABLE gl.db.h",
        "ALTER TABLE gl.db.h RENAME TO db.h2",
        "CREATE TABLE gl.db.q (id BIGINT) USING csv",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
    }
    assert_eq!(fake.tables(), before);
}

#[test]
fn a_catalog_without_write_refuses_ddl() {
    let fake = Fake::start();
    let s = fake.session_with(&[]);
    for sql in [
        "CREATE TABLE gl.db.n (id BIGINT) USING iceberg",
        "DROP TABLE gl.db.t",
        "CREATE SCHEMA gl.s",
        "DROP SCHEMA gl.other",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
    }
    let held = fake.held();
    let wrote = |c: &String| !c.starts_with("Get");
    assert!(!held.calls.iter().any(wrote), "{:?}", held.calls);
}

/// CTAS, `REPLACE TABLE`, `CREATE OR REPLACE TABLE` and RTAS, with the rows each leaves.
#[test]
fn ctas_and_replace_write_the_table_once() {
    let fake = Fake::start();
    let s = fake.session();
    let created = "CREATE TABLE gl.db.t USING iceberg AS SELECT 1L AS id, 'a' AS name";
    ok(&s, created);
    ok(&s, "INSERT INTO gl.db.t VALUES (2, 'b')");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(class(&s, created), "TABLE_OR_VIEW_ALREADY_EXISTS");
    let before = fake.parameter("db", "t", "metadata_location");
    // The replacement may read the table it replaces.
    ok(
        &s,
        "REPLACE TABLE gl.db.t USING iceberg AS SELECT id + 1 AS id, name FROM gl.db.t",
    );
    assert_eq!(rows(&s, READ), pairs(&[(2, "a"), (3, "b")]));
    assert_eq!(
        fake.parameter("db", "t", "previous_metadata_location"),
        before
    );
    ok(
        &s,
        "CREATE OR REPLACE TABLE gl.db.t (name STRING, id BIGINT) USING iceberg",
    );
    assert_eq!(rows(&s, READ), pairs(&[]));
    assert_eq!(
        class(&s, "REPLACE TABLE gl.db.missing AS SELECT 1L AS id"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(fake.tables(), [("db".to_owned(), "t".to_owned())]);
}
