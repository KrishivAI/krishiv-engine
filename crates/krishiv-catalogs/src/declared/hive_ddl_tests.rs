// SPDX-License-Identifier: Apache-2.0
//! DDL on a declared Hive catalog, through SQL, over the stateful fake metastore.
#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::sync::{Arc, Barrier};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::HiveFactory;
use super::read_tests::{pairs, rows};
use crate::hive::fake_metastore::{AlterFault, FakeMetastore, State, iceberg_table};
use crate::hive::value::TValue;

/// A metastore with the empty databases `db` and `other` under `dir`.
fn metastore(dir: &Path) -> FakeMetastore {
    let mut state = State::default();
    for name in ["db", "other"] {
        let location = format!("file://{}/{name}.db", dir.display());
        state.databases.insert(
            name.to_owned(),
            TValue::Struct(vec![
                (1, TValue::string(name)),
                (3, TValue::string(&location)),
            ]),
        );
    }
    FakeMetastore::start(state)
}

fn session_with(fake: &FakeMetastore, extra: &[(&str, &str)]) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(HiveFactory))
        .setting("krishiv.catalog.hms.type", "hive")
        .setting(
            "krishiv.catalog.hms.uri",
            format!("thrift://{}", fake.address),
        );
    for (k, v) in extra {
        setup = setup.setting(*k, *v);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn session(fake: &FakeMetastore) -> Session {
    session_with(fake, &[("krishiv.catalog.hms.option.write", "true")])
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

fn parameter(fake: &FakeMetastore, table: (&str, &str), key: &str) -> Option<String> {
    let state = fake.state();
    state
        .tables
        .get(&(table.0.to_owned(), table.1.to_owned()))?
        .field(9)?
        .as_string_map()?
        .get(key)
        .cloned()
}

fn tables(fake: &FakeMetastore) -> Vec<(String, String)> {
    fake.state().tables.keys().cloned().collect()
}

const CREATE: &str = "CREATE TABLE hms.db.t (id BIGINT, name STRING) USING iceberg";
const READ: &str = "SELECT id, name FROM hms.db.t ORDER BY id";

#[test]
fn a_created_table_takes_rows_and_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    assert_eq!(
        parameter(&fake, ("db", "t"), "table_type").as_deref(),
        Some("ICEBERG")
    );
    let first = parameter(&fake, ("db", "t"), "metadata_location").unwrap();
    assert!(first.contains("/db.db/t/metadata/00000-"), "{first}");
    assert_eq!(rows(&s, READ), pairs(&[]));
    ok(&s, "INSERT INTO hms.db.t VALUES (1, 'a'), (2, 'b')");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(
        parameter(&fake, ("db", "t"), "previous_metadata_location"),
        Some(first.clone())
    );
    ok(&s, "DROP TABLE hms.db.t");
    assert_eq!(tables(&fake), []);
    // The metastore's entry only: the files stay, as in Spark without PURGE.
    assert!(Path::new(first.trim_start_matches("file://")).exists());
    assert_eq!(class(&s, "DROP TABLE hms.db.t"), "TABLE_OR_VIEW_NOT_FOUND");
    ok(&s, "DROP TABLE IF EXISTS hms.db.t");
}

#[test]
fn a_taken_name_is_refused_or_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    ok(&s, "INSERT INTO hms.db.t VALUES (1, 'a')");
    let before = parameter(&fake, ("db", "t"), "metadata_location");
    assert_eq!(class(&s, CREATE), "TABLE_OR_VIEW_ALREADY_EXISTS");
    ok(
        &s,
        "CREATE TABLE IF NOT EXISTS hms.db.t (other INT) USING iceberg",
    );
    assert_eq!(parameter(&fake, ("db", "t"), "metadata_location"), before);
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
    assert_eq!(
        class(&s, "CREATE TABLE hms.nope.t (id BIGINT) USING iceberg"),
        "SCHEMA_NOT_FOUND"
    );
}

#[test]
fn one_of_two_racing_creators_wins() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let start = Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|scope| {
        let run_one = || {
            let s = session(&fake);
            start.wait();
            run(&s, CREATE)
        };
        let threads = [scope.spawn(run_one), scope.spawn(run_one)];
        threads.map(|t| t.join().unwrap()).into()
    });
    let lost: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].error_class().name(), "TABLE_OR_VIEW_ALREADY_EXISTS");
    // The winner's metadata file is there and reads.
    assert_eq!(rows(&session(&fake), READ), pairs(&[]));
}

#[test]
fn a_create_that_was_built_on_before_its_answer_was_lost_is_found_done() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    let newer = format!(
        "file://{}/db.db/t/metadata/00001-b.json",
        dir.path().display()
    );
    fake.state().lose_create_after_commit = vec![newer.clone()];
    ok(&s, CREATE);
    assert_eq!(
        parameter(&fake, ("db", "t"), "metadata_location"),
        Some(newer)
    );
    // The other writer's metadata names the first file, so it must not be deleted as that of a failed create.
    let first = parameter(&fake, ("db", "t"), "previous_metadata_location").unwrap();
    assert!(Path::new(first.trim_start_matches("file://")).exists());
}

#[test]
fn a_create_built_on_twice_before_its_answer_was_lost_is_found_done() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    fake.state().lose_create_after_commit = ["00001-b", "00002-c"]
        .map(|n| format!("file://{}/db.db/t/metadata/{n}.json", dir.path().display()))
        .to_vec();
    ok(&s, CREATE);
    // Neither location names the first file now, but it is committed and must stay.
    let files = std::fs::read_dir(dir.path().join("db.db/t/metadata")).unwrap();
    assert_eq!(files.count(), 1);
}

/// "Already exists" may be the answer to a retry of this very create: when the entry cannot be read, the outcome is
/// not known, and the file it may name stays.
#[test]
fn a_create_answered_exists_that_cannot_be_checked_keeps_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    fake.state().create_exists_then_blind = true;
    assert_eq!(class(&s, CREATE), "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN");
    fake.state().blind = false;
    assert_eq!(rows(&session(&fake), READ), pairs(&[]));
}

#[test]
fn writers_in_two_sessions_both_land() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let (a, b) = (session(&fake), session(&fake));
    ok(&a, CREATE);
    // `b` holds the table's first metadata when `a` commits.
    assert_eq!(rows(&b, READ), pairs(&[]));
    ok(&a, "INSERT INTO hms.db.t VALUES (1, 'a')");
    ok(&b, "INSERT INTO hms.db.t VALUES (2, 'b')");
    assert_eq!(rows(&session(&fake), READ), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn partitions_and_properties_reach_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(
        &s,
        "CREATE TABLE hms.db.p (id BIGINT, name STRING) USING iceberg PARTITIONED BY (name) \
         COMMENT 'people' TBLPROPERTIES ('owner.team' = 'x')",
    );
    let get = |k: &str| parameter(&fake, ("db", "p"), k);
    assert_eq!(get("comment").as_deref(), Some("people"));
    assert_eq!(get("owner.team").as_deref(), Some("x"));
    assert!(get("default-partition-spec").unwrap().contains("identity"));
    ok(&s, "INSERT INTO hms.db.p VALUES (1, 'a'), (2, 'b')");
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.p WHERE name = 'b'"),
        pairs(&[(2, "b")])
    );
}

/// As Spark 4.1.0 with Iceberg 1.12.0 (run): `USING` a file format makes an Iceberg table that writes it, no
/// `USING` sets no format, and `NOT NULL` is kept whatever `USING` says.
#[test]
fn a_file_format_in_using_makes_an_iceberg_table() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    for (table, using, format) in [
        ("p", "USING PARQUET", Some("parquet")),
        ("o", "USING orc", Some("orc")),
        ("i", "USING iceberg", None),
        ("n", "", None),
    ] {
        ok(
            &s,
            &format!(
                "CREATE TABLE hms.db.{table} (id INT NOT NULL, s STRUCT<x: INT NOT NULL>) {using}"
            ),
        );
        let get = |k: &str| parameter(&fake, ("db", table), k);
        assert_eq!(get("table_type").as_deref(), Some("ICEBERG"), "{table}");
        assert_eq!(get("write.format.default").as_deref(), format, "{table}");
        let schema = get("current-schema").unwrap();
        assert_eq!(schema.matches("\"required\":true").count(), 2, "{schema}");
    }
    ok(&s, "INSERT INTO hms.db.p SELECT 1, named_struct('x', 2)");
    assert!(
        run(
            &s,
            "INSERT INTO hms.db.p SELECT CAST(NULL AS INT), named_struct('x', 2)"
        )
        .is_err()
    );
}

#[test]
fn a_location_given_is_used() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    let location = format!("file://{}/elsewhere", dir.path().display());
    ok(&s, &format!("{CREATE} LOCATION '{location}'"));
    let pointer = parameter(&fake, ("db", "t"), "metadata_location").unwrap();
    assert!(
        pointer.starts_with(&format!("{location}/metadata/")),
        "{pointer}"
    );
}

#[test]
fn schemas_are_created_and_dropped_only_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let warehouse = format!("file://{}", dir.path().display());
    let s = session_with(
        &fake,
        &[
            ("krishiv.catalog.hms.option.write", "true"),
            ("krishiv.catalog.hms.warehouse", &warehouse),
        ],
    );
    ok(&s, "CREATE SCHEMA hms.fresh COMMENT 'new'");
    assert_eq!(
        class(&s, "CREATE SCHEMA hms.fresh"),
        "SCHEMA_ALREADY_EXISTS"
    );
    ok(&s, "CREATE SCHEMA IF NOT EXISTS hms.fresh");
    {
        let state = fake.state();
        let db = state.databases.get("fresh").unwrap();
        assert_eq!(db.field(2), Some(&TValue::string("new")));
        let location = TValue::string(&format!("{warehouse}/fresh.db"));
        assert_eq!(db.field(3), Some(&location));
    }
    ok(&s, "CREATE TABLE hms.fresh.t (id BIGINT) USING iceberg");
    // Iceberg's catalog refuses a schema with tables, CASCADE or not.
    for sql in ["DROP SCHEMA hms.fresh", "DROP SCHEMA hms.fresh CASCADE"] {
        assert_eq!(class(&s, sql), "SCHEMA_NOT_EMPTY", "{sql}");
    }
    assert_eq!(tables(&fake).len(), 1);
    ok(&s, "DROP TABLE hms.fresh.t");
    ok(&s, "DROP SCHEMA hms.fresh");
    assert_eq!(class(&s, "DROP SCHEMA hms.fresh"), "SCHEMA_NOT_FOUND");
    ok(&s, "DROP SCHEMA IF EXISTS hms.fresh");
}

#[test]
fn a_rename_moves_the_entry_and_keeps_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    ok(&s, "INSERT INTO hms.db.t VALUES (1, 'a')");
    let pointer = parameter(&fake, ("db", "t"), "metadata_location");
    ok(&s, "ALTER TABLE hms.db.t RENAME TO other.t2");
    assert_eq!(tables(&fake), [("other".to_owned(), "t2".to_owned())]);
    assert_eq!(
        parameter(&fake, ("other", "t2"), "metadata_location"),
        pointer
    );
    // The old name is gone from the cache too, and the new one writes.
    assert_eq!(class(&s, READ), "TABLE_OR_VIEW_NOT_FOUND");
    ok(&s, "INSERT INTO hms.other.t2 VALUES (2, 'b')");
    ok(&s, "ALTER TABLE hms.other.t2 RENAME TO hms.db.t");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    // Every lock taken for a rename or a commit was released.
    let state = fake.state();
    assert!(state.held.is_empty());
}

#[test]
fn a_rename_that_cannot_be_done_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    ok(&s, "CREATE TABLE hms.db.u (id BIGINT) USING iceberg");
    let before = tables(&fake);
    for (sql, expected) in [
        (
            "ALTER TABLE hms.db.t RENAME TO db.u",
            "TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        ("ALTER TABLE hms.db.t RENAME TO nope.t", "SCHEMA_NOT_FOUND"),
        (
            "ALTER TABLE hms.db.missing RENAME TO db.v",
            "TABLE_OR_VIEW_NOT_FOUND",
        ),
    ] {
        assert_eq!(class(&s, sql), expected, "{sql}");
    }
    assert_eq!(tables(&fake), before);
}

#[test]
fn a_rename_whose_answer_is_lost_is_found_done() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    fake.state()
        .alter_faults
        .push_back(AlterFault::LoseAfterApply);
    ok(&s, "ALTER TABLE hms.db.t RENAME TO db.t2");
    assert_eq!(tables(&fake), [("db".to_owned(), "t2".to_owned())]);
    // Lost before it was applied: an error, and the table is still under its name.
    fake.state()
        .alter_faults
        .push_back(AlterFault::LoseBeforeApply);
    assert!(run(&s, "ALTER TABLE hms.db.t2 RENAME TO db.t3").is_err());
    assert_eq!(tables(&fake), [("db".to_owned(), "t2".to_owned())]);
    assert!(fake.state().held.is_empty());
}

#[test]
fn what_is_not_supported_is_refused_before_any_change() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    // A Hive table beside it: no `table_type = ICEBERG`.
    let mut hive = iceberg_table("db", "h", "", "file:///nowhere/h");
    if let TValue::Struct(fields) = &mut hive {
        for (id, v) in fields.iter_mut() {
            if *id == 9 {
                *v = TValue::string_map(&std::collections::BTreeMap::new());
            }
        }
    }
    fake.state()
        .tables
        .insert(("db".to_owned(), "h".to_owned()), hive);
    let before = tables(&fake);
    for sql in [
        "DROP TABLE hms.db.t PURGE",
        "DROP TABLE hms.db.h",
        "ALTER TABLE hms.db.h RENAME TO db.h2",
        "CREATE TABLE hms.db.q (id BIGINT) USING csv",
        "REPLACE TABLE hms.db.h (id BIGINT) USING iceberg",
        "CREATE OR REPLACE TABLE hms.db.h USING iceberg AS SELECT 1L AS id",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
    }
    assert_eq!(tables(&fake), before);
}

#[test]
fn a_catalog_without_write_refuses_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let written = write_table(dir.path()).unwrap();
    fake.state().tables.insert(
        ("db".to_owned(), "t".to_owned()),
        iceberg_table("db", "t", &written.metadata_location, &written.location),
    );
    let s = session_with(&fake, &[]);
    for sql in [
        "CREATE TABLE hms.db.n (id BIGINT) USING iceberg",
        "DROP TABLE hms.db.t",
        "ALTER TABLE hms.db.t RENAME TO db.t2",
        "CREATE SCHEMA hms.s",
        "DROP SCHEMA hms.other",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
    }
    let state = fake.state();
    let wrote = |c: &String| {
        ["create_", "drop_", "alter_", "lock"]
            .iter()
            .any(|p| c.starts_with(p))
    };
    assert!(!state.calls.iter().any(wrote), "{:?}", state.calls);
}

/// A session over the real metastore of the interop run, or `None` when none is named.
fn interop_session() -> Option<Session> {
    let uri = std::env::var("KRISHIV_HMS_INTEROP_URI").ok()?;
    let warehouse = std::env::var("KRISHIV_HMS_INTEROP_WAREHOUSE").ok()?;
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(HiveFactory))
        .setting("krishiv.catalog.hms.type", "hive")
        .setting("krishiv.catalog.hms.uri", uri)
        .setting(
            "krishiv.catalog.hms.warehouse",
            format!("file://{warehouse}"),
        )
        .setting("krishiv.catalog.hms.option.write", "true");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Some(Session::builder().runtime(runtime).build().unwrap())
}

/// Against a real metastore (run by hand, skipped unless `KRISHIV_HMS_INTEROP_URI` is set): Krishiv makes a
/// schema, a table that two sessions write at once, a renamed one and a dropped one. Spark reads and appends
/// to them after (`tests/fixtures/iceberg-hms/spark-4.1/README.md`).
#[test]
fn a_real_metastore_takes_ddl() {
    let Some(s) = interop_session() else { return };
    ok(&s, "CREATE SCHEMA IF NOT EXISTS hms.interop_ddl");
    for table in ["made", "old_name", "new_name", "gone"] {
        ok(&s, &format!("DROP TABLE IF EXISTS hms.interop_ddl.{table}"));
    }
    for table in ["made", "old_name", "gone"] {
        ok(
            &s,
            &format!("CREATE TABLE hms.interop_ddl.{table} (id BIGINT, name STRING) USING iceberg"),
        );
    }
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        for id in [1, 2] {
            let start = &start;
            scope.spawn(move || {
                let s = interop_session().unwrap();
                start.wait();
                ok(
                    &s,
                    &format!("INSERT INTO hms.interop_ddl.made VALUES ({id}, 'krishiv')"),
                );
            });
        }
    });
    ok(
        &s,
        "INSERT INTO hms.interop_ddl.old_name VALUES (3, 'moved')",
    );
    ok(
        &s,
        "ALTER TABLE hms.interop_ddl.old_name RENAME TO interop_ddl.new_name",
    );
    ok(&s, "DROP TABLE hms.interop_ddl.gone");
    assert_eq!(class(&s, "DROP SCHEMA hms.interop_ddl"), "SCHEMA_NOT_EMPTY");
    let read = "SELECT id, name FROM hms.interop_ddl.made ORDER BY id";
    assert_eq!(
        rows(&interop_session().unwrap(), read),
        pairs(&[(1, "krishiv"), (2, "krishiv")])
    );
}

/// The last step of the same run: Krishiv reads the rows Spark appended to the tables made above.
#[test]
fn a_real_metastore_shows_what_spark_appended() {
    let Some(s) = interop_session() else { return };
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.interop_ddl.made ORDER BY id"),
        pairs(&[(1, "krishiv"), (2, "krishiv"), (9, "spark")])
    );
    assert_eq!(
        rows(
            &s,
            "SELECT id, name FROM hms.interop_ddl.new_name ORDER BY id"
        ),
        pairs(&[(3, "moved"), (9, "spark")])
    );
}

/// CTAS, `REPLACE TABLE`, `CREATE OR REPLACE TABLE` and RTAS, with the rows each leaves.
#[test]
fn ctas_and_replace_write_the_table_once() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(
        &s,
        "CREATE TABLE hms.db.src (id BIGINT, name STRING) USING iceberg",
    );
    ok(&s, "INSERT INTO hms.db.src VALUES (1, 'a'), (2, 'b')");
    ok(
        &s,
        "CREATE TABLE hms.db.t USING iceberg AS SELECT id, name FROM hms.db.src",
    );
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    ok(&s, "INSERT INTO hms.db.t VALUES (3, 'c')");
    // The replacement may read the table it replaces.
    ok(
        &s,
        "REPLACE TABLE hms.db.t USING iceberg AS SELECT id + 1 AS id, name FROM hms.db.t WHERE id > 1",
    );
    assert_eq!(rows(&s, READ), pairs(&[(3, "b"), (4, "c")]));
    ok(
        &s,
        "CREATE OR REPLACE TABLE hms.db.t (name STRING, id BIGINT) USING iceberg",
    );
    assert_eq!(rows(&s, READ), pairs(&[]));
    ok(&s, "INSERT INTO hms.db.t VALUES ('d', 5)");
    assert_eq!(rows(&s, READ), pairs(&[(5, "d")]));
    ok(
        &s,
        "CREATE OR REPLACE TABLE hms.db.fresh AS SELECT id, name FROM hms.db.t",
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM hms.db.fresh"),
        pairs(&[(5, "d")])
    );
}

/// A taken name, a missing table and a missing schema; none changes the catalog.
#[test]
fn a_ctas_or_replace_that_cannot_be_done_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    ok(&s, "INSERT INTO hms.db.t VALUES (1, 'a')");
    let as_select = "USING iceberg AS SELECT 2L AS id, 'b' AS name";
    for (statement, expected) in [
        ("CREATE TABLE hms.db.t", "TABLE_OR_VIEW_ALREADY_EXISTS"),
        ("REPLACE TABLE hms.db.missing", "TABLE_OR_VIEW_NOT_FOUND"),
        ("REPLACE TABLE hms.nope.t", "TABLE_OR_VIEW_NOT_FOUND"),
        ("CREATE TABLE hms.nope.t", "SCHEMA_NOT_FOUND"),
        ("CREATE OR REPLACE TABLE hms.nope.t", "SCHEMA_NOT_FOUND"),
    ] {
        assert_eq!(
            class(&s, &format!("{statement} {as_select}")),
            expected,
            "{statement}"
        );
    }
    ok(
        &s,
        &format!("CREATE TABLE IF NOT EXISTS hms.db.t {as_select}"),
    );
    assert_eq!(
        class(&s, "REPLACE TABLE hms.db.missing (id BIGINT) USING iceberg"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
    assert_eq!(tables(&fake), [("db".to_owned(), "t".to_owned())]);
}

/// The metastore's entry stays the same table: same location, the old metadata file named as the previous one.
#[test]
fn a_replace_keeps_the_entry_and_its_history() {
    let dir = tempfile::tempdir().unwrap();
    let fake = metastore(dir.path());
    let s = session(&fake);
    ok(&s, CREATE);
    ok(&s, "INSERT INTO hms.db.t VALUES (1, 'a')");
    let before = parameter(&fake, ("db", "t"), "metadata_location").unwrap();
    ok(&s, "REPLACE TABLE hms.db.t (id BIGINT) USING iceberg");
    let after = parameter(&fake, ("db", "t"), "metadata_location").unwrap();
    assert_ne!(after, before);
    assert_eq!(
        after.rsplit_once('/').unwrap().0,
        before.rsplit_once('/').unwrap().0
    );
    assert_eq!(
        parameter(&fake, ("db", "t"), "previous_metadata_location"),
        Some(before)
    );
}
