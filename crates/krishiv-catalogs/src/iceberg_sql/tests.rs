// SPDX-License-Identifier: Apache-2.0
//! The Iceberg SQL catalog against a file made here, a file made the way PyIceberg makes one, and a second writer.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};

use krishiv_common::error::KrishivError;
use rusqlite::Connection;

use super::views::ViewSwap;
use super::{IcebergSqlCatalog, SchemaVersion, TableEntry, sqlite_path};

fn class(e: &KrishivError) -> String {
    e.error_class().name().to_owned()
}

fn ns(levels: &[&str]) -> Vec<String> {
    levels.iter().map(|l| (*l).to_owned()).collect()
}

fn props(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn file() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog.db");
    (dir, path)
}

/// The `CREATE TABLE` statements of a file, to show it was not altered.
fn ddl(path: &Path) -> Vec<String> {
    let c = Connection::open(path).unwrap();
    let mut stmt = c
        .prepare("SELECT sql FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn columns(path: &Path, table: &str) -> Vec<(String, String, bool, bool)> {
    let c = Connection::open(path).unwrap();
    let mut stmt = c
        .prepare("SELECT name, type, \"notnull\", pk > 0 FROM pragma_table_info(?1) ORDER BY cid")
        .unwrap();
    stmt.query_map([table], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    })
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

#[test]
fn a_new_file_gets_the_jdbc_catalog_tables() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    assert_eq!(c.schema_version().unwrap(), SchemaVersion::V0);
    let col =
        |n: &str, t: &str, not_null: bool, pk: bool| (n.to_owned(), t.to_owned(), not_null, pk);
    assert_eq!(
        columns(&path, "iceberg_tables"),
        vec![
            col("catalog_name", "VARCHAR(255)", true, true),
            col("table_namespace", "VARCHAR(255)", true, true),
            col("table_name", "VARCHAR(255)", true, true),
            col("metadata_location", "VARCHAR(1000)", false, false),
            col("previous_metadata_location", "VARCHAR(1000)", false, false),
        ]
    );
    assert_eq!(
        columns(&path, "iceberg_namespace_properties"),
        vec![
            col("catalog_name", "VARCHAR(255)", true, true),
            col("namespace", "VARCHAR(255)", true, true),
            col("property_key", "VARCHAR(255)", false, true),
            col("property_value", "VARCHAR(1000)", false, false),
        ]
    );
    // Opening it again changes nothing.
    let before = ddl(&path);
    drop(c);
    IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    assert_eq!(ddl(&path), before);
}

/// The tables as PyIceberg 0.12's `SqlCatalog` makes them through SQLAlchemy (`create_all` of `IcebergTables` and
/// `IcebergNamespaceProperties`), with rows PyIceberg and Java would write, a view among them.
fn pyiceberg_file(path: &Path) {
    let c = Connection::open(path).unwrap();
    c.execute_batch(
        "CREATE TABLE iceberg_tables (
            catalog_name VARCHAR(255) NOT NULL,
            table_namespace VARCHAR(255) NOT NULL,
            table_name VARCHAR(255) NOT NULL,
            metadata_location VARCHAR(1000),
            previous_metadata_location VARCHAR(1000),
            iceberg_type VARCHAR(5),
            PRIMARY KEY (catalog_name, table_namespace, table_name)
        );
        CREATE TABLE iceberg_namespace_properties (
            catalog_name VARCHAR(255) NOT NULL,
            namespace VARCHAR(255) NOT NULL,
            property_key VARCHAR(255) NOT NULL,
            property_value VARCHAR(1000) NOT NULL,
            PRIMARY KEY (catalog_name, namespace, property_key)
        );
        INSERT INTO iceberg_namespace_properties VALUES ('lake', 'sales', 'exists', 'true');
        INSERT INTO iceberg_namespace_properties VALUES ('lake', 'sales.eu', 'owner', 'ana');
        INSERT INTO iceberg_tables VALUES ('lake', 'sales', 'orders', '/w/orders/m/2.json', '/w/orders/m/1.json', 'TABLE');
        INSERT INTO iceberg_tables VALUES ('lake', 'sales', 'legacy', '/w/legacy/m/1.json', NULL, NULL);
        INSERT INTO iceberg_tables VALUES ('lake', 'sales', 'recent', '/w/recent/v1.json', NULL, 'VIEW');
        INSERT INTO iceberg_tables VALUES ('other', 'hr', 'people', '/w/people/m/1.json', NULL, 'TABLE');",
    )
    .unwrap();
}

#[test]
fn a_file_made_by_pyiceberg_is_read_and_never_altered() {
    let (_dir, path) = file();
    pyiceberg_file(&path);
    let before = ddl(&path);
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    assert_eq!(c.schema_version().unwrap(), SchemaVersion::V1);
    assert_eq!(c.list_namespaces(&[]).unwrap(), vec![ns(&["sales"])]);
    assert_eq!(
        c.list_namespaces(&ns(&["sales"])).unwrap(),
        vec![ns(&["sales", "eu"])]
    );
    // The view is not a table; a row whose type is null is.
    assert_eq!(
        c.list_tables(&ns(&["sales"])).unwrap(),
        vec!["legacy", "orders"]
    );
    assert_eq!(
        c.load_table(&ns(&["sales"]), "orders").unwrap(),
        TableEntry {
            metadata_location: Some("/w/orders/m/2.json".to_owned()),
            previous_metadata_location: Some("/w/orders/m/1.json".to_owned()),
        }
    );
    assert_eq!(
        class(&c.load_table(&ns(&["sales"]), "recent").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        c.namespace_properties(&ns(&["sales", "eu"])).unwrap(),
        props(&[("owner", "ana")])
    );
    // Another catalog's rows in the same file are not this one's.
    assert!(!c.namespace_exists(&ns(&["hr"])).unwrap());
    // A view's name is taken.
    assert_eq!(
        class(
            &c.register_table(&ns(&["sales"]), "recent", "/w/x.json")
                .unwrap_err()
        ),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    // A table added here is marked as one, as PyIceberg and Java mark theirs.
    c.create_table(&ns(&["sales"]), "returns", "/w/returns/m/1.json")
        .unwrap();
    let kind: String = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT iceberg_type FROM iceberg_tables WHERE table_name = 'returns'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kind, "TABLE");
    drop(c);
    assert_eq!(ddl(&path), before);
}

#[test]
fn namespaces_nest_and_keep_their_properties() {
    let c = IcebergSqlCatalog::open_in_memory("lake", "lake").unwrap();
    assert!(c.list_namespaces(&[]).unwrap().is_empty());
    c.create_namespace(&ns(&["a"]), &BTreeMap::new()).unwrap();
    c.create_namespace(&ns(&["a", "b"]), &props(&[("location", "/w/a/b")]))
        .unwrap();
    c.create_namespace(&ns(&["z", "y"]), &BTreeMap::new())
        .unwrap();
    // `z` exists because `z.y` does.
    assert!(c.namespace_exists(&ns(&["z"])).unwrap());
    assert_eq!(
        c.list_namespaces(&[]).unwrap(),
        vec![ns(&["a"]), ns(&["z"])]
    );
    assert_eq!(
        c.list_namespaces(&ns(&["a"])).unwrap(),
        vec![ns(&["a", "b"])]
    );
    assert!(c.list_namespaces(&ns(&["a", "b"])).unwrap().is_empty());
    assert_eq!(
        class(&c.list_namespaces(&ns(&["nope"])).unwrap_err()),
        "SCHEMA_NOT_FOUND"
    );
    assert_eq!(
        class(
            &c.create_namespace(&ns(&["a"]), &BTreeMap::new())
                .unwrap_err()
        ),
        "SCHEMA_ALREADY_EXISTS"
    );
    // An empty namespace still exists, and the marker that keeps it is not a property.
    assert!(c.namespace_properties(&ns(&["a"])).unwrap().is_empty());
    assert_eq!(
        c.namespace_properties(&ns(&["a", "b"])).unwrap(),
        props(&[("location", "/w/a/b")])
    );
    c.update_namespace_properties(
        &ns(&["a", "b"]),
        &["location".to_owned()],
        &props(&[("owner", "ana"), ("note", "x")]),
    )
    .unwrap();
    c.update_namespace_properties(&ns(&["a", "b"]), &[], &props(&[("note", "y")]))
        .unwrap();
    assert_eq!(
        c.namespace_properties(&ns(&["a", "b"])).unwrap(),
        props(&[("note", "y"), ("owner", "ana")])
    );
    for refused in [
        c.update_namespace_properties(&ns(&["a"]), &["exists".to_owned()], &BTreeMap::new()),
        c.update_namespace_properties(&ns(&["a"]), &[], &props(&[("exists", "false")])),
        c.update_namespace_properties(&ns(&["a"]), &["k".to_owned()], &props(&[("k", "v")])),
        c.create_namespace(&ns(&["c"]), &props(&[("exists", "true")])),
        c.create_namespace(&ns(&["a.b"]), &BTreeMap::new()),
        c.create_namespace(&ns(&[""]), &BTreeMap::new()),
        c.create_namespace(&[], &BTreeMap::new()),
    ] {
        assert_eq!(class(&refused.unwrap_err()), "KRISHIV_INVALID_CONFIG_VALUE");
    }
    assert_eq!(
        class(
            &c.update_namespace_properties(&ns(&["q"]), &[], &BTreeMap::new())
                .unwrap_err()
        ),
        "SCHEMA_NOT_FOUND"
    );
    // A namespace with a namespace or a table inside it is not dropped.
    assert_eq!(
        class(&c.drop_namespace(&ns(&["a"])).unwrap_err()),
        "SCHEMA_NOT_EMPTY"
    );
    c.create_table(&ns(&["a", "b"]), "t", "/w/t.json").unwrap();
    assert_eq!(
        class(&c.drop_namespace(&ns(&["a", "b"])).unwrap_err()),
        "SCHEMA_NOT_EMPTY"
    );
    c.drop_table(&ns(&["a", "b"]), "t").unwrap();
    c.drop_namespace(&ns(&["a", "b"])).unwrap();
    c.drop_namespace(&ns(&["a"])).unwrap();
    assert_eq!(
        class(&c.drop_namespace(&ns(&["a"])).unwrap_err()),
        "SCHEMA_NOT_FOUND"
    );
    assert_eq!(c.list_namespaces(&[]).unwrap(), vec![ns(&["z"])]);
}

#[test]
fn tables_are_created_loaded_renamed_and_dropped() {
    let c = IcebergSqlCatalog::open_in_memory("lake", "lake").unwrap();
    let db = ns(&["db"]);
    assert_eq!(
        class(&c.create_table(&db, "t", "/w/t/1.json").unwrap_err()),
        "SCHEMA_NOT_FOUND"
    );
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.create_namespace(&ns(&["other"]), &BTreeMap::new())
        .unwrap();
    c.create_table(&db, "t", "/w/t/1.json").unwrap();
    c.register_table(&db, "r", "/w/r/7.json").unwrap();
    assert_eq!(
        class(&c.create_table(&db, "t", "/w/t/2.json").unwrap_err()),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(c.list_tables(&db).unwrap(), vec!["r", "t"]);
    assert_eq!(
        c.load_table(&db, "r").unwrap().metadata_location.as_deref(),
        Some("/w/r/7.json")
    );
    assert_eq!(
        class(&c.list_tables(&ns(&["x"])).unwrap_err()),
        "SCHEMA_NOT_FOUND"
    );

    c.rename_table(&db, "t", &ns(&["other"]), "u").unwrap();
    assert_eq!(c.list_tables(&db).unwrap(), vec!["r"]);
    assert_eq!(c.list_tables(&ns(&["other"])).unwrap(), vec!["u"]);
    assert_eq!(
        c.load_table(&ns(&["other"]), "u")
            .unwrap()
            .metadata_location
            .as_deref(),
        Some("/w/t/1.json")
    );
    assert_eq!(
        class(&c.rename_table(&db, "gone", &db, "x").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(
            &c.rename_table(&db, "r", &ns(&["nowhere"]), "x")
                .unwrap_err()
        ),
        "SCHEMA_NOT_FOUND"
    );
    assert_eq!(
        class(&c.rename_table(&ns(&["other"]), "u", &db, "r").unwrap_err()),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );

    c.drop_table(&db, "r").unwrap();
    assert_eq!(
        class(&c.drop_table(&db, "r").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&c.load_table(&db, "r").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(c.list_tables(&db).unwrap().is_empty());
    assert_eq!(
        class(&c.register_table(&db, "", "/w/x.json").unwrap_err()),
        "KRISHIV_INVALID_CONFIG_VALUE"
    );
    assert_eq!(
        class(&c.register_table(&db, "x", "").unwrap_err()),
        "KRISHIV_INVALID_CONFIG_VALUE"
    );
}

#[test]
fn a_commit_swaps_the_metadata_location() {
    let c = IcebergSqlCatalog::open_in_memory("lake", "lake").unwrap();
    let db = ns(&["db"]);
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.create_table(&db, "t", "/w/t/1.json").unwrap();
    c.commit(&db, "t", "/w/t/1.json", "/w/t/2.json", Some(11))
        .unwrap();
    c.commit(&db, "t", "/w/t/2.json", "/w/t/3.json", Some(12))
        .unwrap();
    assert_eq!(
        c.load_table(&db, "t").unwrap(),
        TableEntry {
            metadata_location: Some("/w/t/3.json".to_owned()),
            previous_metadata_location: Some("/w/t/2.json".to_owned()),
        }
    );
    // A commit from a location that is no longer current is a conflict and changes nothing.
    let stale = c
        .commit(&db, "t", "/w/t/2.json", "/w/t/4.json", Some(13))
        .unwrap_err();
    assert_eq!(class(&stale), "KRISHIV_ICEBERG_COMMIT_CONFLICT");
    assert_eq!(stale.sql_state(), Some("40001"));
    assert_eq!(
        c.load_table(&db, "t").unwrap().metadata_location.as_deref(),
        Some("/w/t/3.json")
    );
    assert_eq!(
        class(&c.commit(&db, "gone", "/a", "/b", None).unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
}

/// A trigger on the table's row adds a row whose deferred foreign key has no parent, so the `UPDATE` succeeds and
/// SQLite refuses at COMMIT. Only then may the caller not assume that the table stayed where it was.
#[test]
fn only_a_failed_commit_may_have_moved_the_table() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let db = ns(&["db"]);
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.create_table(&db, "t", "/w/1.json").unwrap();

    for (name, expected, next) in [
        ("t", "/w/0.json", "/w/2.json"),
        ("gone", "/w/1.json", "/w/2.json"),
        ("t", "/w/1.json", ""),
    ] {
        let e = c.swap(&db, name, expected, next, None).unwrap_err();
        assert!(!e.may_have_moved, "{name} {expected} {next}: {:?}", e.error);
    }

    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER orphan AFTER UPDATE ON iceberg_tables BEGIN INSERT INTO child VALUES (1); END;",
        )
        .unwrap();
    let e = c
        .swap(&db, "t", "/w/1.json", "/w/2.json", None)
        .unwrap_err();
    assert!(e.may_have_moved, "{:?}", e.error);
    assert_eq!(class(&e.error), "KRISHIV_CATALOG_FAILURE");
    let text = e.error.to_string();
    assert!(text.contains("may or may not have been made"), "{text}");
    assert!(!text.contains("FOREIGN KEY"), "{text}");

    // The transaction was rolled back, and the connection still works.
    let now = c.load_table(&db, "t").unwrap().metadata_location;
    assert_eq!(now.as_deref(), Some("/w/1.json"));
}

/// Another connection reads while the commit waits for it, longer than the commit may wait: nothing was written.
#[test]
fn a_commit_that_never_got_the_lock_did_not_move_the_table() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let db = ns(&["db"]);
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.create_table(&db, "t", "/w/1.json").unwrap();
    c.lock()
        .busy_timeout(std::time::Duration::from_millis(50))
        .unwrap();

    let reader = Connection::open(&path).unwrap();
    reader
        .execute_batch("BEGIN; SELECT * FROM iceberg_tables;")
        .unwrap();
    let e = c
        .swap(&db, "t", "/w/1.json", "/w/2.json", None)
        .unwrap_err();
    assert!(!e.may_have_moved, "{:?}", e.error);
    reader.execute_batch("COMMIT").unwrap();
    c.swap(&db, "t", "/w/1.json", "/w/2.json", None).unwrap();
}

#[test]
fn of_two_writers_from_one_state_one_commits_and_the_other_conflicts() {
    let (_dir, path) = file();
    let db = ns(&["db"]);
    let setup = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    setup.create_namespace(&db, &BTreeMap::new()).unwrap();
    setup.create_table(&db, "t", "/w/t/1.json").unwrap();

    // Two connections, as two processes would have; both read the same state.
    let first = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let second = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let base_a = first
        .load_table(&db, "t")
        .unwrap()
        .metadata_location
        .unwrap();
    let base_b = second
        .load_table(&db, "t")
        .unwrap()
        .metadata_location
        .unwrap();
    first
        .commit(&db, "t", &base_a, "/w/t/2-a.json", Some(1))
        .unwrap();
    let lost = second
        .commit(&db, "t", &base_b, "/w/t/2-b.json", Some(2))
        .unwrap_err();
    assert_eq!(class(&lost), "KRISHIV_ICEBERG_COMMIT_CONFLICT");
    assert_eq!(
        setup.load_table(&db, "t").unwrap(),
        TableEntry {
            metadata_location: Some("/w/t/2-a.json".to_owned()),
            previous_metadata_location: Some("/w/t/1.json".to_owned()),
        }
    );
}

#[test]
fn of_many_writers_racing_from_one_state_exactly_one_commits() {
    let (_dir, path) = file();
    let db = ns(&["db"]);
    let setup = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    setup.create_namespace(&db, &BTreeMap::new()).unwrap();
    setup.create_table(&db, "t", "/w/t/1.json").unwrap();
    let writers = 8;
    let barrier = Arc::new(Barrier::new(writers));
    let handles: Vec<_> = (0..writers)
        .map(|i| {
            let (path, db, barrier) = (path.clone(), db.clone(), Arc::clone(&barrier));
            std::thread::spawn(move || {
                let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
                barrier.wait();
                c.commit(&db, "t", "/w/t/1.json", &format!("/w/t/2-{i}.json"), None)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let won: Vec<_> = results
        .iter()
        .enumerate()
        .filter(|(_, r)| r.is_ok())
        .collect();
    assert_eq!(won.len(), 1, "{results:?}");
    for r in results.iter().filter(|r| r.is_err()) {
        assert_eq!(
            class(r.as_ref().unwrap_err()),
            "KRISHIV_ICEBERG_COMMIT_CONFLICT"
        );
    }
    let winner = won[0].0;
    assert_eq!(
        setup.load_table(&db, "t").unwrap().metadata_location,
        Some(format!("/w/t/2-{winner}.json"))
    );
}

#[test]
fn names_with_quotes_dots_and_unicode_round_trip() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "my \"lake\"", &path).unwrap();
    let odd = ns(&["it's", "日本", "a`b%_!"]);
    c.create_namespace(&odd, &props(&[("clé", "valeur \"quotée\"")]))
        .unwrap();
    for name in ["o'brien", "with.dot", "\"quoted\"", "naïve 表", "50%_off!"] {
        c.create_table(&odd, name, &format!("/w/{name}.json"))
            .unwrap();
    }
    drop(c);
    let c = IcebergSqlCatalog::open("lake", "my \"lake\"", &path).unwrap();
    assert_eq!(
        c.list_namespaces(&ns(&["it's", "日本"])).unwrap(),
        vec![odd.clone()]
    );
    let mut want = vec!["\"quoted\"", "50%_off!", "naïve 表", "o'brien", "with.dot"];
    want.sort_unstable();
    assert_eq!(c.list_tables(&odd).unwrap(), want);
    assert_eq!(
        c.load_table(&odd, "with.dot")
            .unwrap()
            .metadata_location
            .as_deref(),
        Some("/w/with.dot.json")
    );
    assert_eq!(
        c.namespace_properties(&odd).unwrap(),
        props(&[("clé", "valeur \"quotée\"")])
    );
    // `%` and `_` are not wildcards: a sibling that would match them as `LIKE` patterns is not inside.
    c.create_namespace(&ns(&["it's", "日本", "aXb%_!"]), &BTreeMap::new())
        .unwrap();
    assert!(
        !c.namespace_exists(&ns(&["it's", "日本", "a`b%_!", "x"]))
            .unwrap()
    );
    // Names are matched exactly, case included.
    assert!(!c.namespace_exists(&ns(&["IT'S"])).unwrap());
    // The rows are stored as PyIceberg and Java store them: levels joined with `.`.
    let stored: String = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT table_namespace FROM iceberg_tables WHERE table_name = 'with.dot'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored, "it's.日本.a`b%_!");
}

#[test]
fn a_missing_file_is_made_but_a_missing_directory_is_a_failure() {
    let (dir, path) = file();
    assert!(!path.exists());
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    assert!(path.exists());
    assert!(c.list_namespaces(&[]).unwrap().is_empty());

    let nowhere = dir.path().join("no/such/dir/catalog.db");
    let e = IcebergSqlCatalog::open("lake", "lake", &nowhere).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE");
    assert!(
        e.message().contains("cannot be opened or made"),
        "{}",
        e.message()
    );
    assert!(!nowhere.exists());

    let e = IcebergSqlCatalog::open_read_only("lake", "lake", &dir.path().join("absent.db"))
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE");
}

#[test]
fn a_read_only_file_is_read_and_every_change_is_refused() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    c.create_namespace(&ns(&["db"]), &BTreeMap::new()).unwrap();
    c.create_table(&ns(&["db"]), "t", "/w/t/1.json").unwrap();
    drop(c);
    let before = std::fs::read(&path).unwrap();

    let c = IcebergSqlCatalog::open_read_only("lake", "lake", &path).unwrap();
    assert_eq!(c.list_tables(&ns(&["db"])).unwrap(), vec!["t"]);
    for refused in [
        c.create_namespace(&ns(&["x"]), &BTreeMap::new()),
        c.create_table(&ns(&["db"]), "u", "/w/u.json"),
        c.drop_table(&ns(&["db"]), "t"),
        c.commit(&ns(&["db"]), "t", "/w/t/1.json", "/w/t/2.json", None),
    ] {
        let e = refused.unwrap_err();
        assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE");
        assert!(e.message().contains("read-only"), "{}", e.message());
    }
    drop(c);
    assert_eq!(std::fs::read(&path).unwrap(), before);

    // A read-only file without the tables cannot be given them.
    let (_dir, empty) = file();
    Connection::open(&empty)
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (x INTEGER)")
        .unwrap();
    let e = IcebergSqlCatalog::open_read_only("lake", "lake", &empty).unwrap_err();
    assert!(e.message().contains("read-only"), "{}", e.message());
}

#[cfg(unix)]
#[test]
fn a_file_without_write_permission_is_still_read() {
    use std::os::unix::fs::PermissionsExt;
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    c.create_namespace(&ns(&["db"]), &BTreeMap::new()).unwrap();
    drop(c);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    assert_eq!(c.list_namespaces(&[]).unwrap(), vec![ns(&["db"])]);
    let change = c.create_namespace(&ns(&["x"]), &BTreeMap::new());
    // A user that file modes bind (not root) cannot change the file, and is told why.
    if std::fs::OpenOptions::new().write(true).open(&path).is_err() {
        let e = change.unwrap_err();
        assert!(e.message().contains("read-only"), "{}", e.message());
    } else {
        change.unwrap();
    }
}

#[test]
fn a_file_that_is_not_a_jdbc_catalog_is_refused() {
    let (_dir, path) = file();
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE iceberg_tables (catalog_name TEXT, name TEXT);
             CREATE TABLE iceberg_namespace_properties (catalog_name TEXT)",
        )
        .unwrap();
    let e = IcebergSqlCatalog::open("lake", "lake", &path).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE");
    assert!(
        e.message().contains("not an Iceberg JDBC catalog file"),
        "{}",
        e.message()
    );

    let (_dir, junk) = file();
    std::fs::write(&junk, b"this is not a database at all, just text").unwrap();
    assert_eq!(
        class(&IcebergSqlCatalog::open("lake", "lake", &junk).unwrap_err()),
        "KRISHIV_CATALOG_FAILURE"
    );
}

#[test]
fn catalogs_sharing_a_file_keep_to_their_own_rows() {
    let (_dir, path) = file();
    let a = IcebergSqlCatalog::open("a", "a", &path).unwrap();
    let b = IcebergSqlCatalog::open("b", "b", &path).unwrap();
    a.create_namespace(&ns(&["db"]), &BTreeMap::new()).unwrap();
    a.create_table(&ns(&["db"]), "t", "/w/a.json").unwrap();
    assert!(b.list_namespaces(&[]).unwrap().is_empty());
    b.create_namespace(&ns(&["db"]), &BTreeMap::new()).unwrap();
    b.create_table(&ns(&["db"]), "t", "/w/b.json").unwrap();
    b.drop_table(&ns(&["db"]), "t").unwrap();
    assert_eq!(
        a.load_table(&ns(&["db"]), "t")
            .unwrap()
            .metadata_location
            .as_deref(),
        Some("/w/a.json")
    );
}

#[test]
fn a_view_column_added_while_open_is_honoured() {
    // Another client may upgrade a version 0 file to version 1 and add a view while this catalog is open.
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    c.create_namespace(&ns(&["db"]), &BTreeMap::new()).unwrap();
    c.register_table(&ns(&["db"]), "t", "/w/t/metadata/1.json")
        .unwrap();
    assert_eq!(c.schema_version().unwrap(), SchemaVersion::V0);
    let other = Connection::open(&path).unwrap();
    other
        .execute_batch(
            "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5); \
             INSERT INTO iceberg_tables VALUES ('lake', 'db', 'v', '/w/v/metadata/1.json', null, 'VIEW');",
        )
        .unwrap();
    assert_eq!(c.schema_version().unwrap(), SchemaVersion::V1);
    assert_eq!(c.list_tables(&ns(&["db"])).unwrap(), vec!["t".to_owned()]);
    assert_eq!(
        class(&c.load_table(&ns(&["db"]), "v").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&c.drop_table(&ns(&["db"]), "v").unwrap_err()),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    let rows: i64 = other
        .query_row(
            "SELECT count(*) FROM iceberg_tables WHERE table_name = 'v'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 1);
    c.register_table(&ns(&["db"]), "u", "/w/u/metadata/1.json")
        .unwrap();
    let kind: String = other
        .query_row(
            "SELECT iceberg_type FROM iceberg_tables WHERE table_name = 'u'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kind, "TABLE");
}

#[test]
fn sqlite_uris_are_read_as_sqlalchemy_reads_them() {
    assert_eq!(
        sqlite_path("sqlite:///catalog.db").unwrap(),
        PathBuf::from("catalog.db")
    );
    assert_eq!(
        sqlite_path("sqlite:////var/lib/k/catalog.db").unwrap(),
        PathBuf::from("/var/lib/k/catalog.db")
    );
    assert_eq!(
        sqlite_path("jdbc:sqlite:/var/lib/k/catalog.db").unwrap(),
        PathBuf::from("/var/lib/k/catalog.db")
    );
    for refused in [
        "jdbc:sqlite:",
        "jdbc:sqlite::memory:",
        "jdbc:sqlite:file:/x.db",
        "sqlite:///file::memory:",
        "sqlite:///file:x.db",
        "jdbc:sqlite:/x.db?journal_mode=WAL",
        "sqlite://",
        "sqlite:///",
        "sqlite:///:memory:",
        "sqlite+pysqlite:///x.db",
        "postgresql://h/db",
        "sqlite:///x.db?mode=ro",
        "sqlite:///a%20b.db",
        "/tmp/x.db",
    ] {
        assert!(sqlite_path(refused).is_err(), "{refused}");
    }
}

#[test]
fn views_are_listed_loaded_and_dropped_apart_from_tables() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let db = ns(&["db"]);
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.register_table(&db, "t", "/w/t/metadata/1.json").unwrap();
    // Version 0: no column, no views, and a table is never taken for one.
    assert_eq!(c.schema_version().unwrap(), SchemaVersion::V0);
    assert!(c.list_views(&db).unwrap().is_empty());
    assert!(c.load_view(&db, "t").unwrap().is_none());
    assert!(!c.drop_view(&db, "t").unwrap());

    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5); \
             INSERT INTO iceberg_tables VALUES \
             ('lake', 'db', 'w', '/w/w/metadata/1.json', null, 'VIEW'), \
             ('lake', 'db', 'v', '/w/v/metadata/2.json', '/w/v/metadata/1.json', 'VIEW'), \
             ('other', 'db', 'x', '/w/x/metadata/1.json', null, 'VIEW');",
        )
        .unwrap();
    assert_eq!(c.list_views(&db).unwrap(), ["v", "w"]);
    assert_eq!(c.list_tables(&db).unwrap(), ["t"]);
    let row = c.load_view(&db, "v").unwrap().unwrap();
    assert_eq!(
        row.metadata_location.as_deref(),
        Some("/w/v/metadata/2.json")
    );
    // `t` has no type (it was there before the column): a table, not a view.
    for not_a_view in ["t", "x", "missing"] {
        assert!(c.load_view(&db, not_a_view).unwrap().is_none());
        assert!(!c.drop_view(&db, not_a_view).unwrap());
    }
    assert!(c.drop_view(&db, "v").unwrap());
    assert!(!c.drop_view(&db, "v").unwrap());
    assert_eq!(c.list_views(&db).unwrap(), ["w"]);
    assert_eq!(c.list_tables(&db).unwrap(), ["t"]);
    assert_eq!(
        class(&c.list_views(&ns(&["nope"])).unwrap_err()),
        "SCHEMA_NOT_FOUND"
    );
}

#[test]
fn a_view_pointer_is_registered_swapped_and_renamed() {
    let (_dir, path) = file();
    let c = IcebergSqlCatalog::open("lake", "lake", &path).unwrap();
    let db = ns(&["db"]);
    c.create_namespace(&db, &BTreeMap::new()).unwrap();
    c.register_table(&db, "t", "/w/t/metadata/1.json").unwrap();
    // Version 0 cannot tell a view from a table: nothing is written.
    assert!(c.register_view(&db, "v", "/w/v/1.json").is_err());
    assert_eq!(c.list_tables(&db).unwrap(), ["t"]);
    Connection::open(&path)
        .unwrap()
        .execute_batch("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5);")
        .unwrap();

    let at = |name: &str| {
        c.load_view(&db, name)
            .unwrap()
            .and_then(|row| row.metadata_location)
    };
    c.register_view(&db, "v", "/w/v/1.json").unwrap();
    assert_eq!(at("v").as_deref(), Some("/w/v/1.json"));
    // The name is taken by a view, and by a table.
    for taken in ["v", "t"] {
        let e = c.register_view(&db, taken, "/w/x/1.json").unwrap_err();
        assert_eq!(class(&e), "VIEW_ALREADY_EXISTS", "{taken}");
    }

    let swap = |name: &str, from: &str, to: &str| c.commit_view(&db, name, from, to).unwrap();
    assert!(matches!(
        swap("v", "/w/v/1.json", "/w/v/2.json"),
        ViewSwap::Moved
    ));
    // Another writer's pointer is not overwritten.
    assert!(matches!(
        swap("v", "/w/v/1.json", "/w/v/3.json"),
        ViewSwap::Conflict
    ));
    assert_eq!(at("v").as_deref(), Some("/w/v/2.json"));
    assert!(matches!(
        swap("w", "/w/w/1.json", "/w/w/2.json"),
        ViewSwap::Gone
    ));
    // A table's pointer is not a view's.
    assert!(matches!(
        swap("t", "/w/t/metadata/1.json", "/w/v/9.json"),
        ViewSwap::Gone
    ));

    let rename = |from: &str, to: &str| c.rename_view((&db, from), (&db, to));
    assert_eq!(class(&rename("v", "t").unwrap_err()), "VIEW_ALREADY_EXISTS");
    assert!(!rename("missing", "w").unwrap());
    assert!(
        !rename("t", "w").unwrap(),
        "a table is not renamed as a view"
    );
    assert!(rename("v", "w").unwrap());
    assert_eq!(at("v"), None);
    assert_eq!(at("w").as_deref(), Some("/w/v/2.json"));
    assert_eq!(c.list_tables(&db).unwrap(), ["t"]);
}
