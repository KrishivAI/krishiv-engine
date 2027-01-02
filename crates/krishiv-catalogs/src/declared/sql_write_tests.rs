// SPDX-License-Identifier: Apache-2.0
//! Writes into the Iceberg tables of a declared `sql` catalog with `option.write = true` (`ice-sql-4`), end to end:
//! a table the connector's test helper wrote, registered in an Iceberg JDBC catalog file, written through a session
//! or a provider, the table's row moved, and the rows read back. The failures of a commit are made with SQLite
//! triggers on the table's row: one that refuses the update, and one whose foreign key fails the COMMIT itself.

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_connectors_iceberg::testing::{LocalIo, WrittenTable, append, write_table};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::{TableRead, TableVersion, TableVersionSpec};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, ScanInputs, ScopedStores};
use krishiv_store::egress::PrivateAddresses;
use rusqlite::Connection;

use super::read_tests::{pairs, rows};
use super::sql_tests::{build, catalog_file, class, ns, run, session, uri};
use super::tests::{FORM, deps, ident};
use crate::iceberg_sql::{IcebergSqlCatalog, TableEntry};
use crate::s3_test_server::{serve_s3, write_s3_table};

const ALL: &str = "SELECT id, name FROM lake.db.t ORDER BY id";

/// A session over `dir/catalog.db` whose `option.write` is `write` (not set when `None`).
fn lake(dir: &Path, write: Option<&str>) -> Session {
    let u = uri(dir);
    let mut settings = vec![
        ("krishiv.catalog.lake.type", "sql"),
        ("krishiv.catalog.lake.uri", u.as_str()),
    ];
    settings.extend(write.map(|w| ("krishiv.catalog.lake.option.write", w)));
    session(DeclMode::Embedded, &settings, &[])
}

/// The writing catalog itself, for providers held open across commits.
fn writing(dir: &Path) -> Arc<dyn CallerCatalog> {
    let u = uri(dir);
    build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        DeclMode::Embedded,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
    )
    .unwrap()
}

/// `db.t` at `version`, opened as a provider.
fn open(
    catalog: &Arc<dyn CallerCatalog>,
    io: &LocalIo,
    version: Option<TableVersion>,
) -> Arc<dyn TableProvider> {
    let loaded = block_on(catalog.load_declared(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        version.map_or(TableRead::Current, |v| {
            TableRead::Spec(TableVersionSpec::Version(v.0.to_string()))
        }),
        FORM,
    ))
    .unwrap()
    .unwrap();
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    block_on(loaded.table.unwrap().open(inputs)).unwrap()
}

fn row(file: &IcebergSqlCatalog) -> TableEntry {
    file.load_table(&ns(&["db"]), "t").unwrap()
}

/// How many files under `dir` end with `suffix`.
fn count(dir: &Path, suffix: &str) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|p| {
            if p.is_dir() {
                count(&p, suffix)
            } else {
                usize::from(p.to_string_lossy().ends_with(suffix))
            }
        })
        .sum()
}

/// `location` without its `file:` scheme.
fn bare(location: &str) -> String {
    let path = location.strip_prefix("file:").unwrap_or(location);
    path.strip_prefix("//").unwrap_or(path).to_owned()
}

/// Gives the table properties that turn the commit's retries off, so a failing commit fails at once.
fn without_retries(table: &WrittenTable) {
    let path = bare(&table.metadata_location);
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    metadata["properties"]["commit.retry.num-retries"] = "0".into();
    metadata["properties"]["commit.status-check.num-retries"] = "0".into();
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
}

#[test]
fn an_insert_moves_the_tables_row_and_the_next_query_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let file = catalog_file(dir.path(), &table.metadata_location);
    let s = lake(dir.path(), Some("true"));

    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let after = pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]);
    assert_eq!(rows(&s, ALL), after);
    let first = row(&file);
    assert_eq!(
        first.previous_metadata_location.as_deref(),
        Some(table.metadata_location.as_str())
    );
    let now = first.metadata_location.unwrap();
    assert!(
        now.starts_with(&format!("{}/metadata/", table.location))
            && now.ends_with(".metadata.json"),
        "{now}"
    );

    // The next commit starts from that file, and a session of its own sees both.
    run(&s, "INSERT INTO lake.db.t VALUES (5, 'e')").unwrap();
    assert_eq!(row(&file).previous_metadata_location, Some(now));
    assert_eq!(rows(&lake(dir.path(), None), ALL).len(), 5);
}

#[test]
fn a_delete_commits_through_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    catalog_file(dir.path(), &table.metadata_location);
    let s = lake(dir.path(), Some("true"));
    run(&s, "DELETE FROM lake.db.t WHERE id = 2").unwrap();
    assert_eq!(rows(&s, ALL), pairs(&[(1, "a"), (3, "c")]));
}

/// PyIceberg writes bare absolute paths: the row, the metadata and the next metadata file keep that form.
#[test]
fn a_table_with_bare_paths_keeps_them() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let path = bare(&table.metadata_location);
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    metadata["location"] = bare(&table.location).into();
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let file = catalog_file(dir.path(), &path);

    let s = lake(dir.path(), Some("true"));
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let now = row(&file).metadata_location.unwrap();
    assert!(now.starts_with('/'), "{now}");
    assert_eq!(rows(&s, ALL).len(), 4);
}

/// Two providers opened at one snapshot: the second append finds the row moved, rebases, and both land.
#[test]
fn a_foreign_commit_is_rebased_over() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    catalog_file(dir.path(), &table.metadata_location);
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = writing(dir.path());
    let before = catalog.epoch();
    let (first, second) = (open(&catalog, &io, None), open(&catalog, &io, None));
    append(&*first, &[(4, "d")]).unwrap();
    append(&*second, &[(5, "e")]).unwrap();
    assert_eq!(
        rows(&lake(dir.path(), None), ALL),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")])
    );
    assert!(catalog.epoch() > before, "plans over the old snapshot stay");
}

/// The COMMIT fails, so the row may name the new metadata file: that file and the data stay, and the error says
/// that the state is not known.
#[test]
fn a_failed_commit_keeps_the_new_files() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    without_retries(&table);
    let file = catalog_file(dir.path(), &table.metadata_location);
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER orphan AFTER UPDATE ON iceberg_tables BEGIN INSERT INTO child VALUES (1); END;",
        )
        .unwrap();
    let files = |suffix| count(dir.path(), suffix);
    let (metadata, data) = (files(".metadata.json"), files(".parquet"));

    let s = lake(dir.path(), Some("true"));
    let e = run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap_err();
    assert_eq!(class(&e), "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN", "{e}");
    assert_eq!(files(".metadata.json"), metadata + 1);
    assert_eq!(files(".parquet"), data + 1);
    assert_eq!(row(&file).metadata_location, Some(table.metadata_location));
}

/// The update is refused before the COMMIT, so nothing can name the new files: they are deleted.
#[test]
fn a_refused_update_leaves_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    without_retries(&table);
    let file = catalog_file(dir.path(), &table.metadata_location);
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE UPDATE ON iceberg_tables BEGIN SELECT RAISE(ABORT, 'no'); END;",
        )
        .unwrap();
    let files = |suffix| count(dir.path(), suffix);
    let (metadata, data) = (files(".metadata.json"), files(".parquet"));

    let s = lake(dir.path(), Some("true"));
    let e = run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap_err();
    assert_ne!(class(&e), "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN", "{e}");
    assert_eq!(files(".metadata.json"), metadata);
    assert_eq!(files(".parquet"), data);
    assert_eq!(row(&file).metadata_location, Some(table.metadata_location));
}

#[test]
fn only_a_writing_catalog_writes_and_only_the_current_version() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let file = catalog_file(dir.path(), &table.metadata_location);
    for write in [None, Some("false")] {
        let e = run(
            &lake(dir.path(), write),
            "INSERT INTO lake.db.t VALUES (4, 'd')",
        )
        .unwrap_err();
        assert_eq!(class(&e), "UNSUPPORTED_FEATURE.TABLE_OPERATION", "{e}");
    }
    assert_eq!(
        row(&file).metadata_location,
        Some(table.metadata_location.clone())
    );

    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = writing(dir.path());
    let id = table.metadata["current-snapshot-id"].as_i64().unwrap();
    assert!(open(&catalog, &io, None).capabilities().batch_write);
    let old = open(&catalog, &io, Some(TableVersion(id)));
    assert!(!old.capabilities().batch_write);

    let u = uri(dir.path());
    let e = build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
            ("krishiv.catalog.lake.option.write", "maybe"),
        ],
        DeclMode::Embedded,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
    )
    .unwrap_err();
    assert!(e.to_string().contains("option.write"), "{e}");
}

/// `bytes` gzip-compressed.
fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(bytes).unwrap();
    gz.finish().unwrap()
}

/// `write.metadata.compression-codec = gzip`: the file is read, and the next one is written, compressed.
#[test]
fn gzip_metadata_is_read_and_written() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let mut metadata = table.metadata.clone();
    metadata["properties"]["write.metadata.compression-codec"] = "gzip".into();
    let path = bare(&table.metadata_location).replace(".metadata.json", ".gz.metadata.json");
    std::fs::write(&path, gzip(&serde_json::to_vec(&metadata).unwrap())).unwrap();
    let file = catalog_file(dir.path(), &format!("file://{path}"));

    let s = lake(dir.path(), Some("true"));
    assert_eq!(rows(&s, ALL), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let now = row(&file).metadata_location.unwrap();
    assert!(now.ends_with(".gz.metadata.json"), "{now}");
    assert!(
        std::fs::read(bare(&now))
            .unwrap()
            .starts_with(&[0x1f, 0x8b])
    );
    assert_eq!(rows(&s, ALL).len(), 4);
}

/// The size limit holds for what a gzip file decompresses to, not only for the file.
#[test]
fn gzip_metadata_that_expands_past_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let mut json = serde_json::to_vec(&table.metadata).unwrap();
    json.resize(json.len() + (2 << 20), b' ');
    let path = dir.path().join("00009-big.gz.metadata.json");
    let small = gzip(&json);
    assert!(small.len() < 64 << 10, "{}", small.len());
    std::fs::write(&path, small).unwrap();
    catalog_file(dir.path(), path.to_str().unwrap());
    let u = uri(dir.path());
    let declared = [
        ("krishiv.catalog.lake.type", "sql"),
        ("krishiv.catalog.lake.uri", u.as_str()),
    ];
    let limited = |limit| {
        session(
            DeclMode::Embedded,
            &declared,
            &[("krishiv.catalog.maxMetadataBytes", limit)],
        )
    };
    let e = run(&limited("1m"), ALL).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_LIMIT_EXCEEDED", "{e}");
    assert_eq!(rows(&limited("4m"), ALL).len(), 3);
}

/// A table on an object store: the metadata file is read, and the next one written, with the session's storage
/// settings.
#[test]
fn a_table_on_an_object_store_is_read_and_written() {
    let dir = tempfile::tempdir().unwrap();
    let s3 = serve_s3();
    let table = write_s3_table(&s3, "s3://bucket/wh", "AKIAWRITER");
    let file = catalog_file(dir.path(), &table.metadata_location);
    let u = uri(dir.path());
    let s = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[
            ("fs.s3a.endpoint", s3.endpoint.as_str()),
            ("fs.s3a.region", "us-east-1"),
            ("fs.s3a.access.key", "AKIASESSION"),
            ("fs.s3a.secret.key", "session-secret"),
        ],
    );
    s3.clear_seen();
    assert_eq!(rows(&s, ALL), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let now = row(&file).metadata_location.unwrap();
    assert!(now.starts_with("s3://bucket/wh/db/t/metadata/"), "{now}");
    assert_eq!(rows(&s, ALL).len(), 4);
    assert_eq!(s3.key_ids(), [Some("AKIASESSION".to_owned())].into());

    // Outside a query there is no I/O to read the metadata with: refused by name. A refresh only looks the row up.
    let catalog = writing(dir.path());
    let caller = CatalogCaller::server("lake");
    let id = ident(&["db"], "t");
    let e = block_on(catalog.load_table(&caller, &id, TableRead::Current, FORM)).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(block_on(catalog.refresh(&caller, &id)).unwrap());
}
