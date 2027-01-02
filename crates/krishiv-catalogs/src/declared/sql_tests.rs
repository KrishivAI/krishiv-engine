// SPDX-License-Identifier: Apache-2.0
//! Declared `sql` catalogs (IF-2a PR 1): a table the connector's test helper wrote, registered in an Iceberg JDBC
//! catalog file, read through a session; the declaration's checks; listings; time travel through the catalog; and
//! the refusals of a metadata file the catalog cannot read.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::TableMeta;
use krishiv_plan::{TableFormatIdentity, TableStorage, TableVersion};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};
use krishiv_session::{EngineRuntime, PushStart, PushTarget, Session};
use krishiv_store::egress::PrivateAddresses;

use super::IcebergSqlFactory;
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps, ident};
use crate::iceberg_sql::IcebergSqlCatalog;

pub(super) fn ns(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|p| (*p).to_owned()).collect()
}

/// The catalog file `dir/catalog.db` with namespace `db` and table `db.t` at `metadata_location`, as PyIceberg's
/// `SqlCatalog("lake", uri=...)` leaves it.
pub(super) fn catalog_file(dir: &Path, metadata_location: &str) -> IcebergSqlCatalog {
    let file = IcebergSqlCatalog::open("lake", "lake", &dir.join("catalog.db")).unwrap();
    file.create_namespace(&ns(&["db"]), &BTreeMap::new())
        .unwrap();
    file.register_table(&ns(&["db"]), "t", metadata_location)
        .unwrap();
    file
}

/// The `sqlite:///` URI of `dir/catalog.db`.
pub(super) fn uri(dir: &Path) -> String {
    format!("sqlite:///{}", dir.join("catalog.db").display())
}

/// The metadata file the table had before its last commit (its first snapshot).
fn previous_metadata(table: &WrittenTable) -> String {
    let log = table.metadata["metadata-log"].as_array().unwrap();
    log.last().unwrap()["metadata-file"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn decl(pairs: &[(&str, &str)], mode: DeclMode) -> Result<CatalogDecl, KrishivError> {
    let mut d =
        CatalogDeclarations::parse(pairs.iter().copied(), mode, &[CatalogType::Sqlite], None)?;
    Ok(d.catalogs.remove(0))
}

pub(super) fn build(
    pairs: &[(&str, &str)],
    mode: DeclMode,
    deps: &CatalogDeps,
) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
    let d = decl(pairs, mode)?;
    IcebergSqlFactory.validate(&d, deps)?;
    IcebergSqlFactory.build(&d, deps)
}

/// [`embedded`] as a server's catalog, confined to the folders under `dir`.
pub(super) fn confined(dir: &Path) -> Arc<dyn CallerCatalog> {
    let dir = std::fs::canonicalize(dir).unwrap();
    let u = uri(&dir);
    build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        DeclMode::Server,
        &deps(DeclMode::Server, PrivateAddresses::Allow).with_local_roots(vec![dir]),
    )
    .unwrap()
}

pub(super) fn embedded(dir: &Path) -> Arc<dyn CallerCatalog> {
    let u = uri(dir);
    build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        DeclMode::Embedded,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
    )
    .unwrap()
}

pub(super) fn session(mode: DeclMode, pairs: &[(&str, &str)], config: &[(&str, &str)]) -> Session {
    let mut setup = CatalogSetup::new(mode).factory(Arc::new(IcebergSqlFactory));
    for (k, v) in pairs {
        setup = setup.setting(*k, *v);
    }
    let mut builder = EngineRuntime::builder().catalogs(setup);
    for (k, v) in config {
        builder = builder.config(*k, *v);
    }
    Session::builder()
        .runtime(builder.build().unwrap())
        .build()
        .unwrap()
}

pub(super) fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

pub(super) fn class(e: &KrishivError) -> &'static str {
    e.error_class().name()
}

#[test]
fn opens_end_on_few_blocking_threads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let _file = catalog_file(dir.path(), &table.metadata_location);
    let uri = uri(dir.path());
    for (threads, at_once) in super::read_tests::FEW_THREADS {
        let s = session(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "sql"),
                ("krishiv.catalog.lake.uri", uri.as_str()),
            ],
            &[("krishiv.io.blockingThreads", threads)],
        );
        super::read_tests::every_open_ends(
            s,
            "SELECT id, name FROM lake.db.t",
            at_once,
            super::read_tests::pairs(&[(1, "a"), (2, "b"), (3, "c")]),
        );
    }
}

#[test]
fn a_session_reads_a_table_of_the_file_and_sees_the_next_commit() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let first = previous_metadata(&table);
    let file = catalog_file(dir.path(), &first);
    let u = uri(dir.path());
    let s = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        &[],
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b")])
    );
    // Another writer (PyIceberg, Spark's JdbcCatalog) commits: the next query reads the new metadata, no cache.
    file.commit(
        &ns(&["db"]),
        "t",
        &first,
        &table.metadata_location,
        table.snapshots.last().copied(),
    )
    .unwrap();
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id > 1"),
        pairs(&[(2, "b"), (3, "c")])
    );
    // A missing table and namespace are Spark's errors.
    for q in ["SELECT * FROM lake.db.nope", "SELECT * FROM lake.nope.t"] {
        let e = run(&s, q).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{q}: {e}");
    }
}

/// `meta` names the written table: its own UUID, the metadata file the catalog answered and
/// `ref_name`, reached with this node's credentials.
fn assert_iceberg(meta: &TableMeta, ref_name: Option<&str>, table: &WrittenTable) {
    let identity = meta
        .identity
        .as_ref()
        .expect("an Iceberg table has an identity");
    assert_eq!(identity.storage, TableStorage::Node);
    let TableFormatIdentity::Iceberg {
        table_uuid,
        ref_name: read,
        metadata_file,
    } = &identity.format
    else {
        panic!("not an Iceberg identity: {identity:?}");
    };
    let path = table
        .metadata_location
        .strip_prefix("file://")
        .unwrap_or(&table.metadata_location);
    let json: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(table_uuid.as_deref(), json["table-uuid"].as_str());
    assert!(table_uuid.is_some());
    assert_eq!(read.as_deref(), ref_name);
    assert_eq!(
        *metadata_file,
        OptionValue::from_user("metadata_file", table.metadata_location.as_str())
    );
}

#[test]
fn the_catalog_reads_a_snapshot_by_id() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let _file = catalog_file(dir.path(), &table.metadata_location);
    let catalog = embedded(dir.path());
    let caller = CatalogCaller::server("lake");
    let first = TableVersion(table.snapshots[0]);
    let at = block_on(catalog.load_declared(
        &caller,
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Pinned(first.into()),
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(at.meta.pin, Some(first.into()));
    assert_iceberg(&at.meta, None, &table);
    assert_eq!(
        at.meta.column_comments.get("name").map(String::as_str),
        Some("the name")
    );
    assert!(at.table.is_some());
    let current = block_on(catalog.load_table(
        &caller,
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Current,
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(current.pin, Some(TableVersion(table.snapshots[1]).into()));
    assert_iceberg(&current, Some("main"), &table);
    let names: Vec<_> = current.columns.iter().map(|c| c.name.clone()).collect();
    assert_eq!(names, ["id", "name"]);
    // A snapshot the table never had is the connector's refusal.
    assert!(
        block_on(catalog.load_declared(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Pinned(TableVersion(7).into()),
            FORM
        ))
        .is_err()
    );
}

#[test]
fn listings_and_lookups_that_find_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let file = catalog_file(dir.path(), &table.metadata_location);
    file.create_namespace(&ns(&["db", "inner"]), &BTreeMap::new())
        .unwrap();
    let catalog = embedded(dir.path());
    let caller = CatalogCaller::server("lake");
    assert_eq!(
        block_on(catalog.list_namespaces(&caller, &[])).unwrap(),
        Some(vec![ns(&["db"])])
    );
    assert_eq!(
        block_on(catalog.list_namespaces(&caller, &ns(&["db"]))).unwrap(),
        Some(vec![ns(&["db", "inner"])])
    );
    assert_eq!(
        block_on(catalog.list_tables(&caller, &ns(&["db"]))).unwrap(),
        Some(vec!["t".to_owned()])
    );
    for missing in [ns(&["nope"]), ns(&["a.b"]), ns(&[""])] {
        assert_eq!(
            block_on(catalog.list_tables(&caller, &missing)).unwrap(),
            None
        );
        assert_eq!(
            block_on(catalog.list_namespaces(&caller, &missing)).unwrap(),
            None
        );
    }
    for id in [
        ident(&["db"], "nope"),
        ident(&["nope"], "t"),
        ident(&["a.b"], "t"),
        ident(&[], "t"),
    ] {
        assert!(
            block_on(catalog.load_table(&caller, &id, krishiv_plan::TableRead::Current, FORM))
                .unwrap()
                .is_none(),
            "{id:?}"
        );
    }
    let temporary = krishiv_plan::analyzer::NameForm {
        temporary_only: true,
        ..FORM
    };
    assert!(
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            temporary
        ))
        .unwrap()
        .is_none()
    );
    // REFRESH TABLE moves the epoch and answers whether the table is there.
    let before = catalog.epoch();
    assert!(block_on(catalog.refresh(&caller, &ident(&["db"], "t"))).unwrap());
    assert!(!block_on(catalog.refresh(&caller, &ident(&["db"], "nope"))).unwrap());
    assert!(catalog.epoch() > before);
}

#[test]
fn a_row_of_another_catalog_name_is_not_seen_and_catalog_name_picks_it() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let other = IcebergSqlCatalog::open("x", "warehouse", &dir.path().join("catalog.db")).unwrap();
    other
        .create_namespace(&ns(&["db"]), &BTreeMap::new())
        .unwrap();
    other
        .register_table(&ns(&["db"]), "t", &table.metadata_location)
        .unwrap();
    let u = uri(dir.path());
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let plain = build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        DeclMode::Embedded,
        &deps,
    )
    .unwrap();
    let caller = CatalogCaller::server("lake");
    assert!(
        block_on(plain.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_none()
    );
    let named = build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
            ("krishiv.catalog.lake.option.catalogName", "warehouse"),
        ],
        DeclMode::Embedded,
        &deps,
    )
    .unwrap();
    assert!(
        block_on(named.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_some()
    );
}

#[test]
fn declarations_the_factory_refuses() {
    let deps_e = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    for (pairs, want) in [
        (
            vec![("krishiv.catalog.lake.uri", "sqlite:///")],
            "KRISHIV_INVALID_CONFIG_VALUE",
        ),
        (
            vec![("krishiv.catalog.lake.uri", "sqlite:///x.db?mode=ro")],
            "KRISHIV_INVALID_CONFIG_VALUE",
        ),
        (
            vec![("krishiv.catalog.lake.uri", "sqlite+pysqlite:///x.db")],
            "KRISHIV_INVALID_CONFIG_VALUE",
        ),
        (
            vec![
                ("krishiv.catalog.lake.uri", "sqlite:////tmp/x.db"),
                ("krishiv.catalog.lake.option.catalogName", " "),
            ],
            "KRISHIV_INVALID_CONFIG_VALUE",
        ),
        (
            vec![
                ("krishiv.catalog.lake.uri", "sqlite:////tmp/x.db"),
                ("krishiv.catalog.lake.auth", "token"),
                ("krishiv.catalog.lake.token", "env:NOPE"),
            ],
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
        (
            vec![
                ("krishiv.catalog.lake.uri", "sqlite:////tmp/x.db"),
                ("krishiv.catalog.lake.storage", "vended"),
            ],
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
    ] {
        let mut all = vec![("krishiv.catalog.lake.type", "sql")];
        all.extend(pairs);
        let e = build(&all, DeclMode::Embedded, &deps_e).unwrap_err();
        assert_eq!(class(&e), want, "{all:?}: {e}");
    }
    // The type needs its uri, and a uri of another kind is refused by the declaration itself.
    for uri in [None, Some("https://example.com/x.db")] {
        let mut all = vec![("krishiv.catalog.lake.type", "sql")];
        if let Some(u) = uri {
            all.push(("krishiv.catalog.lake.uri", u));
        }
        assert!(decl(&all, DeclMode::Embedded).is_err(), "{all:?}");
    }
    // Java's JDBC URL and Spark's `type = jdbc` name the same catalog.
    let d = decl(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "jdbc"),
            ("spark.sql.catalog.lake.uri", "jdbc:sqlite:/tmp/x.db"),
        ],
        DeclMode::Embedded,
    )
    .unwrap();
    assert_eq!(d.kind, CatalogType::Sqlite);
    IcebergSqlFactory.validate(&d, &deps_e).unwrap();
}

#[test]
fn a_write_option_that_is_no_boolean_is_refused_at_startup() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let check = |write: &str| {
        let pairs = [
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", "sqlite:////tmp/x.db"),
            ("krishiv.catalog.lake.option.write", write),
        ];
        IcebergSqlFactory.validate(&decl(&pairs, DeclMode::Embedded)?, &deps)
    };
    check("true").unwrap();
    check("false").unwrap();
    let e = check("yes").unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    assert!(e.to_string().contains("option.write"), "{e}");
}

#[test]
fn a_server_opens_a_file_only_under_its_allowed_roots() {
    let root = tempfile::tempdir().unwrap();
    let inside = std::fs::canonicalize(root.path()).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let elsewhere = std::fs::canonicalize(elsewhere.path()).unwrap();
    let deps =
        deps(DeclMode::Server, PrivateAddresses::Allow).with_local_roots(vec![inside.clone()]);
    let ok = format!("sqlite:///{}", inside.join("catalog.db").display());
    let outside = format!("sqlite:///{}", elsewhere.join("catalog.db").display());
    let escape = format!("sqlite:///{}/../x/catalog.db", inside.display());
    build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", ok.as_str()),
        ],
        DeclMode::Server,
        &deps,
    )
    .unwrap();
    for u in [outside.as_str(), escape.as_str(), "sqlite:///catalog.db"] {
        let e = build(
            &[
                ("krishiv.catalog.lake.type", "sql"),
                ("krishiv.catalog.lake.uri", u),
            ],
            DeclMode::Server,
            &deps,
        )
        .unwrap_err();
        assert_eq!(class(&e), "KRISHIV_INVALID_CONFIG_VALUE", "{u}: {e}");
    }
}

#[test]
fn a_server_reads_metadata_only_under_its_allowed_roots() {
    let root = tempfile::tempdir().unwrap();
    let inside = std::fs::canonicalize(root.path()).unwrap();
    let table = write_table(&inside).unwrap();
    let file = catalog_file(&inside, &table.metadata_location);
    let elsewhere = tempfile::tempdir().unwrap();
    let foreign = write_table(elsewhere.path()).unwrap();
    file.register_table(&ns(&["db"]), "foreign", &foreign.metadata_location)
        .unwrap();
    let u = uri(&inside);
    let roots = inside.display().to_string();
    let s = session(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        &[("krishiv.io.local.allowedRoots", roots.as_str())],
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    let e = run(&s, "SELECT * FROM lake.db.foreign").unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
}

#[test]
fn metadata_the_catalog_cannot_read_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let file = catalog_file(dir.path(), &table.metadata_location);
    let plain_path = table
        .metadata_location
        .strip_prefix("file://")
        .unwrap()
        .to_owned();
    let not_json = dir.path().join("not.json");
    std::fs::write(&not_json, "{").unwrap();
    // A gzip header and a deflate stream without its trailer: cut short.
    let gzip = dir.path().join("00001-x.gz.metadata.json");
    std::fs::write(
        &gzip,
        [
            0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff, 0xab, 0xae, 0x05, 0,
        ],
    )
    .unwrap();
    for (name, location) in [
        // PyIceberg writes a bare path for a warehouse given as one: read as `file://`.
        ("bare", plain_path.as_str()),
        ("store", "s3://bucket/db/t/metadata/00001.metadata.json"),
        ("relative", "db/t/metadata/00001.metadata.json"),
        ("escape", "file:///tmp/../etc/x.metadata.json"),
        ("gone", "file:///nowhere/at/all/00001.metadata.json"),
        ("bad", not_json.to_str().unwrap()),
        ("gzip", gzip.to_str().unwrap()),
    ] {
        file.register_table(&ns(&["db"]), name, location).unwrap();
    }
    let catalog = embedded(dir.path());
    let caller = CatalogCaller::server("lake");
    let load = |name: &str| {
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], name),
            krishiv_plan::TableRead::Current,
            FORM,
        ))
    };
    assert!(load("bare").unwrap().is_some());
    for (name, want) in [
        // This load is outside a query, so it has no I/O to read an object store with.
        ("store", "KRISHIV_UNSUPPORTED_FEATURE"),
        ("relative", "KRISHIV_CATALOG_LOCATION_REFUSED"),
        ("escape", "KRISHIV_CATALOG_LOCATION_REFUSED"),
        ("gone", "KRISHIV_CATALOG_FAILURE"),
        ("bad", "KRISHIV_CATALOG_FAILURE"),
        ("gzip", "KRISHIV_CATALOG_FAILURE"),
    ] {
        let e = load(name).unwrap_err();
        assert_eq!(class(&e), want, "{name}: {e}");
        assert!(
            e.to_string().contains(&format!("`lake`.`db`.`{name}`")),
            "{name}: {e}"
        );
    }
    // A row with no metadata location (a view of Java's V1 schema has one; a broken row may not).
    let raw = rusqlite::Connection::open(dir.path().join("catalog.db")).unwrap();
    raw.execute(
        "INSERT INTO iceberg_tables VALUES ('lake', 'db', 'empty', NULL, NULL)",
        [],
    )
    .unwrap();
    let e = load("empty").unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE", "{e}");
}

#[test]
fn metadata_larger_than_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let _file = catalog_file(dir.path(), &table.metadata_location);
    let mut deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    deps.max_response_bytes = 64;
    let u = uri(dir.path());
    let catalog = build(
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        DeclMode::Embedded,
        &deps,
    )
    .unwrap();
    let e = block_on(catalog.load_table(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Current,
        FORM,
    ))
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLimitExceeded,
        "{e}"
    );
}

#[test]
fn a_missing_directory_fails_the_call_and_the_next_call_tries_again() {
    let dir = tempfile::tempdir().unwrap();
    let later = dir.path().join("later");
    let catalog = embedded(&later);
    let caller = CatalogCaller::server("lake");
    let e = block_on(catalog.list_namespaces(&caller, &[])).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE", "{e}");
    std::fs::create_dir_all(&later).unwrap();
    assert_eq!(
        block_on(catalog.list_namespaces(&caller, &[])).unwrap(),
        Some(Vec::new())
    );
}

/// A policy that records the locations it is asked about and passes them all.
struct Recording(std::sync::Mutex<Vec<String>>);

impl crate::location::LocationPolicy for Recording {
    fn check(&self, location: &str) -> Result<(), crate::location::LocationRule> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(location.to_owned());
        Ok(())
    }
}

/// #1324: the check after the open is on the file that is open, whatever the path names by then.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
#[test]
fn the_metadata_check_follows_the_open_file_not_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let dir = std::fs::canonicalize(dir.path()).unwrap();
    let inside = dir.join("inside.json");
    let outside = dir.join("outside.json");
    std::fs::write(&inside, "{}").unwrap();
    std::fs::write(&outside, "{}").unwrap();
    let link = dir.join("link.json");
    std::os::unix::fs::symlink(&inside, &link).unwrap();
    let file = std::fs::File::open(&link).unwrap();
    // The link is retargeted after the open, as an attacker would.
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    let policy = Recording(std::sync::Mutex::new(Vec::new()));
    crate::opened::check_opened("lake", &file, "t", &policy, "metadata file").unwrap();
    let seen = policy.0.lock().unwrap().clone();
    assert_eq!(seen, vec![format!("file://{}", inside.display())]);
}

/// A policy that allows one folder and points `link` at `during` while it checks, and at `after` when it is done.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
struct Relinking {
    allowed: String,
    link: std::path::PathBuf,
    during: std::path::PathBuf,
    after: std::path::PathBuf,
}

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
impl crate::location::LocationPolicy for Relinking {
    #[expect(
        clippy::unwrap_in_result,
        reason = "a failed step is the test's failure"
    )]
    fn check(&self, location: &str) -> Result<(), crate::location::LocationRule> {
        let point_at = |target: &std::path::Path| {
            std::fs::remove_file(&self.link).unwrap();
            std::os::unix::fs::symlink(target, &self.link).unwrap();
        };
        point_at(&self.during);
        let path = location.strip_prefix("file://").unwrap();
        let real = std::fs::canonicalize(path).unwrap();
        point_at(&self.after);
        if real.starts_with(&self.allowed) {
            Ok(())
        } else {
            Err(crate::location::LocationRule::OutsideAllowedRoots)
        }
    }
}

/// The check is on the open file through the whole check, whatever the path names before, during and after it.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
#[test]
fn the_metadata_check_does_not_look_the_path_up_again() {
    let dir = tempfile::tempdir().unwrap();
    let dir = std::fs::canonicalize(dir.path()).unwrap();
    let (allowed, other) = (dir.join("allowed"), dir.join("other"));
    for d in [&allowed, &other] {
        std::fs::create_dir(d).unwrap();
        std::fs::write(d.join("m.json"), "{}").unwrap();
    }
    let link = dir.join("link.json");
    for (opened, during, passes) in [(&other, &allowed, false), (&allowed, &other, true)] {
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(opened.join("m.json"), &link).unwrap();
        let file = std::fs::File::open(&link).unwrap();
        let policy = Relinking {
            allowed: allowed.to_str().unwrap().to_owned(),
            link: link.clone(),
            during: during.join("m.json"),
            after: opened.join("m.json"),
        };
        let checked = crate::opened::check_opened("lake", &file, "t", &policy, "metadata file");
        assert_eq!(checked.is_ok(), passes, "{}", opened.display());
    }
}

/// A listing is of the directory that is open, not of the one its path names by then.
#[cfg(unix)]
#[test]
fn a_listing_follows_the_open_directory() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("d");
    std::fs::create_dir_all(at.join("sub")).unwrap();
    std::fs::write(at.join("f"), "").unwrap();
    let file = std::fs::File::open(&at).unwrap();
    std::fs::rename(&at, dir.path().join("moved")).unwrap();
    std::fs::create_dir(&at).unwrap();
    std::fs::write(at.join("other"), "").unwrap();
    let mut names = crate::opened::list(&file, &at).unwrap();
    names.sort();
    assert_eq!(
        names,
        vec![("f".to_owned(), false), ("sub".to_owned(), true)]
    );
    assert!(crate::opened::has_file(&file, &at, "f"));
    assert!(!crate::opened::has_file(&file, &at, "sub"));
    assert!(!crate::opened::has_file(&file, &at, "other"));
}

#[test]
fn push_ingest_is_refused_for_a_table_of_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let _file = catalog_file(dir.path(), &table.metadata_location);
    let u = uri(dir.path());
    let s = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        &[],
    );
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
        arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
    ]));
    let target = PushTarget {
        catalog: Some("lake".to_owned()),
        schema: Some("db".to_owned()),
        table: "t".to_owned(),
        stream: "a".to_owned(),
    };
    // The catalog only reads: its tables have no way to commit.
    let e = block_on(s.open_push(target, schema, PushStart::New)).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_INGEST_UNSUPPORTED_TABLE", "{e}");
}
