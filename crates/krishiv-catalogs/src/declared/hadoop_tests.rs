// SPDX-License-Identifier: Apache-2.0
//! Declared `hadoop` catalogs (IF-2a PR 2): a table the connector's test helper wrote, laid out as Spark's
//! `HadoopCatalog` leaves it (`v<N>.metadata.json`, `version-hint.text`), read through a session; another writer's commit seen by the
//! next query; listings; time travel; the declaration's checks; the allowed folders.

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::{TableRead, TableVersion, TableVersionSpec};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;

use super::IcebergHadoopFactory;
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps, ident};

fn ns(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|p| (*p).to_owned()).collect()
}

fn local_path(location: &str) -> &str {
    location.strip_prefix("file://").unwrap_or(location)
}

/// The metadata file the table had before its last commit (its first snapshot).
fn previous_metadata(table: &WrittenTable) -> String {
    let log = table.metadata["metadata-log"].as_array().unwrap();
    log.last().unwrap()["metadata-file"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// `dir/db/t/metadata` as Spark's Hadoop catalog leaves the table at its first snapshot: `v1.metadata.json` and
/// the hint `1`. Returns the table and its metadata directory.
pub(super) fn hadoop_table(dir: &Path) -> (WrittenTable, std::path::PathBuf) {
    let table = write_table(dir).unwrap();
    let meta = dir.join("db").join("t").join("metadata");
    std::fs::copy(
        local_path(&previous_metadata(&table)),
        meta.join("v1.metadata.json"),
    )
    .unwrap();
    std::fs::write(meta.join("version-hint.text"), "1").unwrap();
    (table, meta)
}

fn decl(pairs: &[(&str, &str)], mode: DeclMode) -> Result<CatalogDecl, KrishivError> {
    let mut d =
        CatalogDeclarations::parse(pairs.iter().copied(), mode, &[CatalogType::Hadoop], None)?;
    Ok(d.catalogs.remove(0))
}

fn build(
    pairs: &[(&str, &str)],
    mode: DeclMode,
    deps: &CatalogDeps,
) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
    let d = decl(pairs, mode)?;
    IcebergHadoopFactory.validate(&d, deps)?;
    IcebergHadoopFactory.build(&d, deps)
}

fn embedded(dir: &Path) -> Arc<dyn CallerCatalog> {
    let w = dir.display().to_string();
    build(
        &[
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", w.as_str()),
        ],
        DeclMode::Embedded,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
    )
    .unwrap()
}

pub(super) fn session(mode: DeclMode, pairs: &[(&str, &str)], config: &[(&str, &str)]) -> Session {
    let mut setup = CatalogSetup::new(mode).factory(Arc::new(IcebergHadoopFactory));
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
fn a_session_reads_a_table_of_the_warehouse_and_sees_the_next_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (table, meta) = hadoop_table(dir.path());
    let w = dir.path().display().to_string();
    // Spark's own spelling of the declaration.
    let s = session(
        DeclMode::Embedded,
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "hadoop"),
            ("spark.sql.catalog.lake.warehouse", w.as_str()),
        ],
        &[],
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b")])
    );
    // Another writer (Spark's HadoopCatalog) makes version 2: the next query reads it.
    let next = std::fs::read(local_path(&table.metadata_location)).unwrap();
    std::fs::write(meta.join("v2.metadata.json"), next).unwrap();
    std::fs::write(meta.join("version-hint.text"), "2").unwrap();
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id > 1"),
        pairs(&[(2, "b"), (3, "c")])
    );
    // A missing table and namespace are Spark's errors.
    for q in ["SELECT * FROM lake.db.nope", "SELECT * FROM lake.nope.t"] {
        let e = run(&s, q).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{q}: {e}");
    }
    // The catalog is read-only unless `option.write = true`: nothing is written.
    let e = run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap_err();
    assert_eq!(class(&e), "UNSUPPORTED_FEATURE.TABLE_OPERATION", "{e}");
    assert!(!meta.join("v3.metadata.json").exists());
}

#[test]
fn the_catalog_reads_a_snapshot_by_id_and_lists_the_warehouse() {
    let dir = tempfile::tempdir().unwrap();
    let (table, meta) = hadoop_table(dir.path());
    std::fs::copy(
        local_path(&table.metadata_location),
        meta.join("v2.metadata.json"),
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("db").join("inner")).unwrap();
    let catalog = embedded(dir.path());
    let caller = CatalogCaller::server("lake");
    let first = TableVersion(table.snapshots[0]);
    let at = block_on(catalog.load_declared(
        &caller,
        &ident(&["db"], "t"),
        TableRead::Spec(TableVersionSpec::Version(first.0.to_string())),
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(at.meta.version(), Some(first));
    assert!(at.table.is_some());
    // The hint says 1, but version 2 is there: it is the current one.
    let current =
        block_on(catalog.load_table(&caller, &ident(&["db"], "t"), TableRead::Current, FORM))
            .unwrap()
            .unwrap();
    assert_eq!(current.version(), Some(TableVersion(table.snapshots[1])));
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
    assert_eq!(
        block_on(catalog.list_tables(&caller, &ns(&["nope"]))).unwrap(),
        None
    );
    for id in [
        ident(&["db"], "nope"),
        ident(&["nope"], "t"),
        ident(&[], "t"),
    ] {
        assert!(
            block_on(catalog.load_table(&caller, &id, TableRead::Current, FORM))
                .unwrap()
                .is_none(),
            "{id:?}"
        );
    }
    let before = catalog.epoch();
    assert!(block_on(catalog.refresh(&caller, &ident(&["db"], "t"))).unwrap());
    assert!(!block_on(catalog.refresh(&caller, &ident(&["db"], "nope"))).unwrap());
    assert!(catalog.epoch() > before);
}

#[test]
fn declarations_the_factory_refuses() {
    let deps_e = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    for (warehouse, extra, want) in [
        ("relative/wh", None, "KRISHIV_INVALID_CONFIG_VALUE"),
        ("file://host/wh", None, "KRISHIV_INVALID_CONFIG_VALUE"),
        ("/a/../b", None, "KRISHIV_INVALID_CONFIG_VALUE"),
        // An object store: refused with the pointer to the other catalogs.
        ("s3://bucket/wh", None, "KRISHIV_UNSUPPORTED_FEATURE"),
        (
            "/tmp/wh",
            Some(("krishiv.catalog.lake.storage", "vended")),
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
    ] {
        let mut all = vec![
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", warehouse),
        ];
        all.extend(extra);
        let e = build(&all, DeclMode::Embedded, &deps_e).unwrap_err();
        assert_eq!(class(&e), want, "{all:?}: {e}");
        if warehouse.starts_with("s3:") {
            let text = e.to_string();
            assert!(
                text.contains("`sql`") && text.contains("`iceberg-rest`"),
                "{text}"
            );
            assert!(!text.contains("bucket"), "{text}");
        }
    }
}

#[test]
fn a_server_opens_a_warehouse_only_under_its_allowed_roots() {
    let root = tempfile::tempdir().unwrap();
    let inside = std::fs::canonicalize(root.path()).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let elsewhere = std::fs::canonicalize(elsewhere.path()).unwrap();
    let deps =
        deps(DeclMode::Server, PrivateAddresses::Allow).with_local_roots(vec![inside.clone()]);
    let ok = inside.display().to_string();
    let outside = elsewhere.display().to_string();
    build(
        &[
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", ok.as_str()),
        ],
        DeclMode::Server,
        &deps,
    )
    .unwrap();
    let e = build(
        &[
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", outside.as_str()),
        ],
        DeclMode::Server,
        &deps,
    )
    .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_INVALID_CONFIG_VALUE", "{e}");
}

/// A table directory linked to one outside the allowed roots is refused when it is opened, in a query.
#[test]
fn a_server_reads_tables_only_under_its_allowed_roots() {
    let root = tempfile::tempdir().unwrap();
    let inside = std::fs::canonicalize(root.path()).unwrap();
    hadoop_table(&inside);
    let elsewhere = tempfile::tempdir().unwrap();
    let elsewhere = std::fs::canonicalize(elsewhere.path()).unwrap();
    hadoop_table(&elsewhere);
    std::os::unix::fs::symlink(elsewhere.join("db"), inside.join("foreign")).unwrap();
    let w = inside.display().to_string();
    let roots = inside.display().to_string();
    let s = session(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", w.as_str()),
        ],
        &[("krishiv.io.local.allowedRoots", roots.as_str())],
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b")])
    );
    let e = run(&s, "SELECT * FROM lake.foreign.t").unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
}

/// A metadata file the hint names that is gzip cut short, too large or not JSON is refused as the SQL catalog
/// refuses it.
#[test]
fn metadata_the_catalog_cannot_read_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_table, meta) = hadoop_table(dir.path());
    let catalog = embedded(dir.path());
    let caller = CatalogCaller::server("lake");
    std::fs::write(meta.join("v2.metadata.json"), "{").unwrap();
    let e = block_on(catalog.load_table(&caller, &ident(&["db"], "t"), TableRead::Current, FORM))
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE", "{e}");
    std::fs::write(
        meta.join("v3.metadata.json"),
        [
            0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff, 0xab, 0xae, 0x05, 0,
        ],
    )
    .unwrap();
    let e = block_on(catalog.load_table(&caller, &ident(&["db"], "t"), TableRead::Current, FORM))
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_FAILURE", "{e}");
}

/// `write.metadata.compression-codec = gzip`: Spark names the file `v<N>.gz.metadata.json`, and older writers
/// `v<N>.metadata.json.gz`.
#[test]
fn a_gzip_metadata_file_is_the_next_version() {
    use std::io::Write as _;
    for name in ["v2.gz.metadata.json", "v2.metadata.json.gz"] {
        let dir = tempfile::tempdir().unwrap();
        let (table, meta) = hadoop_table(dir.path());
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&serde_json::to_vec(&table.metadata).unwrap())
            .unwrap();
        std::fs::write(meta.join(name), gz.finish().unwrap()).unwrap();
        let w = dir.path().display().to_string();
        let s = session(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "hadoop"),
                ("krishiv.catalog.lake.warehouse", w.as_str()),
            ],
            &[],
        );
        let sql = "SELECT id, name FROM lake.db.t WHERE id > 1 ORDER BY id";
        assert_eq!(rows(&s, sql), pairs(&[(2, "b"), (3, "c")]), "{name}");
    }
}
