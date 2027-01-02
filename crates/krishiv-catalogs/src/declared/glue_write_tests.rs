// SPDX-License-Identifier: Apache-2.0
//! Appends into an Iceberg table of a declared `glue` catalog with `option.write = true` (IF-2 PR 4), end to end:
//! the table the connector's test helper wrote, registered in a stateful fake Glue server, opened as a provider
//! through the declared catalog, appended to, the pointer moved by `UpdateTable` at the table's version, and the
//! rows read back by SQL; a foreign commit rebased over; a lost answer found by the probe; read-only by default.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_connectors_iceberg::testing::{LocalIo, WrittenTable, append, write_table};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::TableIdent;
use krishiv_session::catalog_decl::{CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, CatalogSetup, ScanInputs, ScopedStores,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;
use serde_json::json;

use super::GlueFactory;
use super::glue_commit_tests::{FakeGlue, Fault, iceberg_entry};
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps};

pub(super) fn secret_file(dir: &Path) -> String {
    let path = dir.join("glue-secret");
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(b"wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY")
        .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    format!("file:{}", path.display())
}

pub(super) fn fake(table: &WrittenTable) -> FakeGlue {
    FakeGlue::start(iceberg_entry(&table.metadata_location, &json!({})))
}

pub(super) fn settings<'a>(fake: &'a FakeGlue, secret: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("krishiv.catalog.gl.type", "glue"),
        ("krishiv.catalog.gl.option.region", "eu-west-1"),
        (
            "krishiv.catalog.gl.option.endpoint",
            fake.server.base.as_str(),
        ),
        ("krishiv.catalog.gl.option.accessKeyId", "AKIDEXAMPLE"),
        ("krishiv.catalog.gl.option.secretAccessKey", secret),
    ]
}

/// The declared catalog `gl` over `fake`, its answers kept an hour.
fn catalog(fake: &FakeGlue, secret: &str, extra: &[(&str, &str)]) -> Arc<dyn CallerCatalog> {
    let mut pairs = settings(fake, secret);
    pairs.extend_from_slice(extra);
    let mut d =
        CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Glue], None).unwrap();
    let d = d.catalogs.remove(0);
    GlueFactory::build_with_ttl(
        &d,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        Duration::from_secs(3600),
    )
    .unwrap()
}

pub(super) fn writing<'a>() -> [(&'a str, &'a str); 1] {
    [("krishiv.catalog.gl.option.write", "true")]
}

/// `db.t` opened as a provider inside a query.
fn open(catalog: &Arc<dyn CallerCatalog>, io: &LocalIo) -> Arc<dyn TableProvider> {
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    let ident = TableIdent {
        catalog: "gl".to_owned(),
        namespace: vec!["db".to_owned()],
        name: "t".to_owned(),
    };
    let loaded = block_on(catalog.load_declared_with(
        &CatalogCaller::server("gl"),
        &ident,
        krishiv_plan::TableRead::Current,
        FORM,
        Some(inputs.clone()),
    ))
    .unwrap()
    .unwrap();
    block_on(loaded.table.unwrap().open(inputs)).unwrap()
}

/// The rows of `db.t` read by a session over `fake` (a catalog of its own, so nothing is cached).
fn read_back(fake: &FakeGlue, secret: &str) -> Vec<(i64, String)> {
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(GlueFactory));
    for (k, v) in settings(fake, secret) {
        setup = setup.setting(k, v);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    rows(&session, "SELECT id, name FROM gl.db.t ORDER BY id")
}

#[test]
fn an_append_commits_through_glue() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let secret = secret_file(dir.path());
    let fake = fake(&table);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &secret, &writing());
    let provider = open(&cat, &io);
    assert!(provider.capabilities().batch_write);
    append(&*provider, &[(4, "d")]).unwrap();
    let now = fake.parameter("metadata_location").unwrap();
    assert_eq!(
        fake.parameter("previous_metadata_location").as_deref(),
        Some(table.metadata_location.as_str())
    );
    assert!(
        now.starts_with(&format!("{}/metadata/", table.location)),
        "{now}"
    );
    {
        let s = fake.state();
        assert_eq!(s.updates.len(), 1);
        let columns = s.table["StorageDescriptor"]["Columns"].as_array().unwrap();
        let names: Vec<&str> = columns
            .iter()
            .map(|c| c["Name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["id", "name"]);
        assert_eq!(s.table["StorageDescriptor"]["Location"], table.location);
    }
    assert_eq!(
        read_back(&fake, &secret),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// Two providers opened at the same snapshot: the second append finds the pointer moved, rebases, and both land.
#[test]
fn a_foreign_commit_is_rebased_over() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let secret = secret_file(dir.path());
    let fake = fake(&table);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &secret, &writing());
    let (first, second) = (open(&cat, &io), open(&cat, &io));
    append(&*first, &[(4, "d")]).unwrap();
    append(&*second, &[(5, "e")]).unwrap();
    assert_eq!(fake.state().updates.len(), 2);
    assert_eq!(
        read_back(&fake, &secret),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")])
    );
}

/// The update applied but its answer was a 500: the probe finds the write, and nothing is sent twice.
#[test]
fn a_lost_answer_is_found_by_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let secret = secret_file(dir.path());
    let fake = fake(&table);
    fake.state().faults.push_back(Fault::LoseAfterApply);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &secret, &writing());
    append(&*open(&cat, &io), &[(4, "d")]).unwrap();
    assert_eq!(fake.state().updates.len(), 1);
    assert_eq!(
        read_back(&fake, &secret),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

#[test]
fn read_only_by_default_and_the_options_are_checked() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let secret = secret_file(dir.path());
    let fake = fake(&table);
    let io = LocalIo::new(dir.path()).unwrap();
    let provider = open(&catalog(&fake, &secret, &[]), &io);
    assert!(!provider.capabilities().batch_write);
    for bad in [
        ("krishiv.catalog.gl.option.write", "yes"),
        ("krishiv.catalog.gl.option.glue.skip-archive", "maybe"),
    ] {
        let mut pairs = settings(&fake, &secret);
        pairs.push(bad);
        let mut d =
            CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Glue], None)
                .unwrap();
        let d = d.catalogs.remove(0);
        assert!(
            GlueFactory
                .validate(&d, &deps(DeclMode::Embedded, PrivateAddresses::Allow))
                .is_err(),
            "{bad:?}"
        );
    }
    let cat = catalog(
        &fake,
        &secret,
        &[
            ("krishiv.catalog.gl.option.write", "true"),
            ("krishiv.catalog.gl.option.glue.skip-archive", "false"),
        ],
    );
    append(&*open(&cat, &io), &[(4, "d")]).unwrap();
    assert_eq!(fake.state().updates[0]["SkipArchive"], false);
}
