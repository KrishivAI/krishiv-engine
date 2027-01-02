// SPDX-License-Identifier: Apache-2.0
//! Appends into an Iceberg table of a declared `hive` catalog with `option.write = true` (IF-2 PR 3), end to end:
//! the table the connector's test helper wrote, registered in a stateful fake metastore over real Thrift, opened
//! as a provider through the declared catalog, appended to, the metastore's pointer moved under a table lock, and
//! the rows read back by SQL; a foreign commit rebased over; a lost answer to the alter found by the probe; the
//! catalog's cached answer dropped once a commit landed.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::sync::Arc;
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_connectors_iceberg::testing::{LocalIo, WrittenTable, append, write_table};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::TableIdent;
use krishiv_session::catalog_decl::{CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, ScanInputs, ScopedStores};
use krishiv_store::egress::PrivateAddresses;

use super::HiveFactory;
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps};
use crate::hive::fake_metastore::{AlterFault, FakeMetastore, State, iceberg_table};
use crate::hive::value::TValue;
use thrift::protocol::TType;

pub(super) fn fake(table: &WrittenTable, state: State) -> FakeMetastore {
    let mut state = state;
    let mut held = iceberg_table("db", "t", &table.metadata_location, &table.location);
    // Iceberg writes the table's columns into the storage descriptor.
    set_columns(&mut held, &[("id", "bigint"), ("name", "string")]);
    state.tables.insert(("db".to_owned(), "t".to_owned()), held);
    FakeMetastore::start(state)
}

/// Sets the column list of `table`'s storage descriptor (field 7.1).
fn set_columns(table: &mut TValue, columns: &[(&str, &str)]) {
    let TValue::Struct(fields) = table else {
        panic!("a table is a struct");
    };
    let Some((_, TValue::Struct(sd))) = fields.iter_mut().find(|(id, _)| *id == 7) else {
        panic!("a table has a storage descriptor");
    };
    let columns = columns
        .iter()
        .map(|(n, t)| TValue::Struct(vec![(1, TValue::string(n)), (2, TValue::string(t))]))
        .collect();
    sd[0] = (1, TValue::List(TType::Struct, columns));
}

/// The declared catalog `hms` over `fake`, writing, its answers kept an hour.
fn catalog(fake: &FakeMetastore, extra: &[(&str, &str)]) -> Arc<dyn CallerCatalog> {
    let uri = format!("thrift://{}", fake.address);
    let mut pairs = vec![
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", uri.as_str()),
        ("krishiv.catalog.hms.option.write", "true"),
    ];
    pairs.extend_from_slice(extra);
    let mut d =
        CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Hive], None).unwrap();
    let d = d.catalogs.remove(0);
    HiveFactory::build_with_ttl(
        &d,
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        Duration::from_secs(3600),
    )
    .unwrap()
}

fn ident() -> TableIdent {
    TableIdent {
        catalog: "hms".to_owned(),
        namespace: vec!["db".to_owned()],
        name: "t".to_owned(),
    }
}

/// `db.t` opened as a provider inside a query (its metadata read with the query's inputs).
fn open(catalog: &Arc<dyn CallerCatalog>, io: &LocalIo) -> Arc<dyn TableProvider> {
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    let loaded = block_on(catalog.load_declared_with(
        &CatalogCaller::server("hms"),
        &ident(),
        krishiv_plan::TableRead::Current,
        FORM,
        Some(inputs.clone()),
    ))
    .unwrap()
    .unwrap();
    block_on(loaded.table.unwrap().open(inputs)).unwrap()
}

/// The rows of `db.t` read by a session over `fake` (a catalog of its own, so nothing is cached).
fn read_back(fake: &FakeMetastore) -> Vec<(i64, String)> {
    let uri = format!("thrift://{}", fake.address);
    let setup = krishiv_session::catalog_registry::CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(HiveFactory))
        .setting("krishiv.catalog.hms.type", "hive")
        .setting("krishiv.catalog.hms.uri", uri.as_str());
    let runtime = krishiv_session::EngineRuntime::builder()
        .catalogs(setup)
        .build()
        .unwrap();
    let session = krishiv_session::Session::builder()
        .runtime(runtime)
        .build()
        .unwrap();
    rows(&session, "SELECT id, name FROM hms.db.t ORDER BY id")
}

pub(super) fn pointer(fake: &FakeMetastore) -> (String, Option<String>) {
    let p = fake.state().tables[&("db".to_owned(), "t".to_owned())]
        .field(9)
        .and_then(crate::hive::value::TValue::as_string_map)
        .unwrap();
    (
        p["metadata_location"].clone(),
        p.get("previous_metadata_location").cloned(),
    )
}

fn count(fake: &FakeMetastore, method: &str) -> usize {
    fake.state().calls.iter().filter(|c| *c == method).count()
}

#[test]
fn an_append_commits_through_the_hive_metastore() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &[]);
    let provider = open(&cat, &io);
    assert!(provider.capabilities().batch_write);
    append(&*provider, &[(4, "d")]).unwrap();
    let (now, previous) = pointer(&fake);
    assert_eq!(previous.as_deref(), Some(table.metadata_location.as_str()));
    assert!(
        now.starts_with(&format!("{}/metadata/", table.location)),
        "{now}"
    );
    assert!(now.ends_with(".metadata.json"), "{now}");
    {
        let s = fake.state();
        let p = s.tables[&("db".to_owned(), "t".to_owned())]
            .field(9)
            .and_then(crate::hive::value::TValue::as_string_map)
            .unwrap();
        assert_eq!(p["numRows"], "4");
        assert_eq!(p["snapshot-count"], "3");
        assert_eq!(p["DO_NOT_UPDATE_STATS"], "true");
    }
    assert_eq!(count(&fake, "lock"), 1);
    assert_eq!(count(&fake, "unlock"), 1);
    assert_eq!(count(&fake, "alter_table_with_environment_context"), 1);
    assert_eq!(
        read_back(&fake),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// Changes the metadata file the metastore names.
fn edit_metadata(table: &WrittenTable, edit: impl FnOnce(&mut serde_json::Value)) {
    let path = table.metadata_location.strip_prefix("file://").unwrap();
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    edit(&mut json);
    std::fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
}

/// Sets the table property `key`.
fn set_property(table: &WrittenTable, key: &str, value: &str) {
    edit_metadata(table, |json| json["properties"][key] = value.into());
}

/// `db.t` loaded for `read` and opened: the refusal, or the provider. With `preload` the load reads
/// the metadata itself; without it only the open does.
fn open_for(
    catalog: &Arc<dyn CallerCatalog>,
    io: &LocalIo,
    read: krishiv_plan::TableRead,
    preload: bool,
) -> Result<Arc<dyn TableProvider>, krishiv_common::error::KrishivError> {
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    let loaded = block_on(catalog.load_declared_with(
        &CatalogCaller::server("hms"),
        &ident(),
        read,
        FORM,
        preload.then(|| inputs.clone()),
    ))?
    .unwrap();
    block_on(loaded.table.unwrap().open(inputs))
}

/// A write of a session whose `spark.wap.branch` is `audit`.
fn wap_write() -> krishiv_plan::TableRead {
    krishiv_plan::WriteBranchRequest {
        wap_branch: Some("audit".to_owned()),
        ..Default::default()
    }
    .into_read()
}

/// These catalogs commit to the table itself, so a write `spark.wap.branch` sends to a branch is refused, never
/// published on `main`; a table that does not enable WAP ignores the setting, as Iceberg does.
#[test]
fn a_wap_branch_is_refused_only_where_the_table_enables_it() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let io = LocalIo::new(dir.path()).unwrap();

    let ignored = open_for(&catalog(&fake, &[]), &io, wap_write(), true).unwrap();
    assert!(ignored.capabilities().batch_write);

    set_property(&table, "write.wap.enabled", "true");
    let before = pointer(&fake);
    for preload in [true, false] {
        let Err(e) = open_for(&catalog(&fake, &[]), &io, wap_write(), preload) else {
            panic!("preload {preload}: the write was not refused");
        };
        assert_eq!(
            e.error_class(),
            krishiv_common::error::ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
        assert!(e.to_string().contains("branch `audit`"), "{e}");
    }
    assert_eq!(pointer(&fake), before);
    assert_eq!(count(&fake, "alter_table_with_environment_context"), 0);
}

/// A read `spark.wap.branch` would send to a branch is refused here, never answered from `main`. A table that does
/// not enable WAP, or holds no ref of that name, is read as usual.
#[test]
fn a_read_of_a_wap_branch_is_refused_only_where_the_table_has_it() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let io = LocalIo::new(dir.path()).unwrap();
    edit_metadata(&table, |json| {
        let id = json["current-snapshot-id"].clone();
        json["refs"]["audit"] = serde_json::json!({ "snapshot-id": id, "type": "branch" });
    });
    let read = |name: &str| krishiv_plan::TableRead::SessionBranch(name.into());
    for (enabled, name, refused) in [
        (false, "audit", false),
        (true, "absent", false),
        (true, "main", false),
        (true, "audit", true),
    ] {
        if enabled {
            set_property(&table, "write.wap.enabled", "true");
        }
        for preload in [true, false] {
            let opened = open_for(&catalog(&fake, &[]), &io, read(name), preload);
            match opened {
                Ok(_) => assert!(!refused, "{name}, preload {preload}: not refused"),
                Err(e) => {
                    assert!(refused, "{name}, preload {preload}: {e}");
                    assert_eq!(
                        e.error_class(),
                        krishiv_common::error::ErrorClass::KrishivUnsupportedFeature,
                        "{e}"
                    );
                    assert!(e.to_string().contains("reading the branch"), "{e}");
                }
            }
        }
    }
}

/// Two providers opened at the same snapshot: the second append finds the pointer moved, rebases over the
/// first, and both land.
#[test]
fn a_foreign_commit_is_rebased_over() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &[]);
    let (first, second) = (open(&cat, &io), open(&cat, &io));
    append(&*first, &[(4, "d")]).unwrap();
    append(&*second, &[(5, "e")]).unwrap();
    assert_eq!(count(&fake, "alter_table_with_environment_context"), 2);
    assert_eq!(
        read_back(&fake),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")])
    );
}

/// The alter applied but its answer was lost: the loop's probe finds the write in the file the pointer now
/// names, and nothing is sent twice.
#[test]
fn a_lost_answer_is_found_by_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(
        &table,
        State {
            alter_faults: [AlterFault::LoseAfterApply].into(),
            ..State::default()
        },
    );
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &[]);
    append(&*open(&cat, &io), &[(4, "d")]).unwrap();
    assert_eq!(count(&fake, "alter_table_with_environment_context"), 1);
    assert_eq!(
        read_back(&fake),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// No-lock mode by the catalog option, on a Hive 4 metastore: no lock calls, the pointer checked by the server.
#[test]
fn the_catalog_option_chooses_no_lock_mode() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(
        &table,
        State {
            hive4: true,
            ..State::default()
        },
    );
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(
        &fake,
        &[("krishiv.catalog.hms.option.lock-enabled", "false")],
    );
    append(&*open(&cat, &io), &[(4, "d")]).unwrap();
    assert_eq!(count(&fake, "lock"), 0);
    let env = fake.state().environments[0].clone();
    assert_eq!(env["expected_parameter_value"], table.metadata_location);
}

/// The catalog keeps a table's answer an hour; a landed commit drops it, so the next load reads the new pointer.
#[test]
fn a_landed_commit_drops_the_cached_answer() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = catalog(&fake, &[]);
    let provider = open(&cat, &io);
    let before = count(&fake, "get_table");
    let _ = open(&cat, &io);
    assert_eq!(count(&fake, "get_table"), before, "served from the cache");
    append(&*provider, &[(4, "d")]).unwrap();
    let reads = count(&fake, "get_table");
    let after = open(&cat, &io);
    assert_eq!(count(&fake, "get_table"), reads + 1, "asked again");
    // The reopened provider starts at the new snapshot: its own append needs no rebase.
    let alters = count(&fake, "alter_table_with_environment_context");
    append(&*after, &[(5, "e")]).unwrap();
    assert_eq!(
        count(&fake, "alter_table_with_environment_context"),
        alters + 1
    );
}

/// Without `option.write` the table opens read-only, and the catalog's own options are checked at startup.
#[test]
fn read_only_by_default_and_the_options_are_checked() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let fake = fake(&table, State::default());
    let uri = format!("thrift://{}", fake.address);
    let base = [
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", uri.as_str()),
    ];
    let build = |extra: &[(&'static str, &'static str)]| {
        let mut pairs = base.to_vec();
        pairs.extend_from_slice(extra);
        let mut d =
            CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Hive], None)
                .unwrap();
        HiveFactory::build_with_ttl(
            &d.catalogs.remove(0),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
            Duration::ZERO,
        )
    };
    let io = LocalIo::new(dir.path()).unwrap();
    let provider = open(&build(&[]).unwrap(), &io);
    assert!(!provider.capabilities().batch_write);
    let e = build(&[("krishiv.catalog.hms.option.lock-enabled", "maybe")]).unwrap_err();
    assert!(e.to_string().contains("option.lock-enabled"), "{e}");
    let e = build(&[("krishiv.catalog.hms.option.engine.hive.enabled", "1")]).unwrap_err();
    assert!(e.to_string().contains("engine.hive.enabled"), "{e}");
}

/// Against a real metastore (run by hand): Spark made
/// `interop.k` (`id BIGINT, name STRING`) through Iceberg's `HiveCatalog` with its warehouse under
/// `KRISHIV_HMS_INTEROP_WAREHOUSE`; this appends one row through the metastore's lock and alter, and Spark
/// reads it back after (`tests/fixtures/iceberg-hms/spark-4.1/README.md`).
#[test]
#[ignore = "run by hand: needs a Hive metastore (KRISHIV_HMS_INTEROP_URI and _WAREHOUSE)"]
fn a_real_metastore_takes_an_append() {
    let uri = std::env::var("KRISHIV_HMS_INTEROP_URI").expect("KRISHIV_HMS_INTEROP_URI");
    let warehouse =
        std::env::var("KRISHIV_HMS_INTEROP_WAREHOUSE").expect("KRISHIV_HMS_INTEROP_WAREHOUSE");
    let pairs = [
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", uri.as_str()),
        ("krishiv.catalog.hms.option.write", "true"),
    ];
    let mut d =
        CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Hive], None).unwrap();
    let cat = HiveFactory::build_with_ttl(
        &d.catalogs.remove(0),
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        Duration::from_secs(1),
    )
    .unwrap();
    let io = LocalIo::new(std::path::Path::new(&warehouse)).unwrap();
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    let ident = TableIdent {
        catalog: "hms".to_owned(),
        namespace: vec!["interop".to_owned()],
        name: "k".to_owned(),
    };
    let loaded = block_on(cat.load_declared_with(
        &CatalogCaller::server("hms"),
        &ident,
        krishiv_plan::TableRead::Current,
        FORM,
        Some(inputs.clone()),
    ))
    .unwrap()
    .unwrap();
    let provider = block_on(loaded.table.unwrap().open(inputs)).unwrap();
    append(&*provider, &[(7, "krishiv")]).unwrap();
}
