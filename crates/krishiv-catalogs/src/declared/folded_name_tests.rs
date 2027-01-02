// SPDX-License-Identifier: Apache-2.0
//! Access to a declared catalog's table written in another letter case, by the catalog's own rule
//! (`CatalogFactory::folds_names`): with `spark.sql.caseSensitive = true`, `DB.T` of a Hive, Glue or Unity
//! catalog is the table `db.t` and is asked about under that name too, and `T` and `t` of an Iceberg REST
//! catalog are two tables.

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{CatalogFactory, CatalogSetup};
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, Privilege, Securable, Session,
};

/// Allows everything but the table of this exact name (`catalog.namespace.table`).
struct AllBut(&'static str);

impl AccessPolicy for AllBut {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = matches!(securable, Securable::Table(t) if t.parts().join(".") == self.0);
        let decision = if denied {
            AccessDecision::Deny {
                reason: "test".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(async move { Ok(decision) })
    }
}

/// A case-sensitive session over the one catalog `settings` declare, denied the table `denied`.
fn session(
    factory: Arc<dyn CatalogFactory>,
    settings: &[(&str, &str)],
    denied: &'static str,
) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(factory);
    for (k, v) in settings {
        setup = setup.setting(*k, *v);
    }
    let s = Session::builder()
        .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap())
        .access_policy(Arc::new(AllBut(denied)))
        .build()
        .unwrap();
    s.conf().set("spark.sql.caseSensitive", "true").unwrap();
    s
}

/// Whether the access check refused `sql`; any other outcome is the catalog's own.
fn refused(s: &Session, sql: &str) -> bool {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => false,
        Err(e) => e.error_class() == ErrorClass::KrishivInsufficientPermissions,
    }
}

/// Statements on `table` that read, write, change and drop it.
fn statements(table: &str) -> [String; 5] {
    [
        format!("SELECT id FROM {table}"),
        format!("INSERT INTO {table} VALUES (9, 'z')"),
        format!("DELETE FROM {table} WHERE id = 1"),
        format!("ALTER TABLE {table} SET TBLPROPERTIES ('k' = 'v')"),
        format!("DROP TABLE {table}"),
    ]
}

/// A session denied `<catalog>.db.t` is refused every statement on `<catalog>.DB.T`.
#[cfg(any(
    feature = "hive-session",
    feature = "glue-session",
    feature = "unity-session"
))]
fn assert_folds(
    factory: &Arc<dyn CatalogFactory>,
    settings: &[(&str, &str)],
    catalog: &str,
    denied: &'static str,
) {
    let s = session(Arc::clone(factory), settings, denied);
    for sql in statements(&format!("{catalog}.DB.T")) {
        assert!(refused(&s, &sql), "{sql}");
    }
}

/// The refusals of [`assert_folds`] come from the rule on the table: without one on it, none is raised.
#[cfg(any(
    feature = "hive-session",
    feature = "glue-session",
    feature = "unity-session"
))]
fn assert_allowed(factory: Arc<dyn CatalogFactory>, settings: &[(&str, &str)], catalog: &str) {
    let s = session(factory, settings, "another.db.t");
    for sql in statements(&format!("{catalog}.DB.T")) {
        assert!(!refused(&s, &sql), "{sql}");
    }
}

#[cfg(feature = "hive-session")]
#[test]
fn a_hive_table_is_asked_about_under_its_folded_name() {
    use super::hive_write_tests::{fake, pointer};
    let dir = tempfile::tempdir().unwrap();
    let table = krishiv_connectors_iceberg::testing::write_table(dir.path()).unwrap();
    let fake = fake(&table, crate::hive::fake_metastore::State::default());
    let uri = format!("thrift://{}", fake.address);
    let settings = [
        ("krishiv.catalog.hms.type", "hive"),
        ("krishiv.catalog.hms.uri", uri.as_str()),
        ("krishiv.catalog.hms.option.write", "true"),
    ];
    let factory: Arc<dyn CatalogFactory> = Arc::new(super::HiveFactory);
    assert_folds(&factory, &settings, "hms", "hms.db.t");
    assert_eq!(pointer(&fake).0, table.metadata_location);
    assert_allowed(factory, &settings, "hms");
}

#[cfg(feature = "glue-session")]
#[test]
fn a_glue_table_is_asked_about_under_its_folded_name() {
    use super::glue_write_tests::{fake, secret_file, settings, writing};
    let dir = tempfile::tempdir().unwrap();
    let table = krishiv_connectors_iceberg::testing::write_table(dir.path()).unwrap();
    let secret = secret_file(dir.path());
    let fake = fake(&table);
    let mut settings = settings(&fake, &secret);
    settings.extend(writing());
    let factory: Arc<dyn CatalogFactory> = Arc::new(super::GlueFactory);
    assert_folds(&factory, &settings, "gl", "gl.db.t");
    assert_eq!(
        fake.parameter("metadata_location").as_deref(),
        Some(table.metadata_location.as_str())
    );
    assert_allowed(factory, &settings, "gl");
}

#[cfg(feature = "unity-session")]
#[test]
fn a_unity_table_is_asked_about_under_its_folded_name() {
    use super::unity_write_tests::{LOCATION, uc};
    let (server, operations) = uc("DELTA", "EXTERNAL", LOCATION);
    let settings = [
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "vended"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    let factory: Arc<dyn CatalogFactory> = Arc::new(super::UnityFactory);
    assert_folds(&factory, &settings, "lake", "lake.db.t");
    assert!(operations.lock().unwrap().is_empty());
    assert_allowed(factory, &settings, "lake");
}

#[test]
fn an_iceberg_rest_catalog_keeps_two_spellings_apart() {
    let server = super::call_tests::empty();
    let settings = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
    ];
    let s = session(Arc::new(super::IcebergRestFactory), &settings, "lake.db.t");
    for (own, other) in statements("lake.db.t")
        .into_iter()
        .zip(statements("lake.db.T"))
    {
        assert!(refused(&s, &own), "{own}");
        assert!(!refused(&s, &other), "{other}");
    }
    // A session that folds names asks about `db.t` for both.
    s.conf().set("spark.sql.caseSensitive", "false").unwrap();
    for sql in statements("lake.db.T") {
        assert!(refused(&s, &sql), "{sql}");
    }
}
