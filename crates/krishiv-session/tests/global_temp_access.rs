// SPDX-License-Identifier: Apache-2.0
//! Which objects a statement on `global_temp` is asked about while a declared catalog is current: the
//! declared catalog's namespace of that name where the statement acts on it, the session's global
//! temporary views where it acts on those.
#![cfg(test)]

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{BoxFuture, NameForm, PolicyVersion, TableIdent, TableMeta};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, Privilege, Securable, Session,
};

/// A catalog without tables.
#[derive(Debug)]
struct Lake;

impl CallerCatalog for Lake {
    fn load_table<'a>(
        &'a self,
        _: &'a CatalogCaller,
        _: &'a TableIdent,
        _: TableRead,
        _: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// Builds [`Lake`].
#[derive(Debug)]
struct Factory;

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _: &CatalogDecl,
        _: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(Lake))
    }
}

/// Denies the table, view or namespace of one dotted name, and records the names asked about.
#[derive(Debug, Default)]
struct AllBut {
    denied: Mutex<String>,
    asked: Mutex<Vec<String>>,
}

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
        let name = match securable {
            Securable::Table(t) | Securable::View(t) => t.parts().join("."),
            Securable::Namespace(parts) => parts.join("."),
            _ => String::new(),
        };
        let decision = if !name.is_empty() && name == *self.denied.lock().unwrap() {
            AccessDecision::Deny {
                reason: "test".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        self.asked.lock().unwrap().push(name);
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A session with the declared catalog `lake` current and the global temporary view `seen`.
fn session() -> (Session, Arc<AllBut>) {
    let catalogs = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Factory))
        .setting("krishiv.catalog.lake.type", "memory");
    let policy = Arc::new(AllBut::default());
    let s = Session::builder()
        .runtime(EngineRuntime::builder().catalogs(catalogs).build().unwrap())
        .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    run(&s, "CREATE GLOBAL TEMPORARY VIEW seen AS SELECT 1 AS x").unwrap();
    run(&s, "USE lake").unwrap();
    (s, policy)
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(drop)
}

/// Whether the access check refuses `sql` when only `denied` is denied; any other outcome is the
/// statement's own.
fn refused(sql: &str, denied: &str) -> bool {
    let (s, policy) = session();
    denied.clone_into(&mut policy.denied.lock().unwrap());
    match run(&s, sql) {
        Ok(()) => false,
        Err(e) => e.error_class() == ErrorClass::KrishivInsufficientPermissions,
    }
}

#[test]
fn a_table_statement_asks_about_the_current_catalogs_table() {
    for sql in [
        "INSERT INTO GLOBAL_TEMP.t VALUES (1)",
        "DELETE FROM GLOBAL_TEMP.t",
        "ALTER TABLE GLOBAL_TEMP.t SET TBLPROPERTIES ('k' = 'v')",
        "TRUNCATE TABLE GLOBAL_TEMP.t",
        "DROP TABLE GLOBAL_TEMP.t",
    ] {
        assert!(refused(sql, "lake.GLOBAL_TEMP.t"), "{sql}");
        assert!(refused(sql, "lake.global_temp.t"), "{sql}");
        assert!(!refused(sql, "spark_catalog.global_temp.t"), "{sql}");
    }
    let create = "CREATE TABLE GLOBAL_TEMP.t (x INT)";
    assert!(refused(create, "lake.GLOBAL_TEMP"));
    assert!(!refused(create, "spark_catalog.global_temp"));
}

/// The name of a global temporary view the session has is asked about too.
#[test]
fn a_table_statement_on_a_global_view_asks_about_both() {
    let sql = "DROP TABLE global_temp.seen";
    assert!(refused(sql, "lake.global_temp.seen"));
    assert!(refused(sql, "spark_catalog.global_temp.seen"));
}

#[test]
fn a_namespace_statement_asks_about_the_namespace_it_acts_on() {
    for sql in [
        "DROP SCHEMA lake.GLOBAL_TEMP",
        "ALTER SCHEMA lake.GLOBAL_TEMP SET DBPROPERTIES ('k' = 'v')",
    ] {
        assert!(refused(sql, "lake.GLOBAL_TEMP"), "{sql}");
        assert!(!refused(sql, "spark_catalog.global_temp"), "{sql}");
    }
    let own = "DROP SCHEMA global_temp";
    assert!(refused(own, "spark_catalog.global_temp"));
    assert!(!refused(own, "lake.global_temp"));
}

/// These act on the session's view whatever catalog is current, so the declared catalog's table of that
/// name plays no part.
#[test]
fn a_view_statement_on_a_global_view_asks_about_the_view_only() {
    let alter = "ALTER VIEW global_temp.seen AS SELECT 2 AS x";
    assert!(refused(alter, "spark_catalog.global_temp.seen"));
    assert!(!refused(alter, "lake.global_temp.seen"));
    for sql in [
        "DROP VIEW global_temp.seen",
        "ALTER VIEW global_temp.seen RENAME TO global_temp.other",
        "ALTER TABLE global_temp.seen RENAME TO global_temp.other",
    ] {
        assert!(refused(sql, "spark_catalog.global_temp.seen"), "{sql}");
        let (s, policy) = session();
        policy.asked.lock().unwrap().clear();
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let asked = policy.asked.lock().unwrap().clone();
        assert!(!asked.iter().any(|n| n.starts_with("lake.")), "{asked:?}");
    }
}
