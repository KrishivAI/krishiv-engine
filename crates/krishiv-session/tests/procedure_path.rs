// SPDX-License-Identifier: Apache-2.0
//! The file a procedure's arguments name (`CALL cat.system.register_table('t', '<file>')`,
//! `Procedure::read_path`): the read privilege on its path is asked, in the qualified form, after
//! the privilege on the table and before the procedure runs. The procedure here is a fake that
//! counts its calls.
#![cfg(test)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{BoxFuture, NameForm, PolicyVersion, TableIdent, TableMeta};
use krishiv_plan::procedure::{
    Procedure, ProcedureContext, ProcedureParameter, ProcedureType, ProcedureValue,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup, ScanInputs,
};
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, PrincipalKind, Privilege, Securable,
    Session,
};

/// How often the procedure ran.
type Calls = Arc<AtomicUsize>;

/// `register(table, file)`: creates `table` from `file`.
#[derive(Debug)]
struct Register(Calls);

const PARAMETERS: &[ProcedureParameter] = &[
    ProcedureParameter {
        name: "table",
        data_type: ProcedureType::String,
        required: true,
    },
    ProcedureParameter {
        name: "file",
        data_type: ProcedureType::String,
        required: true,
    },
];

fn text(args: &[ProcedureValue], i: usize) -> Option<String> {
    match args.get(i) {
        Some(ProcedureValue::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

impl Procedure for Register {
    fn name(&self) -> &str {
        "register"
    }

    fn parameters(&self) -> &[ProcedureParameter] {
        PARAMETERS
    }

    fn modifies_table(&self) -> bool {
        false
    }

    fn creates_table(&self) -> bool {
        true
    }

    fn read_path(&self, args: &[ProcedureValue]) -> Option<String> {
        text(args, 1)
    }

    fn table(&self, args: &[ProcedureValue]) -> Option<String> {
        text(args, 0)
    }

    fn call<'a>(
        &'a self,
        _: &'a ProcedureContext,
        _: Vec<ProcedureValue>,
    ) -> BoxFuture<'a, Result<arrow_array::RecordBatch, KrishivError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(arrow_array::RecordBatch::new_empty(
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "n",
                arrow_schema::DataType::Int64,
                true,
            )])),
        ))))
    }
}

/// A catalog without tables whose every procedure is [`Register`].
#[derive(Debug)]
struct Lake(Calls);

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

    fn load_procedure<'a>(
        &'a self,
        _: &'a CatalogCaller,
        _: ScanInputs,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn Procedure>>, KrishivError>> {
        let register: Arc<dyn Procedure> = Arc::new(Register(Arc::clone(&self.0)));
        Box::pin(std::future::ready(Ok(Some(register))))
    }
}

/// Builds [`Lake`]; `folds` is what it says of its names.
#[derive(Debug)]
struct Factory {
    calls: Calls,
    folds: bool,
}

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn folds_names(&self, _: &CatalogDecl) -> bool {
        self.folds
    }

    fn build(
        &self,
        _: &CatalogDecl,
        _: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(Lake(Arc::clone(&self.calls))))
    }
}

/// Denies the securables whose text holds one of `denied`, and records the namespaces and paths
/// it was asked about.
#[derive(Debug)]
struct Asked {
    denied: &'static [&'static str],
    log: Arc<Mutex<Vec<(Privilege, String)>>>,
}

impl AccessPolicy for Asked {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if matches!(securable, Securable::Namespace(_) | Securable::Path(_)) {
            let shown = securable.to_string();
            let denied = self.denied.iter().any(|d| shown.contains(d));
            self.log.lock().unwrap().push((privilege, shown));
            if denied {
                AccessDecision::Deny {
                    reason: "private".to_owned(),
                }
            } else {
                AccessDecision::Allow
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

struct Setup {
    session: Session,
    calls: Calls,
    log: Arc<Mutex<Vec<(Privilege, String)>>>,
}

fn setup(denied: &'static [&'static str]) -> Setup {
    setup_over(denied, false)
}

/// [`setup`] over a catalog that folds names in every session, or does not.
fn setup_over(denied: &'static [&'static str], folds: bool) -> Setup {
    let calls = Calls::default();
    let log = Arc::default();
    let catalogs = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Factory {
            calls: Arc::clone(&calls),
            folds,
        }))
        .setting("krishiv.catalog.lake.type", "memory");
    let rt = EngineRuntime::builder().catalogs(catalogs).build().unwrap();
    let session = Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(Asked {
            denied,
            log: Arc::clone(&log),
        }))
        .build()
        .unwrap();
    Setup {
        session,
        calls,
        log,
    }
}

impl Setup {
    fn register(&self, file: &str) -> Result<(), KrishivError> {
        let sql = format!("CALL lake.system.register('db.t', {file})");
        block_on(async { self.session.sql(&sql).await?.collect().await }).map(drop)
    }

    /// The paths `SELECT` was asked on.
    fn paths(&self) -> Vec<String> {
        let log = self.log.lock().unwrap();
        log.iter()
            .filter(|(p, s)| *p == Privilege::Select && s.contains(":/"))
            .map(|(_, s)| s.clone())
            .collect()
    }
}

#[test]
fn a_denied_path_refuses_the_call_before_the_procedure_runs() {
    let s = setup(&["/secret/"]);
    for file in [
        "'/secret/v1.metadata.json'",
        "'file:///secret/v1.metadata.json'",
        "'/open/../secret/v1.metadata.json'",
        "'s3://bucket/secret/v1.metadata.json'",
    ] {
        let e = s.register(file).unwrap_err();
        assert_eq!(e.sql_state(), Some("42501"), "{file}: {e}");
        assert!(!e.to_string().contains("private"), "{e}");
    }
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);
    s.register("'/open/v1.metadata.json'").unwrap();
    assert_eq!(s.calls.load(Ordering::SeqCst), 1);
}

/// The namespace is asked first, so a caller who may not create there learns nothing of the path.
#[test]
fn the_path_is_asked_after_the_namespace_and_in_the_qualified_form() {
    let s = setup(&[]);
    s.register("'/open/./v1.metadata.json'").unwrap();
    // `Create` on the namespace asks `Select` on it first: a filtered reader changes nothing.
    let log = s.log.lock().unwrap().clone();
    let asked: Vec<Privilege> = log.iter().map(|(p, _)| *p).collect();
    assert_eq!(
        asked,
        [Privilege::Select, Privilege::Create, Privilege::Select],
        "{log:?}"
    );
    assert!(
        log[..2].iter().all(|(_, on)| on == "namespace `lake`.`db`"),
        "{log:?}"
    );
    assert!(log[2].1.contains("file:/open/v1.metadata.json"), "{log:?}");

    let s = setup(&["lake"]);
    let e = s.register("'/open/v1.metadata.json'").unwrap_err();
    assert_eq!(e.sql_state(), Some("42501"), "{e}");
    let log = s.log.lock().unwrap().clone();
    assert!(!log.is_empty());
    assert!(
        log.iter().all(|(_, on)| on == "namespace `lake`.`db`"),
        "{log:?}"
    );
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn an_argument_that_names_no_file_is_left_to_the_procedure() {
    let s = setup(&[]);
    s.register("''").unwrap();
    s.register("NULL").unwrap();
    assert!(s.paths().is_empty(), "{:?}", s.paths());
    assert_eq!(s.calls.load(Ordering::SeqCst), 2);
}

/// The privileges are asked under the catalog's declared name, for the namespace as written, and then
/// folded when the session or the catalog folds names.
#[test]
fn a_call_asks_under_the_declared_catalog_name() {
    for (sql, case_sensitive, folds, namespaces) in [
        (
            "CALL LAKE.system.register('db.t', '/open/v1.metadata.json')",
            "false",
            false,
            &["db"][..],
        ),
        (
            "CALL lake.system.register('LAKE.db.t', '/open/v1.metadata.json')",
            "false",
            false,
            &["db"],
        ),
        (
            "CALL Lake.system.register('DB.T', '/open/v1.metadata.json')",
            "false",
            false,
            &["DB", "db"],
        ),
        (
            "CALL Lake.system.register('DB.T', '/open/v1.metadata.json')",
            "true",
            false,
            &["DB"],
        ),
        (
            "CALL Lake.system.register('DB.T', '/open/v1.metadata.json')",
            "true",
            true,
            &["DB", "db"],
        ),
    ] {
        let s = setup_over(&[], folds);
        let conf = s.session.conf();
        conf.set("spark.sql.caseSensitive", case_sensitive).unwrap();
        block_on(async { s.session.sql(sql).await?.collect().await }).unwrap();
        let log = s.log.lock().unwrap().clone();
        let created: Vec<String> = log
            .iter()
            .filter(|(p, _)| *p == Privilege::Create)
            .map(|(_, on)| on.clone())
            .collect();
        let expected: Vec<String> = namespaces
            .iter()
            .map(|n| format!("namespace `lake`.`{n}`"))
            .collect();
        assert_eq!(
            created, expected,
            "{sql}, {case_sensitive}, {folds}: {log:?}"
        );
    }
}
