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

/// `register(table, file)`: creates `table` from `file`. A `file` that starts with `to:` names instead the folders the
/// new table and its files go to, separated by commas.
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

fn folders(args: &[ProcedureValue]) -> Vec<String> {
    let text = text(args, 1).unwrap_or_default();
    let list = text.strip_prefix("to:").map(|l| l.split(','));
    list.into_iter().flatten().map(str::to_owned).collect()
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
        text(args, 1).filter(|t| !t.starts_with("to:"))
    }

    fn new_location(&self, args: &[ProcedureValue]) -> Option<String> {
        folders(args).first().cloned()
    }

    fn new_write_locations(&self, args: &[ProcedureValue]) -> Vec<String> {
        folders(args).into_iter().skip(1).collect()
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

#[derive(Debug)]
struct Factory(Calls);

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _: &CatalogDecl,
        _: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(Lake(Arc::clone(&self.0))))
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
    let calls = Calls::default();
    let log = Arc::default();
    let catalogs = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Factory(Arc::clone(&calls))))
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

/// Each folder the new table writes to needs `CREATE`, not only its location.
#[test]
fn every_folder_of_a_new_table_is_asked_for_create() {
    let s = setup(&["/secret/"]);
    for folders in ["'to:/secret/t'", "'to:/open/t,/open/d,/open/../secret/m'"] {
        let e = s.register(folders).unwrap_err();
        assert_eq!(e.sql_state(), Some("42501"), "{folders}: {e}");
    }
    assert_eq!(s.calls.load(Ordering::SeqCst), 0);

    let s = setup(&[]);
    s.register("'to:/open/t,/open/d'").unwrap();
    let log = s.log.lock().unwrap().clone();
    for folder in ["file:/open/t", "file:/open/d"] {
        assert!(
            log.iter()
                .any(|(p, on)| *p == Privilege::Create && on.contains(folder)),
            "{log:?}"
        );
    }
}

#[test]
fn an_argument_that_names_no_file_is_left_to_the_procedure() {
    let s = setup(&[]);
    s.register("''").unwrap();
    s.register("NULL").unwrap();
    assert!(s.paths().is_empty(), "{:?}", s.paths());
    assert_eq!(s.calls.load(Ordering::SeqCst), 2);
}
