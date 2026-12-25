// SPDX-License-Identifier: Apache-2.0
//! The session catalog's table a procedure reads from (`CALL cat.system.add_files(…, 'ns.src')`,
//! `ProcedureContext::source`): what the procedure is told, which names are left to it, and that
//! the read privilege is asked before the lookup. The procedure here is a fake that answers with
//! the source it was given.
#![cfg(test)]

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{
    BoxFuture, NameForm, PolicyVersion, RowColumnPolicy, TableIdent, TableMeta,
};
use krishiv_plan::procedure::{
    Procedure, ProcedureContext, ProcedureParameter, ProcedureSource, ProcedureType, ProcedureValue,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup, ScanInputs,
};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Privilege,
    Securable, Session,
};

/// The sources the procedure was given, one per call that reached it.
type Seen = Arc<Mutex<Vec<Option<ProcedureSource>>>>;

/// `import(source)`: records the source the session resolved.
#[derive(Debug)]
struct Import(Seen);

const PARAMETERS: &[ProcedureParameter] = &[ProcedureParameter {
    name: "source",
    data_type: ProcedureType::String,
    required: true,
}];

impl Procedure for Import {
    fn name(&self) -> &str {
        "import"
    }

    fn parameters(&self) -> &[ProcedureParameter] {
        PARAMETERS
    }

    fn modifies_table(&self) -> bool {
        false
    }

    fn table(&self, _: &[ProcedureValue]) -> Option<String> {
        None
    }

    fn source_table(&self, args: &[ProcedureValue]) -> Option<String> {
        match args.first() {
            Some(ProcedureValue::String(s)) => Some(s.clone()),
            _ => None,
        }
    }

    fn call<'a>(
        &'a self,
        ctx: &'a ProcedureContext,
        _: Vec<ProcedureValue>,
    ) -> BoxFuture<'a, Result<arrow_array::RecordBatch, KrishivError>> {
        self.0.lock().unwrap().push(ctx.source.clone());
        Box::pin(std::future::ready(Ok(arrow_array::RecordBatch::new_empty(
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "n",
                arrow_schema::DataType::Int64,
                true,
            )])),
        ))))
    }
}

/// A catalog without tables whose every procedure is [`Import`].
#[derive(Debug)]
struct Lake(Seen);

impl CallerCatalog for Lake {
    fn load_table<'a>(
        &'a self,
        _: &'a CatalogCaller,
        _: &'a TableIdent,
        _: Option<TableVersion>,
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
        let import: Arc<dyn Procedure> = Arc::new(Import(Arc::clone(&self.0)));
        Box::pin(std::future::ready(Ok(Some(import))))
    }
}

#[derive(Debug)]
struct Factory(Seen);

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

/// Decides `SELECT` on the tables named in `.0` by `.1`; allows the rest.
#[derive(Debug)]
struct Reads(&'static [&'static str], AccessDecision);

impl AccessPolicy for Reads {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match securable {
            Securable::Table(t)
                if privilege == Privilege::Select && self.0.contains(&t.name.as_str()) =>
            {
                self.1.clone()
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A session with the declared catalogs `lake` and `other`, its warehouse in `dir`.
fn session(dir: &std::path::Path, policy: Arc<dyn AccessPolicy>) -> (Session, Seen) {
    let seen = Seen::default();
    let catalogs = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Factory(Arc::clone(&seen))))
        .setting("krishiv.catalog.lake.type", "memory")
        .setting("krishiv.catalog.other.type", "memory");
    let rt = EngineRuntime::builder().catalogs(catalogs).build().unwrap();
    let s = Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(policy)
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap();
    (s, seen)
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(drop)
}

/// What the procedure was told about `source`.
fn told(s: &Session, seen: &Seen, source: &str) -> Option<ProcedureSource> {
    run(s, &format!("CALL lake.system.import('{source}')")).unwrap();
    let mut seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "{source}");
    seen.pop().flatten()
}

#[test]
fn a_table_of_the_session_catalog_is_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("own");
    let (s, seen) = session(dir.path(), Arc::new(AllowAll));
    run(
        &s,
        &format!(
            "CREATE TABLE src (id INT) USING parquet LOCATION '{}'",
            at.display()
        ),
    )
    .unwrap();
    // As Spark: the name is one of the session catalog, whatever catalog the call runs in, and
    // case does not matter.
    for name in [
        "src",
        "default.src",
        "DEFAULT.Src",
        "spark_catalog.default.src",
        "`default`.`src`",
    ] {
        let source = told(&s, &seen, name).unwrap();
        assert_eq!(source.location, format!("file:{}", at.display()), "{name}");
        assert_eq!(source.provider.as_deref(), Some("parquet"), "{name}");
        assert!(source.partition_columns.is_empty() && source.partitions.is_empty());
    }
}

#[test]
fn a_partitioned_table_tells_its_tracked_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = dir.path().join("elsewhere");
    let (s, seen) = session(dir.path(), Arc::new(AllowAll));
    for sql in [
        "CREATE TABLE pt (id INT, p STRING) USING parquet PARTITIONED BY (p)".to_owned(),
        "INSERT INTO pt VALUES (1, 'x')".to_owned(),
        format!(
            "ALTER TABLE pt ADD PARTITION (p = 'y') LOCATION '{}'",
            elsewhere.display()
        ),
    ] {
        run(&s, &sql).unwrap();
    }
    let source = told(&s, &seen, "default.pt").unwrap();
    assert_eq!(source.partition_columns, ["p"]);
    let mut partitions = source.partitions;
    partitions.sort();
    let key = |v: &str| vec![("p".to_owned(), v.to_owned())];
    assert_eq!(
        partitions,
        [
            (key("x"), format!("{}/p=x", source.location)),
            (key("y"), format!("file:{}", elsewhere.display())),
        ]
    );
}

#[test]
fn a_view_has_no_provider_and_other_names_are_left_to_the_procedure() {
    let dir = tempfile::tempdir().unwrap();
    let (s, seen) = session(dir.path(), Arc::new(AllowAll));
    run(&s, "CREATE TABLE src (id INT) USING parquet").unwrap();
    run(&s, "CREATE VIEW v AS SELECT id FROM src").unwrap();
    assert_eq!(told(&s, &seen, "default.v").unwrap().provider, None);
    for name in [
        "default.missing",
        "nowhere.src",
        "parquet.`/data/src`",
        "ORC.`/data/src`",
        "lake.default.src",
        "other.default.src",
        "",
    ] {
        assert_eq!(told(&s, &seen, name), None, "{name}");
    }
}

/// The denial is the same for a table that exists and one that does not, and the procedure never
/// runs; a filtered or masked table is refused, as its files hold what the caller may not see.
#[test]
fn the_read_privilege_is_asked_before_the_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let deny = AccessDecision::Deny {
        reason: "private".to_owned(),
    };
    let (s, seen) = session(dir.path(), Arc::new(Reads(&["src", "missing"], deny)));
    run(&s, "CREATE TABLE src (id INT) USING parquet").unwrap();
    let refused = |name: &str| {
        let e = run(&s, &format!("CALL lake.system.import('default.{name}')")).unwrap_err();
        assert_eq!(e.sql_state(), Some("42501"), "{e}");
        assert!(!e.to_string().contains("private"), "{e}");
        e.to_string().replace(name, "T")
    };
    assert_eq!(refused("src"), refused("missing"));
    assert!(seen.lock().unwrap().is_empty());

    let dir = tempfile::tempdir().unwrap();
    let filtered = AccessDecision::AllowWith(RowColumnPolicy::default());
    let (s, seen) = session(dir.path(), Arc::new(Reads(&["src"], filtered)));
    run(&s, "CREATE TABLE src (id INT) USING parquet").unwrap();
    let e = run(&s, "CALL lake.system.import('default.src')").unwrap_err();
    assert!(
        e.to_string().contains("row filters and column masks"),
        "{e}"
    );
    assert!(seen.lock().unwrap().is_empty());
}

/// Denies `SELECT` on the paths under `/secret/`.
#[derive(Debug)]
struct SecretPaths;

impl AccessPolicy for SecretPaths {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = privilege == Privilege::Select
            && matches!(securable, Securable::Path(_))
            && securable.to_string().contains("/secret/");
        let decision = if denied {
            AccessDecision::Deny {
                reason: "private".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A folder source is read with the server's credentials: the right on its path is asked, in the
/// qualified form, before the procedure runs.
#[test]
fn a_path_source_needs_the_read_privilege_on_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let (s, seen) = session(dir.path(), Arc::new(SecretPaths));
    for name in [
        "parquet.`/secret/src`",
        "ORC.`file:///secret/src`",
        "avro.`/open/../secret/src`",
        "`parquet`.`s3://bucket/secret/src`",
    ] {
        let e = run(&s, &format!("CALL lake.system.import('{name}')")).unwrap_err();
        assert_eq!(e.sql_state(), Some("42501"), "{name}: {e}");
        assert!(!e.to_string().contains("private"), "{e}");
    }
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(told(&s, &seen, "parquet.`/open/src`"), None);
}
