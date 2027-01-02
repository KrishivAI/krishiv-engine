// SPDX-License-Identifier: Apache-2.0
//! Declared catalogs on a runtime (design P3-T067 §2.2-§2.4, §7; PR-58a): the registry and its
//! factories, startup refusals, per-tenant visibility, `system.catalogs` and the server-mode
//! refusal of runtime catalog keys, and `system.jobs` resolved into a declared catalog (E10). The factory here is a fake (the `iceberg-rest` one lives in
//! `krishiv-catalogs`, feature `session`).
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, NameForm, PolicyVersion, TableColumn, TableIdent, TableKind, TableMeta,
};
use krishiv_plan::{Canonical, TableRead, TableVersion};
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup, ServerIdentity,
};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, Privilege, Securable, Session};
use krishiv_types::DataType;

use crate::no_paths::ChangeOnCheck;

/// What a [`OneTable`] holds, shared with the test: its epoch, and whether `x` is a string.
#[derive(Debug, Default)]
struct Shape {
    epoch: AtomicU64,
    string: AtomicBool,
    /// The table has a snapshot: a current read carries its pin, a pinned read names it.
    snapshot: AtomicBool,
}

/// A catalog holding `db.t (x INT)` (`x STRING` once its [`Shape`] says so).
#[derive(Debug)]
struct OneTable(String, Arc<Shape>);

impl Catalog for OneTable {
    fn name(&self) -> &str {
        &self.0
    }

    fn epoch(&self) -> u64 {
        self.1.epoch.load(Ordering::SeqCst)
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let ty = if self.1.string.load(Ordering::SeqCst) {
            DataType::String
        } else {
            DataType::Integer
        };
        let pin = self.1.snapshot.load(Ordering::SeqCst).then(|| match read {
            TableRead::Pinned(pin) => (pin, Canonical::Snapshot(1)),
            _ => (TableVersion(1).into(), Canonical::Current),
        });
        Box::pin(async move {
            Ok(((id.namespace == ["db"] && id.name == "t")
                || (id.namespace == ["default"] && id.name == "bare")
                || (id.namespace == ["jobs"] && id.name == "runs")
                || (id.namespace == ["billing"] && id.name == "usage"))
                .then(|| TableMeta {
                    ident: id.clone(),
                    columns: vec![TableColumn::new("x", ty, true)],
                    pin: pin.as_ref().map(|(pin, _)| *pin),
                    canonical: pin.map_or(Canonical::Current, |(_, canonical)| canonical),
                    kind: TableKind::Table,
                    file_metadata: Default::default(),
                    column_comments: Default::default(),
                    identity: None,
                }))
        })
    }
}

/// Builds [`OneTable`] for `memory` declarations; the first `fail_first` builds fail; each
/// build takes `delay`.
#[derive(Debug, Default)]
struct Fake {
    builds: AtomicUsize,
    fail_first: usize,
    delay: std::time::Duration,
    shape: Arc<Shape>,
}

impl CatalogFactory for Fake {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let n = self.builds.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(self.delay);
        if n < self.fail_first {
            return Err(krishiv_common::error::KrishivCatalogFailure {
                catalog: decl.name.clone(),
                reason: "test".to_owned(),
                relation_name: "the catalog".to_owned(),
            }
            .into());
        }
        Ok(Arc::new(ServerIdentity(Arc::new(OneTable(
            decl.name.clone(),
            Arc::clone(&self.shape),
        )))))
    }
}

fn setup(mode: DeclMode, pairs: &[(&str, &str)], factory: Arc<Fake>) -> CatalogSetup {
    let mut s = CatalogSetup::new(mode).factory(factory);
    for (k, v) in pairs {
        s = s.setting(*k, *v);
    }
    s
}

fn runtime(mode: DeclMode, pairs: &[(&str, &str)]) -> Arc<EngineRuntime> {
    EngineRuntime::builder()
        .catalogs(setup(mode, pairs, Arc::default()))
        .build()
        .unwrap()
}

/// A session on `rt` for a principal of `tenant` with `role` (a server's per-caller session).
fn session_as(rt: &Arc<EngineRuntime>, tenant: Option<&str>, role: Role) -> Session {
    let base = Session::builder().runtime(Arc::clone(rt)).build().unwrap();
    let mut p = Principal::new("u", PrincipalKind::User);
    p.tenant = tenant.map(str::to_owned);
    base.new_session_as(
        p,
        Arc::new(RolePolicy::new(Some(role), Role::Admin, PolicyVersion(1))),
    )
}

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// One column of `batches` as text (strings, string views and booleans).
fn column(batches: &[arrow_array::RecordBatch], column: usize) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let c = b.column(column);
        if let Some(v) = c.as_string_view_opt() {
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        } else if let Some(v) = c.as_string_opt::<i32>() {
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        } else if let Some(v) = c.as_boolean_opt() {
            out.extend((0..v.len()).map(|i| v.value(i).to_string()));
        } else {
            let v = c.as_string::<i64>();
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        }
    }
    out
}

fn strings(s: &Session, sql: &str, index: usize) -> Vec<String> {
    column(&run(s, sql).unwrap(), index)
}

fn schema_of(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    block_on(async {
        let schema = s.sql(sql).await?.schema().await?;
        Ok(schema.fields().iter().map(|f| f.name().clone()).collect())
    })
}

const LAKE: [(&str, &str); 1] = [("krishiv.catalog.lake.type", "memory")];

#[test]
fn declared_catalog_resolves_through_its_factory() {
    let rt = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&rt, None, Role::Operator);
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    assert_eq!(schema_of(&s, "SELECT * FROM LAKE.db.t").unwrap(), ["x"]);
    assert_eq!(
        strings(&s, "SHOW CATALOGS", 0),
        ["lake", "spark_catalog", "system"]
    );
    // The Catalog API leaves out `system` (Spark has no such catalog); `SHOW CATALOGS` lists it.
    assert_eq!(s.catalog().list_catalogs(), ["lake", "spark_catalog"]);
    run(&s, "USE lake").unwrap();
    assert_eq!(strings(&s, "SELECT current_catalog()", 0), ["lake"]);
    assert_eq!(strings(&s, "SHOW CURRENT NAMESPACE", 0), ["lake"]);
}

/// A temporary view created while a declared catalog is current keeps reading that catalog by a
/// bare name, with calls in its text, after the session leaves the catalog.
#[test]
fn a_temporary_view_binds_the_declared_catalog_it_was_created_in() {
    let rt = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&rt, None, Role::Admin);
    // `USE lake` alone names no namespace (Spark 4.1 with Iceberg shows `''`): `bare` is
    // `lake.default.bare` under `USE lake.default`.
    run(&s, "USE lake.default").unwrap();
    run(
        &s,
        "CREATE TEMPORARY VIEW lv AS SELECT x, upper('a') AS u FROM bare",
    )
    .unwrap();
    run(&s, "USE spark_catalog").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM lv").unwrap(), ["x", "u"]);
}

/// Analysing a temporary view again loads the snapshot its scan was pinned to; the scan still
/// reads the table by the selector it was written with.
#[test]
fn a_temporary_view_over_a_table_with_a_snapshot_can_be_read() {
    let fake = Arc::<Fake>::default();
    fake.shape.snapshot.store(true, Ordering::SeqCst);
    let rt = EngineRuntime::builder()
        .catalogs(setup(DeclMode::Server, &LAKE, fake))
        .build()
        .unwrap();
    let s = session_as(&rt, None, Role::Admin);
    run(&s, "CREATE TEMPORARY VIEW lv AS SELECT x FROM lake.db.t").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM lv").unwrap(), ["x"]);
}

/// A two-part name in a temporary view's text is a namespace of the catalog the view was created
/// in (Spark's `expandIdentifier`), whatever catalog the reader uses.
#[test]
fn a_temporary_view_resolves_a_two_part_name_in_its_creation_catalog() {
    let rt = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&rt, None, Role::Admin);
    run(&s, "CREATE TABLE default.n (y INT) USING parquet").unwrap();
    run(&s, "INSERT INTO default.n VALUES (7)").unwrap();
    run(&s, "CREATE TEMPORARY VIEW here AS SELECT * FROM default.n").unwrap();
    run(&s, "USE lake").unwrap();
    run(&s, "CREATE TEMPORARY VIEW there AS SELECT * FROM db.t").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM here").unwrap(), ["y"]);
    assert_eq!(strings(&s, "SELECT CAST(y AS STRING) FROM here", 0), ["7"]);
    run(&s, "USE spark_catalog").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM there").unwrap(), ["x"]);
    assert_eq!(schema_of(&s, "SELECT * FROM here").unwrap(), ["y"]);
}

/// `` format.`path` `` with neither `/` nor `:` in a temporary view's text stays a file read when the
/// view's catalog has no such table (Spark's `ResolveSQLOnFile`), and the table wins when it has one.
#[test]
fn a_temporary_view_reads_a_relative_file_path_as_written() {
    let rt = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&rt, None, Role::Admin);
    // Cargo.toml of this crate, read from the test's working directory.
    run(
        &s,
        "CREATE TEMPORARY VIEW here AS SELECT * FROM text.`Cargo.toml`",
    )
    .unwrap();
    run(&s, "USE lake").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM here").unwrap(), ["value"]);
    run(
        &s,
        "CREATE TEMPORARY VIEW there AS SELECT * FROM text.`Cargo.toml`",
    )
    .unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM there").unwrap(), ["value"]);
    run(&s, "USE spark_catalog").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM there").unwrap(), ["value"]);
    // A table `parquet.t` of the creation's catalog is read before any path `t`.
    run(&s, "CREATE DATABASE parquet").unwrap();
    run(&s, "CREATE TABLE parquet.t (y INT) USING parquet").unwrap();
    run(
        &s,
        "CREATE TEMPORARY VIEW table_first AS SELECT * FROM parquet.t",
    )
    .unwrap();
    run(&s, "USE lake").unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM table_first").unwrap(), ["y"]);
    run(&s, "DROP TABLE spark_catalog.parquet.t").unwrap();
    let gone = schema_of(&s, "SELECT * FROM table_first").unwrap_err();
    // Spark 4.2.0: with the table gone the view's `parquet.t` is read as the path `t`.
    assert_eq!(gone.error_class().name(), "PATH_NOT_FOUND", "{gone}");
    assert!(!gone.to_string().contains('\u{1}'), "{gone}");
    // A table that is no path is named as the view wrote it, not under the creation's catalog.
    run(&s, "USE spark_catalog").unwrap();
    run(&s, "CREATE DATABASE d").unwrap();
    run(&s, "CREATE TABLE d.u (y INT) USING parquet").unwrap();
    run(&s, "CREATE TEMPORARY VIEW du AS SELECT * FROM d.u").unwrap();
    run(&s, "DROP TABLE d.u").unwrap();
    run(&s, "USE lake").unwrap();
    let gone = schema_of(&s, "SELECT * FROM du").unwrap_err().to_string();
    assert!(
        gone.contains("The table or view `d`.`u` cannot be found"),
        "{gone}"
    );
}

/// A declared catalog whose factory serves no procedures refuses `CALL` with Spark's class,
/// naming the catalog as Spark's `plugin.name` does (the declared path: the catalog is
/// built, so the call reached its `load_procedure`).
#[test]
fn a_declared_catalog_without_procedures_refuses_call() {
    let rt = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&rt, None, Role::Admin);
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    let e = run(&s, "CALL lake.system.expire_snapshots('db.t')").unwrap_err();
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::MissingCatalogAbilityProcedures
    );
    assert!(
        e.to_string()
            .contains("Catalog lake does not support procedures"),
        "{e}"
    );
}

#[test]
fn type_without_a_factory_fails_startup() {
    let e = EngineRuntime::builder()
        .catalogs(setup(
            DeclMode::Server,
            &[
                ("krishiv.catalog.h.type", "hive"),
                ("krishiv.catalog.h.uri", "thrift://metastore:9083"),
            ],
            Arc::default(),
        ))
        .build()
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    let text = e.to_string();
    assert!(text.contains("`hive`") && text.contains("`h`"), "{text}");
}

#[test]
fn unresolved_secret_reference_fails_startup() {
    let e = EngineRuntime::builder()
        .catalogs(setup(
            DeclMode::Server,
            &[
                ("krishiv.catalog.lake.type", "memory"),
                ("krishiv.catalog.lake.auth", "token"),
                (
                    "krishiv.catalog.lake.token",
                    "env:KRISHIV_TEST_SURELY_UNSET_CATALOG_TOKEN",
                ),
            ],
            Arc::default(),
        ))
        .build()
        .unwrap_err();
    assert!(e.to_string().contains("krishiv.catalog.lake.token"), "{e}");
}

#[test]
fn a_failed_build_is_not_kept() {
    let factory = Arc::new(Fake {
        fail_first: 1,
        ..Fake::default()
    });
    let rt = EngineRuntime::builder()
        .catalogs(setup(DeclMode::Embedded, &LAKE, Arc::clone(&factory)))
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    let e = schema_of(&s, "SELECT * FROM lake.db.t").unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_CATALOG_FAILURE");
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    assert_eq!(
        factory.builds.load(Ordering::SeqCst),
        2,
        "built once, then shared"
    );
}

/// A frame's analysis is reused only while every catalog it read is at the epoch it read: a
/// declared catalog's table that changed is analyzed again (CodeRabbit #836).
#[test]
fn a_frame_is_analyzed_again_when_a_declared_catalog_changes() {
    let factory = Arc::new(Fake::default());
    let rt = EngineRuntime::builder()
        .catalogs(setup(DeclMode::Embedded, &LAKE, Arc::clone(&factory)))
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    let df = block_on(s.sql("SELECT * FROM lake.db.t")).unwrap();
    let type_of = || {
        let schema = block_on(df.schema()).unwrap();
        schema.field(0).data_type().clone()
    };
    assert_eq!(type_of(), arrow_schema::DataType::Int32);
    factory.shape.string.store(true, Ordering::SeqCst);
    // Unchanged epoch: the analysis is reused.
    assert_eq!(type_of(), arrow_schema::DataType::Int32);
    factory.shape.epoch.fetch_add(1, Ordering::SeqCst);
    assert_eq!(type_of(), arrow_schema::DataType::Utf8View);
}

/// With a declared catalog current, the Catalog API refuses what it would answer from the
/// embedded catalog's namespaces and tables (the catalog resolves names only, PR-58a), never
/// labelling them with the declared catalog's name; `spark_catalog.<db>` stays the embedded one.
#[test]
fn the_catalog_api_never_lists_embedded_namespaces_as_a_declared_catalogs() {
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let s = Session::builder().runtime(rt).build().unwrap();
    run(&s, "CREATE TABLE default.e (a INT) USING parquet").unwrap();
    let c = s.catalog();
    block_on(c.set_current_catalog("lake")).unwrap();
    fn class<T: std::fmt::Debug>(r: Result<T, KrishivError>) -> String {
        r.unwrap_err().error_class().name().to_owned()
    }
    let unsupported = "KRISHIV_UNSUPPORTED_FEATURE";
    assert_eq!(class(block_on(c.list_databases(None))), unsupported);
    // Flight SQL's listing names `spark_catalog` itself, so it does not follow `USE lake`.
    let embedded: Vec<_> = block_on(c.list_embedded_databases())
        .unwrap()
        .into_iter()
        .map(|d| (d.catalog, d.name))
        .collect();
    assert_eq!(
        embedded,
        [("spark_catalog".to_owned(), "default".to_owned())]
    );
    assert_eq!(class(block_on(c.list_tables(None, None))), unsupported);
    // A name of several parts is the current declared catalog's too, as `USE NAMESPACE a.b` reads
    // it, and a declared catalog's name leads at every length.
    for name in ["a.b", "a.b.c", "lake.a.b"] {
        assert_eq!(class(block_on(c.get_database(name))), unsupported, "{name}");
        assert_eq!(
            class(block_on(c.list_functions_in(Some(name), None))),
            unsupported,
            "{name}"
        );
    }
    // `USE NAMESPACE a.b` names `lake`.`a`.`b`, which a catalog listing no namespaces takes.
    block_on(async { s.sql("USE NAMESPACE a.b").await?.collect().await }).unwrap();
    assert_eq!(c.current_database(), "a.b");
    for name in ["default", "lake.db"] {
        assert_eq!(class(block_on(c.get_database(name))), unsupported, "{name}");
        assert_eq!(
            class(block_on(c.database_exists(name))),
            unsupported,
            "{name}"
        );
        assert_eq!(
            class(block_on(c.list_tables(Some(name), None))),
            unsupported,
            "{name}"
        );
    }
    for name in ["e", "default.e", "lake.db.t"] {
        assert_eq!(class(block_on(c.get_table(name))), unsupported, "{name}");
        assert_eq!(class(block_on(c.table_exists(name))), unsupported, "{name}");
    }
    // A nested name under `spark_catalog` is the session catalog's refusal whatever the current
    // catalog is (Spark 4.2.0).
    for name in ["spark_catalog.a.b", "SPARK_CATALOG.a.b.c"] {
        for e in [
            class(block_on(c.list_tables(Some(name), None))),
            class(block_on(c.list_functions_in(Some(name), None))),
        ] {
            assert_eq!(
                e, "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG",
                "{name}"
            );
        }
    }
    assert!(block_on(c.list_tables(Some("spark_catalog.default"), None)).is_ok());
    assert!(block_on(c.list_functions_in(Some("spark_catalog.default"), Some("abs"))).is_ok());
    // Qualified with `spark_catalog`, the embedded namespace and table are its own.
    let d = block_on(c.get_database("spark_catalog.default")).unwrap();
    assert_eq!(d.catalog, "spark_catalog");
    assert!(block_on(c.database_exists("spark_catalog.default")).unwrap());
    let t = block_on(c.get_table("spark_catalog.default.e")).unwrap();
    assert_eq!(t.catalog.as_deref(), Some("spark_catalog"));
}

/// With a declared catalog current, the SQL namespace and table commands that would resolve in it
/// refuse rather than read or change the embedded catalog in its name, as the Catalog API does;
/// `spark_catalog.<db>` forms, `global_temp` and temporary views keep working.
#[test]
fn sql_namespace_commands_never_answer_for_a_declared_catalog() {
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let s = Session::builder().runtime(rt).build().unwrap();
    run(&s, "CREATE TABLE default.e (a INT) USING parquet").unwrap();
    run(&s, "CREATE NAMESPACE n0").unwrap();
    run(&s, "CREATE FUNCTION default.f() RETURNS INT RETURN 5").unwrap();
    run(&s, "CACHE TABLE default.e").unwrap();
    run(&s, "CREATE TEMPORARY VIEW tv AS SELECT 1 AS a").unwrap();
    run(&s, "USE lake").unwrap();
    let mut wrong = Vec::new();
    for sql in [
        "SHOW NAMESPACES",
        "SHOW DATABASES",
        "SHOW TABLES",
        "SHOW VIEWS",
        "SHOW TABLE EXTENDED LIKE 'e'",
        "SHOW TABLES IN default",
        "SHOW VIEWS IN default",
        "DESCRIBE NAMESPACE default",
        "CREATE NAMESPACE n1",
        "DROP NAMESPACE n0",
        "ALTER NAMESPACE default SET DBPROPERTIES ('k' = 'v')",
        "CREATE TABLE t2 (a INT) USING parquet",
        "CREATE TABLE default.t3 (a INT) USING parquet",
        "CREATE VIEW v1 AS SELECT 1 AS a",
        "DROP TABLE e",
        "DROP TABLE default.e",
        "SHOW COLUMNS IN e",
        "SHOW TBLPROPERTIES default.e",
        "SHOW CREATE TABLE default.e",
        "ALTER TABLE default.e ADD COLUMNS (b INT)",
        "CREATE FUNCTION f2() RETURNS INT RETURN 1",
        "DROP FUNCTION f",
        "DROP FUNCTION IF EXISTS f",
        "REFRESH TABLE e",
        "REFRESH TABLE default.e",
        "UNCACHE TABLE e",
        "UNCACHE TABLE default.e",
        "UNCACHE TABLE IF EXISTS e",
        "REFRESH TABLE a.b.t",
        "UNCACHE TABLE IF EXISTS a.b.t",
        "REFRESH FUNCTION a.b.f",
        "DESCRIBE FUNCTION a.b.f",
        "DROP FUNCTION a.b.f",
        "CREATE SCHEMA a.b",
        "SHOW COLUMNS IN e FROM default",
        "SHOW COLUMNS IN default.e FROM default",
        "SHOW COLUMNS IN t FROM lake.db",
        "CREATE SCHEMA lake.x",
    ] {
        match run(&s, sql) {
            Err(e)
                if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE"
                    && e.to_string().contains("`lake`") => {}
            Err(e) => wrong.push(format!("{sql}: {e}")),
            Ok(b) => wrong.push(format!(
                "{sql}: ok, {} rows",
                b.iter()
                    .map(arrow_array::RecordBatch::num_rows)
                    .sum::<usize>()
            )),
        }
    }
    // The Catalog API calls that run those statements.
    for (call, r) in [
        ("refresh_table", block_on(s.catalog().refresh_table("e"))),
        ("uncache_table", block_on(s.catalog().uncache_table("e"))),
    ] {
        match r {
            Err(e) if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE" => {}
            other => wrong.push(format!("{call}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // Qualified with `spark_catalog`, temporary views and `global_temp` keep working.
    assert_eq!(
        strings(&s, "SHOW TABLES IN spark_catalog.default", 1),
        ["e", "tv"]
    );
    let describe = run(&s, "DESCRIBE NAMESPACE spark_catalog.default").unwrap();
    assert_eq!(
        &column(&describe, 0)[..2],
        ["Catalog Name", "Namespace Name"]
    );
    assert_eq!(&column(&describe, 1)[..2], ["spark_catalog", "default"]);
    assert_eq!(strings(&s, "SHOW TABLES IN global_temp", 1), ["tv"]);
    // Review 58b2 F1: a catalog named in `SHOW NAMESPACES IN` wins over the current one.
    assert_eq!(
        strings(&s, "SHOW NAMESPACES IN spark_catalog", 0),
        ["default", "n0"]
    );
    assert_eq!(strings(&s, "SELECT CAST(a AS STRING) FROM tv", 0), ["1"]);
    assert!(run(&s, "DROP VIEW tv").unwrap().is_empty());
    assert!(run(&s, "SELECT * FROM tv").is_err());
    run(&s, "CREATE NAMESPACE spark_catalog.n2").unwrap();
    assert!(block_on(s.catalog().database_exists("spark_catalog.n2")).unwrap());
    run(&s, "DROP NAMESPACE spark_catalog.n2").unwrap();
    assert!(!block_on(s.catalog().database_exists("spark_catalog.n2")).unwrap());
    // Nothing was changed in the embedded catalog: its namespaces, table, function and cache.
    run(&s, "USE spark_catalog").unwrap();
    assert_eq!(strings(&s, "SHOW NAMESPACES", 0), ["default", "n0"]);
    assert_eq!(strings(&s, "SHOW TABLES", 1), ["e"]);
    assert_eq!(strings(&s, "SHOW COLUMNS IN e", 0), ["a"]);
    assert_eq!(strings(&s, "SELECT CAST(f() AS STRING)", 0), ["5"]);
    assert!(!block_on(s.catalog().function_exists("f2")).unwrap());
    assert!(block_on(s.catalog().is_cached("e")).unwrap());
}

/// SK3 E5: a command on a table named `cat.ns.t` of a declared catalog names that catalog; it is
/// not resolved as the namespace `cat.ns` of `spark_catalog` (`REQUIRES_SINGLE_PART_NAMESPACE`).
/// A query still reads the table, and a name nobody declared keeps Spark's error.
#[test]
fn a_command_on_a_declared_catalogs_table_names_the_catalog() {
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let s = Session::builder().runtime(rt).build().unwrap();
    run(&s, "CREATE TABLE default.e (x INT) USING parquet").unwrap();
    let mut wrong = Vec::new();
    for sql in [
        "INSERT INTO lake.db.t VALUES (1)",
        "INSERT INTO LAKE.db.t SELECT * FROM default.e",
        "INSERT OVERWRITE lake.db.t SELECT 1",
        "CREATE TABLE lake.db.t2 (a INT) USING parquet",
        "DROP TABLE lake.db.t",
        "ALTER TABLE lake.db.t ADD COLUMNS (b INT)",
        "ALTER TABLE lake.db.t RENAME TO lake.db.u",
        "ALTER TABLE lake.db.t RENAME COLUMN x TO y",
        "DESCRIBE TABLE lake.db.t",
        "SHOW TBLPROPERTIES lake.db.t",
    ] {
        match run(&s, sql) {
            Err(e)
                if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE"
                    && e.to_string().contains("`lake`") => {}
            other => wrong.push(format!("{sql}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let frame = block_on(s.sql("SELECT 1 AS x")).unwrap();
    let e = block_on(frame.write().insert_into("lake.db.t")).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    let e = run(&s, "INSERT INTO nocat.db.t VALUES (1)").unwrap_err();
    assert_eq!(e.error_class().name(), "REQUIRES_SINGLE_PART_NAMESPACE");
}

/// With a declared catalog current, a two-part name in a query resolves in that catalog, as in
/// Spark, never as the embedded catalog's view or function; a table the declared catalog has is
/// refused before it is read (the catalog resolves names only for now). `spark_catalog.` names, and
/// the tables and functions a stored view of `spark_catalog` reads, stay the embedded ones.
#[test]
fn queries_under_a_declared_catalog_never_read_embedded_views_or_functions() {
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let s = Session::builder().runtime(rt).build().unwrap();
    for sql in [
        "CREATE TABLE default.e (a INT) USING parquet",
        "INSERT INTO default.e VALUES (1)",
        "CREATE VIEW default.v AS SELECT 42 AS a",
        "CREATE FUNCTION default.f() RETURNS INT RETURN 5",
        "CREATE VIEW default.w AS SELECT default.f() + a AS b FROM default.e",
    ] {
        run(&s, sql).unwrap();
    }
    run(&s, "USE lake").unwrap();
    let error = |sql: &str| {
        let e = run(&s, sql).unwrap_err();
        (e.error_class().name().to_owned(), e.to_string())
    };
    let (class, text) = error("SELECT * FROM default.v");
    assert_eq!(class, "TABLE_OR_VIEW_NOT_FOUND", "{text}");
    assert!(text.contains("`default`.`v`"), "{text}");
    let (class, text) = error("SELECT default.f()");
    assert_eq!(class, "UNRESOLVED_ROUTINE", "{text}");
    assert!(text.contains("`default`.`f`"), "{text}");
    // A table `lake` has: its name resolves, its read is refused, never an internal error.
    for sql in ["SELECT * FROM db.t", "SELECT * FROM lake.db.t"] {
        let (class, text) = error(sql);
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{sql}: {text}");
        assert!(text.contains("`lake`"), "{sql}: {text}");
    }
    assert_eq!(schema_of(&s, "SELECT * FROM db.t").unwrap(), ["x"]);
    // This catalog's tables cannot be written (docs/guides/lakehouse-tables.md): an insert is refused naming the
    // catalog (SK3 E5), a row-level statement with Spark's refusal of a table without the capability, and nothing
    // of the embedded catalog changes.
    for (sql, expected) in [
        (
            "INSERT INTO lake.db.t VALUES (1)",
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
        (
            "INSERT OVERWRITE lake.db.t VALUES (1)",
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
        (
            "DELETE FROM lake.db.t WHERE x = 1",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
        (
            "UPDATE lake.db.t SET x = 2",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
        (
            "MERGE INTO lake.db.t USING default.e ON x = a WHEN MATCHED THEN DELETE",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
    ] {
        // `error` panics when the statement succeeds; the class says which refusal it is.
        let (class, text) = error(sql);
        assert_eq!(class, expected, "{sql}: {text}");
    }
    // The embedded catalog's objects by their full names.
    assert_eq!(
        strings(
            &s,
            "SELECT CAST(a AS STRING) FROM spark_catalog.default.v",
            0
        ),
        ["42"]
    );
    assert_eq!(
        strings(&s, "SELECT CAST(spark_catalog.default.f() AS STRING)", 0),
        ["5"]
    );
    assert_eq!(
        strings(
            &s,
            "SELECT CAST(b AS STRING) FROM spark_catalog.default.w",
            0
        ),
        ["6"]
    );
}

/// The error text with the catalog name replaced, so a hidden and an undeclared name compare.
fn error_as(s: &Session, sql: &str, name: &str) -> String {
    let e = run(s, sql).unwrap_err();
    format!("{}: {}", e.error_class().name(), e).replace(name, "<c>")
}

#[test]
fn catalog_hidden_from_other_tenant() {
    let rt = runtime(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "memory"),
            ("krishiv.catalog.lake.tenants", "acme"),
        ],
    );
    let acme = session_as(&rt, Some("acme"), Role::Admin);
    assert_eq!(schema_of(&acme, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    for (tenant, who) in [(Some("globex"), "other tenant"), (None, "no tenant")] {
        let s = session_as(&rt, tenant, Role::Admin);
        // Absent, not denied: the same answer as for a name nobody declared.
        for sql in ["SELECT * FROM {}.db.t", "USE {}", "DESCRIBE TABLE {}.db.t"] {
            assert_eq!(
                error_as(&s, &sql.replace("{}", "lake"), "lake"),
                error_as(&s, &sql.replace("{}", "nope"), "nope"),
                "{who}: {sql}"
            );
        }
        assert_eq!(strings(&s, "SHOW CATALOGS", 0), ["spark_catalog", "system"]);
        assert!(strings(&s, "SELECT name FROM system.catalogs", 0).is_empty());
        // The Catalog API answers as for an undeclared name too, whatever the case.
        let set_err = |name: &str| {
            let e = block_on(s.catalog().set_current_catalog(name)).unwrap_err();
            format!("{}: {}", e.error_class().name(), e).replace(name, "<c>")
        };
        for name in ["lake", "LAKE"] {
            assert_eq!(set_err(name), set_err("nope"), "{who}: {name}");
        }
        assert_eq!(s.catalog().list_catalogs(), ["spark_catalog"], "{who}");
    }
}

#[test]
fn system_catalogs_shows_no_secret_or_uri() {
    // A canary: the token is a reference to a variable every test environment has, so
    // its value is known here and must appear nowhere; the uri carries userinfo.
    let canary = std::env::var("PATH").unwrap();
    let pairs = [
        ("krishiv.catalog.lake.type", "memory"),
        ("krishiv.catalog.lake.auth", "token"),
        ("krishiv.catalog.lake.token", "env:PATH"),
        (
            "krishiv.catalog.lake.uri",
            "https://user:canary-pw@lake.example.com/api",
        ),
        ("krishiv.catalog.other.type", "memory"),
        ("krishiv.catalog.default", "lake"),
    ];
    let rt = runtime(DeclMode::Server, &pairs);
    let s = session_as(&rt, None, Role::Operator);
    let batches = run(&s, "SELECT * FROM system.catalogs ORDER BY name").unwrap();
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        names,
        ["name", "type", "auth", "storage", "delegation", "default"]
    );
    let rows: Vec<Vec<String>> = (0..6).map(|i| column(&batches, i)).collect();
    assert_eq!(rows[0], ["lake", "other"]);
    assert_eq!(rows[1], ["memory", "memory"]);
    assert_eq!(rows[2], ["token", "none"]);
    assert_eq!(rows[3], ["allowed-prefixes", "allowed-prefixes"]);
    assert_eq!(rows[5], ["true", "false"]);
    let shown = format!("{rows:?}");
    for leak in [canary.as_str(), "canary-pw", "user:", "lake.example.com"] {
        assert!(!shown.contains(leak), "{leak} in {shown}");
    }
    let debug = format!("{:?}", rt.catalogs());
    for leak in [canary.as_str(), "canary-pw"] {
        assert!(!debug.contains(leak), "{leak} in {debug}");
    }
    // `krishiv.catalog.default`: a new session starts in it.
    assert_eq!(strings(&s, "SELECT current_catalog()", 0), ["lake"]);
}

const KEYS: [&str; 4] = [
    "krishiv.catalog.lake.type",
    "krishiv.catalog.x.uri",
    "spark.sql.catalog.x",
    "spark.sql.catalog.lake.uri",
];

#[test]
fn session_set_catalog_refused_in_server_mode() {
    let rt = runtime(DeclMode::Server, &LAKE);
    for role in [Role::Viewer, Role::Operator, Role::Admin] {
        let s = session_as(&rt, None, role);
        for key in KEYS {
            for sql in [format!("SET {key} = memory"), format!("RESET {key}")] {
                let e = run(&s, &sql).unwrap_err();
                assert_eq!(
                    e.error_class().name(),
                    "CANNOT_MODIFY_STATIC_CONFIG",
                    "{role:?}: {sql}"
                );
            }
            let e = s.conf().set(key, "memory").unwrap_err();
            assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
            assert!(!s.conf().is_modifiable(key));
        }
        // A registered catalog setting is not a declaration: its own rules apply.
        assert!(s.conf().is_modifiable("spark.sql.ansi.enabled"));
    }
    // A session builder on a server runtime cannot declare one either (decision 7).
    for key in KEYS {
        let e = Session::builder()
            .runtime(Arc::clone(&rt))
            .config(key, "memory")
            .build()
            .unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "CANNOT_MODIFY_STATIC_CONFIG",
            "{key}"
        );
    }
    // The refusal survives a clone and a new session.
    let s = session_as(&rt, None, Role::Admin);
    for copy in [s.clone_session().unwrap(), s.new_session()] {
        assert!(copy.conf().set("spark.sql.catalog.x", "y").is_err());
    }
}

#[test]
fn embedded_set_catalog_unchanged() {
    let s = Session::new().unwrap();
    // Spark's form is kept as any unknown Spark key; Krishiv's is an unknown key, as before.
    s.conf()
        .set(
            "spark.sql.catalog.x",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .unwrap();
    assert!(s.conf().is_modifiable("spark.sql.catalog.x"));
    let e = s
        .conf()
        .set("krishiv.catalog.x.type", "memory")
        .unwrap_err();
    assert_ne!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
    // An embedded runtime with declarations still takes runtime keys from its sessions.
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let s = Session::builder()
        .runtime(rt)
        .config("spark.sql.catalog.y", "z")
        .build()
        .unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
}

/// Review 58a2 N2: two first uses at once both succeed with the same catalog; later uses build
/// nothing more.
#[test]
fn concurrent_first_uses_both_succeed() {
    let factory = Arc::new(Fake {
        delay: std::time::Duration::from_millis(200),
        ..Fake::default()
    });
    let rt = EngineRuntime::builder()
        .catalogs(setup(DeclMode::Embedded, &LAKE, Arc::clone(&factory)))
        .build()
        .unwrap();
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let rt = Arc::clone(&rt);
            std::thread::spawn(move || {
                let s = Session::builder().runtime(rt).build().unwrap();
                schema_of(&s, "SELECT * FROM lake.db.t").map_err(|e| e.to_string())
            })
        })
        .collect();
    for t in threads {
        assert_eq!(t.join().unwrap().unwrap(), ["x"]);
    }
    let built = factory.builds.load(Ordering::SeqCst);
    assert!((1..=2).contains(&built), "{built}");
    let s = Session::builder().runtime(rt).build().unwrap();
    assert_eq!(schema_of(&s, "SELECT * FROM lake.db.t").unwrap(), ["x"]);
    assert_eq!(
        factory.builds.load(Ordering::SeqCst),
        built,
        "the stored catalog is shared"
    );
}

/// Review 58a2 M3: a server runtime takes no declaration through its configuration either.
#[test]
fn server_runtime_refuses_declarations_in_its_configuration() {
    for key in KEYS {
        let e = EngineRuntime::builder()
            .config(key, "memory")
            .catalogs(setup(DeclMode::Server, &[], Arc::default()))
            .build()
            .unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "CANNOT_MODIFY_STATIC_CONFIG",
            "{key}"
        );
    }
    // Registered catalog settings stay configuration.
    EngineRuntime::builder()
        .config("krishiv.catalog.requestTimeout", "5s")
        .catalogs(setup(DeclMode::Server, &[], Arc::default()))
        .build()
        .unwrap();
}

/// The callers a [`Recording`] catalog saw: principal id, method, credential token.
type Calls = Arc<std::sync::Mutex<Vec<(Option<String>, Option<String>, Option<String>)>>>;

/// [`OneTable`] that records the caller of every load.
#[derive(Debug)]
struct Recording(Arc<dyn CallerCatalog>, Calls);

impl CallerCatalog for Recording {
    fn load_table<'a>(
        &'a self,
        caller: &'a krishiv_session::catalog_registry::CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        self.1.lock().unwrap().push((
            caller.identity.principal_id.clone(),
            caller.method.map(|m| m.as_str().to_owned()),
            caller
                .credential
                .as_ref()
                .map(|c| c.token().expose_secret().to_owned()),
        ));
        self.0.load_table(caller, id, read, form)
    }
}

#[derive(Debug, Default)]
struct RecordingFactory(Calls);

impl CatalogFactory for RecordingFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let inner = Arc::new(ServerIdentity(Arc::new(OneTable(
            decl.name.clone(),
            Arc::default(),
        ))));
        Ok(Arc::new(Recording(inner, Arc::clone(&self.0))))
    }
}

/// P3-T067 §3.2/§3.3: a delegated catalog gets each query's caller (identity key and the
/// session's latest user token, a fresher one replacing it); `system.catalogs` shows the mode.
#[test]
fn delegated_catalog_calls_carry_the_sessions_caller() {
    use krishiv_session::auth::{CredentialKind, ExchangeClaims, InboundCredential, Method};
    let factory = Arc::new(RecordingFactory::default());
    let calls = Arc::clone(&factory.0);
    let mut setup = CatalogSetup::new(DeclMode::Server).factory(factory);
    for (k, v) in [
        ("krishiv.catalog.lake.type", "memory"),
        ("krishiv.catalog.lake.auth", "delegated"),
        ("krishiv.catalog.lake.delegation", "forward"),
        ("krishiv.catalog.lake.audience", "lake"),
        ("krishiv.catalog.plain.type", "memory"),
    ] {
        setup = setup.setting(k, v);
    }
    let rt = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let s = session_as(&rt, None, Role::Operator);
    let rows = run(
        &s,
        "SELECT name, auth, delegation FROM system.catalogs ORDER BY name",
    )
    .unwrap();
    assert_eq!(column(&rows, 0), ["lake", "plain"]);
    assert_eq!(column(&rows, 1), ["delegated", "none"]);
    // `delegation` is null for a catalog that is not delegated.
    assert_eq!(rows[0].column(2).null_count(), 1);
    assert_eq!(column(&rows, 2)[0], "forward");

    let credential = |token: &str| {
        InboundCredential::new(
            CredentialKind::Oidc,
            krishiv_common::secret::SecretString::new(token),
            ExchangeClaims::with_audiences(vec!["lake".to_owned()]),
            std::time::SystemTime::now() + std::time::Duration::from_secs(60),
        )
    };
    // No RPC recorded yet (an embedded caller): no method, no token.
    schema_of(&s, "SELECT * FROM lake.db.t").unwrap();
    s.set_inbound_credential(Method::Oidc, Some(credential("first-jwt")));
    schema_of(&s, "SELECT * FROM lake.db.t").unwrap();
    s.set_inbound_credential(Method::Oidc, Some(credential("fresher-jwt")));
    schema_of(&s, "SELECT * FROM lake.db.t").unwrap();
    // A catalog of another mode gets the server identity, never the user's token.
    schema_of(&s, "SELECT * FROM plain.db.t").unwrap();
    let id = Principal::new("u", PrincipalKind::User).id();
    let seen = calls.lock().unwrap().clone();
    let lake: Vec<_> = seen.iter().filter(|c| c.0.is_some()).cloned().collect();
    assert_eq!(
        lake,
        [
            (Some(id.clone()), None, None),
            (
                Some(id.clone()),
                Some("oidc".to_owned()),
                Some("first-jwt".to_owned())
            ),
            (
                Some(id),
                Some("oidc".to_owned()),
                Some("fresher-jwt".to_owned())
            ),
        ]
    );
    assert!(
        seen.contains(&(None, None, None)),
        "the plain catalog's call is the server's: {seen:?}"
    );
    // The token never reaches the configuration or `system.catalogs`.
    let all = format!(
        "{:?} {:?}",
        run(&s, "SELECT * FROM system.catalogs").unwrap(),
        s.conf().entries()
    );
    assert!(!all.contains("fresher-jwt"), "{all}");
}

/// ADR 0077 §5, test 2 of the design: a check asks a catalog of the server's own identity as the server, and
/// a catalog that answers for the user nothing at all, whatever credential the session holds. The answer
/// then says that the user's identity is missing.
#[test]
fn a_statement_check_asks_a_delegated_catalog_nothing() {
    use krishiv_session::auth::{CredentialKind, ExchangeClaims, InboundCredential, Method};
    let factory = Arc::new(RecordingFactory::default());
    let calls = Arc::clone(&factory.0);
    let mut setup = CatalogSetup::new(DeclMode::Server).factory(factory);
    for (k, v) in [
        ("krishiv.catalog.lake.type", "memory"),
        ("krishiv.catalog.lake.auth", "delegated"),
        ("krishiv.catalog.lake.delegation", "forward"),
        ("krishiv.catalog.lake.audience", "lake"),
        ("krishiv.catalog.plain.type", "memory"),
    ] {
        setup = setup.setting(k, v);
    }
    let rt = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let s = session_as(&rt, None, Role::Operator);
    s.set_inbound_credential(
        Method::Oidc,
        Some(InboundCredential::new(
            CredentialKind::Oidc,
            krishiv_common::secret::SecretString::new("users-jwt"),
            ExchangeClaims::with_audiences(vec!["lake".to_owned()]),
            std::time::SystemTime::now() + std::time::Duration::from_secs(60),
        )),
    );
    let check = |sql: &str| {
        let request = krishiv_session::StatementCheck {
            sql: sql.to_owned(),
            catalog: "spark_catalog".to_owned(),
            namespace: "default".to_owned(),
            profile: None,
            settings: std::collections::BTreeMap::new(),
        };
        let service = Principal::new("statements", PrincipalKind::Service);
        block_on(s.check_statement(service, request, ())).unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    };
    let codes = |a: &krishiv_session::StatementCheckAnswer| -> Vec<&'static str> {
        a.incomplete.iter().map(|r| r.code()).collect()
    };

    let plain = check("SELECT * FROM plain.db.t");
    assert!(plain.complete(), "{:?}", codes(&plain));
    let seen = std::mem::take(&mut *calls.lock().unwrap());
    assert!(!seen.is_empty());
    assert!(
        seen.iter().all(|c| *c == (None, None, None)),
        "the server's identity only: {seen:?}"
    );

    // Test 4: what the check loaded is not kept for a user's read.
    schema_of(&s, "SELECT * FROM plain.db.t").unwrap();
    assert!(!std::mem::take(&mut *calls.lock().unwrap()).is_empty());

    for sql in [
        "SELECT * FROM lake.db.t",
        "SELECT * FROM plain.db.t JOIN lake.db.t USING (x)",
        "INSERT INTO lake.db.t SELECT * FROM plain.db.t",
    ] {
        let a = check(sql);
        assert!(codes(&a).contains(&"CATALOG_IDENTITY"), "{sql}: {a:?}");
        // Both catalogs record into one list; the one of the delegated catalog would carry the caller.
        let seen = std::mem::take(&mut *calls.lock().unwrap());
        assert!(
            seen.iter().all(|c| *c == (None, None, None)),
            "{sql}: {seen:?}"
        );
    }
}

/// Review 58b1-r1 m6: a statement uses the token of the request that started it
/// (`QueryOptions::inbound_credential`), not the session's latest; nit 10: a plain act-as session
/// is named as such in the refusal, not by the service's method.
#[test]
fn a_statement_uses_its_own_requests_token() {
    use krishiv_session::QueryOptions;
    use krishiv_session::auth::{CredentialKind, ExchangeClaims, InboundCredential, Method};
    use krishiv_session::catalog_registry::{CatalogCaller, IdentityKey};
    let factory = Arc::new(RecordingFactory::default());
    let calls = Arc::clone(&factory.0);
    let mut setup = CatalogSetup::new(DeclMode::Server).factory(factory);
    for (k, v) in [
        ("krishiv.catalog.lake.type", "memory"),
        ("krishiv.catalog.lake.auth", "delegated"),
        ("krishiv.catalog.lake.delegation", "forward"),
        ("krishiv.catalog.lake.audience", "lake"),
    ] {
        setup = setup.setting(k, v);
    }
    let rt = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let s = session_as(&rt, None, Role::Operator);
    let credential = |token: &str| {
        InboundCredential::new(
            CredentialKind::Oidc,
            krishiv_common::secret::SecretString::new(token),
            ExchangeClaims::with_audiences(vec!["lake".to_owned()]),
            std::time::SystemTime::now() + std::time::Duration::from_secs(60),
        )
    };
    // Another request of the session stored a wider token meanwhile.
    s.set_inbound_credential(Method::Oidc, Some(credential("wide-jwt")));
    let options =
        QueryOptions::new().inbound_credential(Method::Oidc, Some(credential("narrow-jwt")));
    block_on(async {
        s.sql_with("SELECT * FROM lake.db.t", options)
            .await?
            .schema()
            .await
    })
    .unwrap();
    schema_of(&s, "SELECT * FROM lake.db.t").unwrap();
    let tokens: Vec<_> = calls.lock().unwrap().iter().map(|c| c.2.clone()).collect();
    assert_eq!(
        tokens,
        [Some("narrow-jwt".to_owned()), Some("wide-jwt".to_owned())]
    );

    let mut end_user = Principal::new("alice", PrincipalKind::User);
    end_user.delegated_by = Some("portal".to_owned());
    let caller = CatalogCaller::new(IdentityKey::of("lake", &end_user), Some(Method::Oidc), None);
    assert!(
        caller.authenticated_with().contains("act-as"),
        "{}",
        caller.authenticated_with()
    );
}

/// A runtime with `lake` declared and named by `krishiv.system.catalog` (E10).
fn records_runtime(tenants: &[(&str, &str)]) -> Arc<EngineRuntime> {
    let pairs: Vec<_> = LAKE.iter().chain(tenants).copied().collect();
    EngineRuntime::builder()
        .config("krishiv.system.catalog", "LAKE")
        .catalogs(setup(DeclMode::Server, &pairs, Arc::default()))
        .build()
        .unwrap()
}

#[test]
fn a_three_part_jobs_name_under_system_reads_the_named_catalog() {
    let rt = records_runtime(&[]);
    let s = session_as(&rt, None, Role::Operator);
    for name in ["system.jobs.runs", "SYSTEM.jobs.runs"] {
        let sql = format!("SELECT * FROM {name}");
        assert_eq!(schema_of(&s, &sql).unwrap(), ["x"], "{name}");
    }
    assert_eq!(strings(&s, "SHOW SCHEMAS IN system", 0), ["jobs"]);
    assert!(strings(&s, "SHOW SCHEMAS IN system LIKE 'x*'", 0).is_empty());
    // Only `jobs`: the rest of the named catalog stays out of `system`.
    assert_eq!(
        run(&s, "SELECT * FROM system.billing.usage")
            .expect_err("system.billing.usage")
            .error_class()
            .name(),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        run(&s, "SELECT * FROM system.jobs.none")
            .expect_err("system.jobs.none")
            .error_class()
            .name(),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    // Two-part names stay this compute's own.
    assert!(
        schema_of(&s, "SELECT * FROM system.memory")
            .unwrap()
            .starts_with(&["worker_id", "path", "parent", "kind", "query_id"].map(String::from))
    );
}

#[test]
fn system_jobs_is_read_only() {
    let rt = records_runtime(&[]);
    let s = session_as(&rt, None, Role::Admin);
    for sql in [
        "INSERT INTO system.jobs.runs VALUES (1)",
        "DELETE FROM system.jobs.runs",
        "UPDATE system.jobs.runs SET x = 1",
        "DROP TABLE system.jobs.runs",
        "CREATE TABLE system.jobs.more (x INT) USING parquet",
    ] {
        let e = run(&s, sql).expect_err(sql);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_RESERVED_NAME",
            "{sql}: {e}"
        );
    }
}

#[test]
fn system_jobs_is_absent_without_the_setting_or_the_catalog_s_visibility() {
    let plain = runtime(DeclMode::Server, &LAKE);
    let s = session_as(&plain, None, Role::Operator);
    assert_eq!(
        run(&s, "SELECT * FROM system.jobs.runs")
            .expect_err("system.jobs.runs")
            .error_class()
            .name(),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(
        run(&s, "SHOW SCHEMAS IN system")
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );

    let rt = records_runtime(&[("krishiv.catalog.lake.tenants", "acme")]);
    let hidden = session_as(&rt, Some("other"), Role::Operator);
    assert_eq!(
        run(&hidden, "SELECT * FROM system.jobs.runs")
            .expect_err("system.jobs.runs")
            .error_class()
            .name(),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(strings(&hidden, "SHOW SCHEMAS IN system", 0).is_empty());
    let seen = session_as(&rt, Some("acme"), Role::Operator);
    assert_eq!(
        schema_of(&seen, "SELECT * FROM system.jobs.runs").unwrap(),
        ["x"]
    );
}

/// In a no-paths session only the session catalog's `global_temp` is the shared registry: the same
/// name in a declared catalog is that catalog's own.
#[test]
fn a_declared_catalogs_global_temp_is_not_the_shared_one() {
    const MODE: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";
    let rt = runtime(DeclMode::Embedded, &LAKE);
    let base = Session::builder().runtime(rt).build().unwrap();
    run(&base, "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 'x' AS a").unwrap();
    let s = base.new_no_paths_session_with_profile(base.spark_profile());
    for (sql, shared) in [
        ("DROP VIEW lake.global_temp.v", false),
        ("DROP TABLE lake.global_temp.t", false),
        ("CREATE SCHEMA lake.global_temp", false),
        ("DROP VIEW global_temp.v", true),
        ("DROP VIEW spark_catalog.global_temp.v", true),
    ] {
        // The fake catalog writes nothing, so each fails; only the shared one by the mode.
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(e.error_class().name() == MODE, shared, "{sql}: {e}");
    }
    // With the declared catalog current, a two-part name is what the statement would change: the
    // view statements take the shared views first, the table statements the catalog's own schema.
    run(&s, "USE lake").unwrap();
    for (sql, shared) in [
        ("DROP TABLE global_temp.t", false),
        ("DROP TABLE IF EXISTS Global_Temp.t", false),
        ("TRUNCATE TABLE global_temp.t", false),
        ("INSERT INTO global_temp.t VALUES (1)", false),
        ("CREATE TABLE global_temp.t (a INT)", false),
        ("CREATE VIEW global_temp.w AS SELECT 1 AS a", false),
        ("ALTER TABLE global_temp.t ADD COLUMNS (b INT)", false),
        ("ALTER TABLE global_temp.t RENAME TO global_temp.u", false),
        ("ALTER VIEW db.v RENAME TO global_temp.w", false),
        ("BEGIN DROP TABLE global_temp.t; END", false),
        ("EXECUTE IMMEDIATE 'DROP TABLE global_temp.t'", false),
        ("DROP VIEW global_temp.v", true),
        ("ALTER VIEW global_temp.v AS SELECT 2 AS a", true),
        ("ALTER TABLE global_temp.v RENAME TO w", true),
        ("DROP TABLE spark_catalog.global_temp.v", true),
        ("BEGIN DROP VIEW global_temp.v; END", true),
    ] {
        match run(&s, sql) {
            Ok(_) => assert!(!shared, "{sql}: ran"),
            Err(e) => assert_eq!(e.error_class().name() == MODE, shared, "{sql}: {e}"),
        }
    }
    assert_eq!(strings(&base, "SELECT a FROM global_temp.v", 0), ["x"]);
}

/// Whether `global_temp.v` is the shared view or the declared catalog's table can change between the
/// check and the run: the run asks again for what it finds.
#[test]
fn a_shared_view_that_comes_or_goes_after_the_check_is_checked_again() {
    const CREATE: &str = "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 'x' AS a";
    const RENAME: &str = "ALTER TABLE global_temp.v RENAME TO w";
    let session = |policy: &Arc<ChangeOnCheck>| {
        let base = Session::builder()
            .runtime(runtime(DeclMode::Embedded, &LAKE))
            .access_policy(Arc::<ChangeOnCheck>::clone(policy))
            .build()
            .unwrap();
        run(&base, "USE lake").unwrap();
        base
    };

    // It comes: a no-paths session does not rename it.
    let policy = ChangeOnCheck::new(Privilege::Create, CREATE, |_| false);
    let base = session(&policy);
    let s = base.new_no_paths_session_with_profile(base.spark_profile());
    run(&s, "USE lake").unwrap();
    policy.session.set(base.clone()).unwrap();
    let e = run(&s, RENAME).unwrap_err();
    assert!(policy.changed());
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_SESSION_MODE_NOT_ALLOWED",
        "{e}"
    );
    assert_eq!(strings(&base, "SELECT a FROM global_temp.v", 0), ["x"]);

    // It goes: the table of the declared catalog is not the caller's to rename.
    let policy = ChangeOnCheck::new(
        Privilege::Drop,
        "DROP VIEW global_temp.v",
        |s| matches!(s, Securable::Table(t) if t.catalog == "lake"),
    );
    let base = session(&policy);
    run(&base, CREATE).unwrap();
    policy.session.set(base.clone()).unwrap();
    let e = run(&base, RENAME).unwrap_err();
    assert!(policy.changed());
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
}

/// A declared catalog called `global_temp` does not change what a two-part `global_temp.v` is.
#[test]
fn a_catalog_called_global_temp_does_not_hide_the_shared_views() {
    let rt = runtime(
        DeclMode::Embedded,
        &[("krishiv.catalog.global_temp.type", "memory")],
    );
    let base = Session::builder().runtime(rt).build().unwrap();
    run(&base, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 'x' AS a").unwrap();
    let s = base.new_no_paths_session_with_profile(base.spark_profile());
    for sql in [
        "DROP VIEW global_temp.g",
        "ALTER VIEW global_temp.g AS SELECT 'y' AS a",
    ] {
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_SESSION_MODE_NOT_ALLOWED",
            "{sql}: {e}"
        );
    }
    assert_eq!(strings(&base, "SELECT a FROM global_temp.g", 0), ["x"]);
}
