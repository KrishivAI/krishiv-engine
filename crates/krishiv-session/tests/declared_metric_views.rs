// SPDX-License-Identifier: Apache-2.0
//! `CREATE [OR REPLACE] VIEW ... WITH METRICS`, `DROP VIEW`, `DROP TABLE` and `ALTER VIEW` on a
//! declared catalog that keeps metric views. The errors are those of Spark 4.3.0's v2 commands
//! (krishiv-internal `research/2026-12-22-mv-v2-spark`).
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogViews, CatalogWrite, CreateMetricViewOutcome,
    CreateMetricViewRequest, CreateMode, ExistingKind, LoadedMetricView, MetricFieldKind, NameForm,
    NamespaceChange, NamespaceInfo, PolicyVersion, RowColumnPolicy, TableChange, TableColumn,
    TableIdent, TableInfo, TableKind, TableMeta,
};
use krishiv_plan::{Canonical, TableRead, TableVersion};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup, ServerIdentity,
};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Privilege,
    Securable, Session, SessionBuilder,
};
use krishiv_types::DataType;

/// A catalog with the table `db.t` that keeps metric views when `views` is set.
#[derive(Debug, Default)]
struct Views {
    views: bool,
    /// Answer an existing name without its kind, as a catalog that hides it does.
    hide_kind: bool,
    /// Say a view exists without showing it.
    withhold: AtomicBool,
    /// Answer a load without the sources the creation recorded.
    forget_sources: AtomicBool,
    kept: Mutex<BTreeMap<String, CreateMetricViewRequest>>,
    creates: Mutex<Vec<CreateMetricViewRequest>>,
    /// The names the catalog was asked for as a metric view.
    loads: Mutex<Vec<String>>,
}

impl Catalog for Views {
    fn name(&self) -> &str {
        "mem"
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        _version: TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok((id.name == "t").then(|| TableMeta {
                ident: id.clone(),
                columns: vec![TableColumn::new("x", DataType::Integer, true)],
                pin: None,
                canonical: Canonical::Current,
                kind: TableKind::Table,
                file_metadata: Default::default(),
                restrictions: None,
                column_comments: Default::default(),
            }))
        })
    }

    fn as_write(&self) -> Option<&dyn CatalogWrite> {
        Some(self)
    }

    fn as_views(&self) -> Option<&dyn CatalogViews> {
        self.views.then_some(self as &dyn CatalogViews)
    }
}

/// Only `drop_table` is called.
impl CatalogWrite for Views {
    fn create_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!()
    }

    fn alter_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _changes: &'a [NamespaceChange],
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!()
    }

    fn drop_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!()
    }

    fn create_table<'a>(
        &'a self,
        _info: TableInfo,
        _mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        unreachable!()
    }

    fn alter_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _expected: TableVersion,
        _changes: &'a [TableChange],
    ) -> BoxFuture<'a, Result<TableMeta, KrishivError>> {
        unreachable!()
    }

    fn drop_table<'a>(
        &'a self,
        id: &'a TableIdent,
        _purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move { Ok(id.name == "t") })
    }

    fn rename_table<'a>(
        &'a self,
        _from: &'a TableIdent,
        _to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!()
    }
}

impl CatalogViews for Views {
    fn create_metric_view<'a>(
        &'a self,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>> {
        Box::pin(async move {
            self.creates.lock().unwrap().push(request.clone());
            let mut kept = self.kept.lock().unwrap();
            let table = request.ident.name == "t";
            if table || (kept.contains_key(&request.ident.name) && !request.or_replace) {
                let kind = if table {
                    ExistingKind::Table
                } else {
                    ExistingKind::MetricView
                };
                return Ok(CreateMetricViewOutcome::Exists(
                    (!self.hide_kind).then_some(kind),
                ));
            }
            kept.insert(request.ident.name.clone(), request.clone());
            Ok(CreateMetricViewOutcome::Done)
        })
    }

    fn load_metric_view<'a>(
        &'a self,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>> {
        Box::pin(async move {
            self.loads.lock().unwrap().push(id.name.clone());
            let kept = self.kept.lock().unwrap();
            // As the platform does, the catalog matches names without regard to case.
            let found = kept
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&id.name));
            Ok(found.map(|(_, r)| {
                let mut content = r.content.clone();
                if self.forget_sources.load(Ordering::Relaxed) {
                    content.sources.clear();
                }
                LoadedMetricView {
                    ident: id.clone(),
                    version: "1".to_owned(),
                    content: (!self.withhold.load(Ordering::Relaxed)).then_some(content),
                }
            }))
        })
    }

    fn drop_metric_view<'a>(
        &'a self,
        id: &'a TableIdent,
        statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        assert!(!statement_id.is_empty());
        Box::pin(async move { Ok(self.kept.lock().unwrap().remove(&id.name).is_some()) })
    }
}

#[derive(Debug)]
struct Factory(Arc<Views>);

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let catalog: Arc<dyn Catalog> = Arc::clone(&self.0) as Arc<dyn Catalog>;
        Ok(Arc::new(ServerIdentity(catalog)))
    }
}

fn session_over(views: Views) -> (Session, Arc<Views>) {
    session_with(views, Session::builder())
}

fn runtime(views: &Arc<Views>) -> Arc<EngineRuntime> {
    EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(Factory(Arc::clone(views))))
                .setting("krishiv.catalog.mem.type", "memory"),
        )
        .build()
        .unwrap()
}

fn session_with(views: Views, builder: SessionBuilder) -> (Session, Arc<Views>) {
    let views = Arc::new(views);
    let s = builder.runtime(runtime(&views)).build().unwrap();
    ok(&s, "CREATE TABLE src(k INT, v INT) USING parquet");
    (s, views)
}

fn session() -> (Session, Arc<Views>) {
    session_over(Views {
        views: true,
        ..Views::default()
    })
}

fn ok(s: &Session, sql: &str) {
    if let Err(e) = block_on(s.sql(sql)) {
        panic!("{sql}: {e}");
    }
}

/// The error of `sql`, checked for its class and a part of its message.
fn fails(s: &Session, sql: &str, class: ErrorClass, part: &str) {
    match block_on(s.sql(sql)) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => {
            assert_eq!(e.error_class(), class, "{sql}: {e}");
            assert!(e.to_string().contains(part), "{sql}: {e}");
        }
    }
}

fn mv(head: &str, measure: &str) -> String {
    mv_from(head, "spark_catalog.default.src", measure)
}

fn mv_from(head: &str, source: &str, measure: &str) -> String {
    format!(
        "{head} WITH METRICS LANGUAGE YAML AS $$\nversion: 0.1\nsource: {source}\ndimensions:\n  \
         - name: k\n    expr: k\nmeasures:\n  - name: total\n    expr: {measure}\n$$"
    )
}

#[test]
fn create_sends_the_analyzed_view() {
    let (s, views) = session();
    ok(&s, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    let creates = views.creates.lock().unwrap();
    let [r] = creates.as_slice() else {
        panic!("{creates:?}")
    };
    assert_eq!(r.ident.catalog, "mem");
    assert_eq!(r.ident.namespace, ["db"]);
    assert_eq!(r.ident.name, "mv");
    assert!(!r.or_replace && !r.if_not_exists && !r.statement_id.is_empty());
    let c = &r.content;
    assert!(c.yaml.contains("source: spark_catalog.default.src"));
    let fields: Vec<_> = c
        .fields
        .iter()
        .map(|f| {
            (
                f.name.as_str(),
                f.kind,
                f.expr.as_str(),
                f.data_type.clone(),
            )
        })
        .collect();
    assert_eq!(
        fields,
        [
            ("k", MetricFieldKind::Dimension, "k", DataType::Integer),
            ("total", MetricFieldKind::Measure, "sum(v)", DataType::Long),
        ]
    );
    let sources: Vec<_> = c.sources.iter().map(TableIdent::parts).collect();
    assert_eq!(sources, [["spark_catalog", "default", "src"]]);
    assert_eq!(c.resolved_in.catalog, "spark_catalog");
    assert_eq!(c.resolved_in.namespace, ["default"]);
    assert!(
        c.options
            .contains(&("spark.sql.ansi.enabled".to_owned(), "true".to_owned()))
    );
}

#[test]
fn a_taken_name_follows_the_v2_rules() {
    let (s, views) = session();
    ok(&s, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    for name in ["mv", "t"] {
        fails(
            &s,
            &mv(&format!("CREATE VIEW mem.db.{name}"), "sum(v)"),
            ErrorClass::TableOrViewAlreadyExists,
            &format!("`mem`.`db`.`{name}`"),
        );
        ok(
            &s,
            &mv(
                &format!("CREATE VIEW IF NOT EXISTS mem.db.{name}"),
                "max(v)",
            ),
        );
    }
    let measure = |views: &Views| {
        views.kept.lock().unwrap()["mv"].content.fields[1]
            .expr
            .clone()
    };
    assert_eq!(measure(&views), "sum(v)");
    ok(&s, &mv("CREATE OR REPLACE VIEW mem.db.mv", "max(v)"));
    assert_eq!(measure(&views), "max(v)");
    fails(
        &s,
        &mv("CREATE OR REPLACE VIEW mem.db.t", "sum(v)"),
        ErrorClass::ExpectViewNotTableNoAlternative,
        "CREATE OR REPLACE VIEW",
    );
    fails(
        &s,
        &mv("CREATE OR REPLACE VIEW IF NOT EXISTS mem.db.mv", "sum(v)"),
        ErrorClass::CreateViewWithIfNotExistsAndReplace,
        "mem.db.mv",
    );
}

#[test]
fn a_hidden_kind_is_only_taken() {
    let (s, _) = session_over(Views {
        views: true,
        hide_kind: true,
        ..Views::default()
    });
    fails(
        &s,
        &mv("CREATE OR REPLACE VIEW mem.db.t", "sum(v)"),
        ErrorClass::TableOrViewAlreadyExists,
        "`mem`.`db`.`t`",
    );
}

#[test]
fn a_view_that_does_not_analyze_sends_nothing() {
    let (s, views) = session();
    fails(
        &s,
        &mv_from(
            "CREATE VIEW mem.db.mv",
            "spark_catalog.default.nosuch",
            "sum(v)",
        ),
        ErrorClass::TableOrViewNotFound,
        "nosuch",
    );
    fails(
        &s,
        &mv("CREATE OR REPLACE VIEW mem.db.mv", "nosuch(v)"),
        ErrorClass::UnresolvedRoutine,
        "nosuch",
    );
    assert!(views.creates.lock().unwrap().is_empty());
}

#[test]
fn drop_view_and_drop_table_name_the_kind() {
    let (s, views) = session();
    ok(&s, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    for sql in ["DROP TABLE mem.db.mv", "DROP TABLE IF EXISTS mem.db.mv"] {
        fails(
            &s,
            sql,
            ErrorClass::WrongCommandForObjectType,
            "The operation DROP TABLE requires a TABLE. But mem.db.mv is a VIEW. Use DROP VIEW instead.",
        );
    }
    ok(&s, "DROP VIEW mem.db.mv");
    assert!(views.kept.lock().unwrap().is_empty());
    fails(
        &s,
        "DROP VIEW mem.db.mv",
        ErrorClass::ViewNotFound,
        "The view db.mv cannot be found",
    );
    ok(&s, "DROP VIEW IF EXISTS mem.db.mv");
    // This catalog has no write half: a name that is no metric view gets the refusal every DROP TABLE gets there.
    fails(
        &s,
        "DROP TABLE IF EXISTS mem.db.mv",
        ErrorClass::KrishivUnsupportedFeature,
        "it has no `option.write`",
    );
    fails(
        &s,
        "DROP VIEW mem.db.t",
        ErrorClass::WrongCommandForObjectType,
        "The operation DROP VIEW requires a VIEW. But mem.db.t is a TABLE. Use DROP TABLE instead.",
    );
}

#[test]
fn a_bare_name_uses_the_current_declared_catalog() {
    let (s, views) = session();
    ok(&s, "USE mem.db");
    ok(&s, &mv("CREATE VIEW mv", "sum(v)"));
    assert_eq!(
        views.creates.lock().unwrap()[0].content.resolved_in.catalog,
        "mem"
    );
    ok(&s, "DROP VIEW mv");
    assert!(views.kept.lock().unwrap().is_empty());
    // A temporary view of that name is dropped first, and the catalog is not asked.
    ok(&s, &mv("CREATE VIEW mv", "sum(v)"));
    ok(&s, "CREATE TEMPORARY VIEW mv AS SELECT 1 AS a");
    ok(&s, "DROP VIEW mv");
    assert_eq!(views.kept.lock().unwrap().len(), 1);
}

#[test]
fn alter_view_is_refused() {
    let (s, _) = session();
    ok(&s, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    fails(
        &s,
        "ALTER VIEW mem.db.mv AS SELECT 1 AS a",
        ErrorClass::KrishivMetricViewAlterAs,
        "`mem`.`db`.`mv` is a metric view",
    );
}

#[test]
fn a_catalog_without_views_says_so() {
    let (s, _) = session_over(Views::default());
    for sql in [
        mv("CREATE VIEW mem.db.mv", "sum(v)"),
        "DROP VIEW mem.db.mv".to_owned(),
    ] {
        fails(&s, &sql, ErrorClass::MissingCatalogAbilityViews, "mem");
    }
}

/// A session whose `src` holds rows, with the metric view `mem.db.mv` (`total` is `sum(v)`).
fn reader(policy: Option<Arc<dyn AccessPolicy>>) -> (Session, Arc<Views>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut builder =
        Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap());
    if let Some(policy) = policy {
        builder = builder
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(policy);
    }
    let views = Views {
        views: true,
        ..Views::default()
    };
    let (s, views) = session_with(views, builder);
    ok(&s, "INSERT INTO src VALUES (1, 10), (1, 20), (2, 5)");
    ok(&s, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    views.loads.lock().unwrap().clear();
    (s, views, dir)
}

const READ: &str = "SELECT k, MEASURE(total) AS total FROM mem.db.mv GROUP BY k";

/// The rows of `sql`, an `INT` and a `BIGINT` column, sorted.
fn rows(s: &Session, sql: &str) -> Vec<(i32, i64)> {
    let df = block_on(s.sql(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let batches = block_on(df.collect()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for b in batches {
        let k = b.column(0).as_primitive::<Int32Type>();
        let total = b.column(1).as_primitive::<Int64Type>();
        assert_eq!(k.null_count() + total.null_count(), 0, "{sql}");
        out.extend(
            k.values()
                .iter()
                .copied()
                .zip(total.values().iter().copied()),
        );
    }
    out.sort_unstable();
    out
}

/// The error of analyzing or running `sql`.
fn read_error(s: &Session, sql: &str) -> KrishivError {
    let run = async { s.sql(sql).await?.collect().await };
    match block_on(run) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => e,
    }
}

#[test]
fn a_read_computes_the_measures() {
    let (s, views, _dir) = reader(None);
    assert_eq!(rows(&s, READ), [(1, 30), (2, 5)]);
    // Asked once per query, however often the query names it.
    views.loads.lock().unwrap().clear();
    let twice = format!("SELECT a.k, b.total FROM ({READ}) a JOIN ({READ}) b ON a.k = b.k");
    assert_eq!(rows(&s, &twice), [(1, 30), (2, 5)]);
    assert_eq!(*views.loads.lock().unwrap(), ["mv"]);
    // A bare name of the current declared catalog, in another case.
    ok(&s, "USE mem.db");
    assert_eq!(
        rows(&s, "SELECT k, MEASURE(total) AS t FROM mv GROUP BY k"),
        [(1, 30), (2, 5)]
    );
}

#[test]
fn a_column_list_names_the_columns_of_the_view() {
    let (s, views, _dir) = reader(None);
    ok(&s, &mv("CREATE VIEW mem.db.named (key, amount)", "sum(v)"));
    let names: Vec<_> = {
        let creates = views.creates.lock().unwrap();
        let fields = &creates.last().unwrap().content.fields;
        fields
            .iter()
            .map(|f| (f.name.clone(), f.expr.clone()))
            .collect()
    };
    let named = |name: &str, expr: &str| (name.to_owned(), expr.to_owned());
    assert_eq!(names, [named("key", "k"), named("amount", "sum(v)")]);
    assert_eq!(
        rows(
            &s,
            "SELECT key, MEASURE(amount) AS a FROM mem.db.named GROUP BY key"
        ),
        [(1, 30), (2, 5)]
    );
    let e = read_error(&s, "SELECT k FROM mem.db.named GROUP BY k");
    assert_eq!(
        e.error_class(),
        ErrorClass::UnresolvedColumnWithSuggestion,
        "{e}"
    );
}

#[test]
fn a_read_of_a_table_loads_no_view() {
    let (s, views, _dir) = reader(None);
    let df = block_on(s.sql("SELECT x FROM mem.db.t")).unwrap();
    block_on(df.schema()).unwrap();
    assert!(views.loads.lock().unwrap().is_empty());
}

#[test]
fn one_query_loads_a_view_once_whatever_the_case_of_its_name() {
    let (s, views, _dir) = reader(None);
    views.loads.lock().unwrap().clear();
    let sql = format!(
        "{READ} UNION ALL {}",
        READ.replace("mem.db.mv", "mem.db.MV")
    );
    assert_eq!(rows(&s, &sql), [(1, 30), (1, 30), (2, 5), (2, 5)]);
    assert_eq!(views.loads.lock().unwrap().len(), 1);
}

#[test]
fn the_next_read_sees_a_replaced_view() {
    let (s, _, _dir) = reader(None);
    assert_eq!(rows(&s, READ), [(1, 30), (2, 5)]);
    // The catalog's epoch does not move, as when another engine replaces the view.
    ok(&s, &mv("CREATE OR REPLACE VIEW mem.db.mv", "max(v) + 0L"));
    assert_eq!(rows(&s, READ), [(1, 20), (2, 5)]);
    ok(&s, "DROP VIEW mem.db.mv");
    assert_eq!(
        read_error(&s, READ).error_class(),
        ErrorClass::TableOrViewNotFound
    );
}

#[test]
fn views_over_a_view_are_inlined() {
    let (s, views, _dir) = reader(None);
    ok(
        &s,
        &mv_from(
            "CREATE VIEW mem.db.outer_mv",
            "SELECT k, MEASURE(total) AS v FROM mem.db.mv GROUP BY k",
            "sum(v)",
        ),
    );
    views.loads.lock().unwrap().clear();
    let outer = "SELECT k, MEASURE(total) AS t FROM mem.db.outer_mv GROUP BY k";
    assert_eq!(rows(&s, outer), [(1, 30), (2, 5)]);
    assert_eq!(*views.loads.lock().unwrap(), ["outer_mv", "mv"]);
    // A view of the session catalog over it.
    ok(
        &s,
        &format!("CREATE VIEW spark_catalog.default.w AS {READ}"),
    );
    assert_eq!(
        rows(&s, "SELECT k, total FROM spark_catalog.default.w"),
        [(1, 30), (2, 5)]
    );
    ok(&s, &format!("CREATE TEMPORARY VIEW tw AS {READ}"));
    assert_eq!(rows(&s, "SELECT k, total FROM tw"), [(1, 30), (2, 5)]);
}

#[test]
fn a_view_that_reads_itself_ends_in_an_error() {
    let (s, _, _dir) = reader(None);
    ok(
        &s,
        &mv_from(
            "CREATE OR REPLACE VIEW mem.db.mv",
            "SELECT k, MEASURE(total) AS v FROM mem.db.mv GROUP BY k",
            "sum(v)",
        ),
    );
    let e = read_error(&s, READ);
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
    assert!(e.to_string().contains("reads itself"), "{e}");
}

/// ADR 0008, Update 2026-12-23: the source is the one the view was created over.
#[test]
fn the_source_resolves_where_the_view_was_created() {
    let (s, _, _dir) = reader(None);
    ok(&s, &mv_from("CREATE VIEW mem.db.bare", "src", "sum(v)"));
    let read = "SELECT k, MEASURE(total) AS t FROM mem.db.bare GROUP BY k";
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
    ok(&s, "CREATE DATABASE other");
    ok(&s, "USE other");
    ok(&s, "CREATE TABLE src(k INT, v INT) USING parquet");
    ok(&s, "INSERT INTO src VALUES (7, 7)");
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
    ok(&s, "CREATE TEMPORARY VIEW src AS SELECT 9 AS k, 9 AS v");
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
    ok(&s, "USE mem.db");
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
}

/// The functions of a source are those of the place the view was created in, as its tables are.
#[test]
fn the_functions_of_a_source_resolve_where_the_view_was_created() {
    let (s, _, _dir) = reader(None);
    let table = "RETURNS TABLE(k INT, v INT) RETURN SELECT 1,";
    ok(&s, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1");
    ok(&s, &format!("CREATE FUNCTION tf(x INT) {table} x"));
    let sources = [
        (
            "bare",
            "SELECT k, f(v) AS v FROM src",
            vec![(1, 32), (2, 6)],
        ),
        (
            "qualified",
            "SELECT k, default.f(v) AS v FROM src",
            vec![(1, 32), (2, 6)],
        ),
        ("bare_table", "SELECT k, v FROM tf(3)", vec![(1, 3)]),
        (
            "qualified_table",
            "SELECT k, v FROM default.tf(3)",
            vec![(1, 3)],
        ),
    ];
    for (name, source, _) in &sources {
        ok(
            &s,
            &mv_from(&format!("CREATE VIEW mem.db.{name}"), source, "sum(v)"),
        );
    }
    let check = |reader: &str| {
        for (name, _, expected) in &sources {
            let read = format!("SELECT k, MEASURE(total) AS t FROM mem.db.{name} GROUP BY k");
            assert_eq!(rows(&s, &read), *expected, "{name}, {reader}");
        }
    };
    check("where it was created");
    ok(&s, "CREATE DATABASE other");
    ok(&s, "USE other");
    ok(&s, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x * 100");
    ok(&s, &format!("CREATE FUNCTION tf(x INT) {table} x * 100"));
    check("in a schema with functions of the same names");
    ok(&s, "USE mem.db");
    check("in the declared catalog");
    ok(&s, "USE spark_catalog.other");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x * 1000",
    );
    ok(
        &s,
        &format!("CREATE TEMPORARY FUNCTION tf(x INT) {table} x * 1000"),
    );
    check("with temporary functions of the same names");
}

/// A temporary function can be in a source, as in Spark, but no reader's function is taken for it.
#[test]
fn a_temporary_function_in_a_source_is_refused_at_read() {
    let (s, _, _dir) = reader(None);
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION g(x INT) RETURNS INT RETURN x + 1",
    );
    let source = "SELECT k, g(v) AS v FROM src";
    ok(&s, &mv_from("CREATE VIEW mem.db.temp", source, "sum(v)"));
    let e = read_error(
        &s,
        "SELECT k, MEASURE(total) AS t FROM mem.db.temp GROUP BY k",
    );
    assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine, "{e}");
}

/// Nor is one named with its schema, whoever reads the view.
#[test]
fn a_session_name_in_a_source_is_refused_at_read() {
    let (s, _, _dir) = reader(None);
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION g(x INT) RETURNS INT RETURN x + 1",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tg(x INT) RETURNS TABLE(k INT, v INT) RETURN SELECT 1, x",
    );
    let scalar = ErrorClass::UnresolvedRoutine;
    let table = ErrorClass::UnresolvableTableValuedFunction;
    let sources = [
        ("one", "SELECT k, session.g(v) AS v FROM src", scalar),
        ("two", "SELECT k, system.session.g(v) AS v FROM src", scalar),
        ("upper", "SELECT k, SESSION.g(v) AS v FROM src", scalar),
        (
            "nested",
            "SELECT k, v FROM src WHERE v > (SELECT max(session.g(1)) FROM src)",
            scalar,
        ),
        ("table_one", "SELECT k, v FROM session.tg(3)", table),
        ("table_two", "SELECT k, v FROM system.session.tg(3)", table),
    ];
    for (name, source, class) in sources {
        ok(
            &s,
            &mv_from(&format!("CREATE VIEW mem.db.{name}"), source, "sum(v)"),
        );
        let read = format!("SELECT k, MEASURE(total) AS t FROM mem.db.{name} GROUP BY k");
        let e = read_error(&s, &read);
        assert_eq!(e.error_class(), class, "{name}: {e}");
    }
}

/// A session variable is refused earlier: the view is not created.
#[test]
fn a_session_variable_in_a_source_is_refused_at_create() {
    let (s, _, _dir) = reader(None);
    ok(&s, "DECLARE VARIABLE lim INT DEFAULT 10");
    let source = "SELECT k, v FROM src WHERE v > lim";
    let sql = mv_from("CREATE VIEW mem.db.variable", source, "sum(v)");
    fails(&s, &sql, ErrorClass::InvalidTempObjReference, "`lim`");
}

/// The body of a SQL function does not find a declared catalog's metric view (a known difference).
#[test]
fn a_function_body_does_not_read_a_declared_view() {
    let (s, _, _dir) = reader(None);
    ok(
        &s,
        &mv_from("CREATE VIEW mem.db.plain", "SELECT k, v FROM src", "sum(v)"),
    );
    let e = read_error(
        &s,
        "CREATE TEMPORARY FUNCTION total_of() RETURNS BIGINT RETURN SELECT sum(t) FROM \
         (SELECT k, MEASURE(total) AS t FROM mem.db.plain GROUP BY k)",
    );
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

/// Each read calls the function as it is then: replaced, or gone.
#[test]
fn a_changed_function_of_a_source_is_the_one_the_next_read_calls() {
    let (s, _, _dir) = reader(None);
    ok(&s, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1");
    let source = "SELECT k, f(v) AS v FROM src";
    ok(&s, &mv_from("CREATE VIEW mem.db.calls", source, "sum(v)"));
    let read = "SELECT k, MEASURE(total) AS t FROM mem.db.calls GROUP BY k";
    assert_eq!(rows(&s, read), [(1, 32), (2, 6)]);
    ok(
        &s,
        "CREATE OR REPLACE FUNCTION f(x INT) RETURNS INT RETURN x * 2",
    );
    assert_eq!(rows(&s, read), [(1, 60), (2, 10)]);
    ok(&s, "DROP FUNCTION f");
    let e = read_error(&s, read);
    assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine, "{e}");
}

/// `schema.f()` in a stored session view is the session catalog's, whatever catalog reads the view.
#[test]
fn the_qualified_functions_of_a_session_view_stay_in_its_catalog() {
    let (s, _, _dir) = reader(None);
    ok(&s, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1");
    ok(
        &s,
        "CREATE FUNCTION tf(x INT) RETURNS TABLE(k INT, v BIGINT) RETURN SELECT 1, CAST(x AS BIGINT)",
    );
    ok(
        &s,
        "CREATE VIEW calls AS SELECT k, CAST(default.f(3) AS BIGINT) + v AS v FROM default.tf(3)",
    );
    let read = "SELECT k, v FROM spark_catalog.default.calls";
    assert_eq!(rows(&s, read), [(1, 7)]);
    ok(&s, "USE mem.db");
    assert_eq!(rows(&s, read), [(1, 7)]);
}

/// The full names of the sources the last creation sent.
fn recorded_sources(views: &Views) -> Vec<String> {
    let creates = views.creates.lock().unwrap();
    let sources = &creates.last().unwrap().content.sources;
    sources.iter().map(|t| t.parts().join(".")).collect()
}

/// A bare name found in a later schema of the SQL path is recorded there, not where it was missed,
/// and so is the table of a `WITH` definition that nothing reads.
#[test]
fn a_source_found_later_on_the_path_is_the_one_recorded() {
    let (s, views, _dir) = reader(None);
    ok(&s, "CREATE DATABASE first");
    ok(&s, "CREATE TABLE unused(k INT) USING parquet");
    ok(&s, "SET spark.sql.path.enabled = true");
    ok(
        &s,
        "SET PATH = system.builtin, spark_catalog.first, spark_catalog.default",
    );
    let source = "WITH w AS (SELECT k FROM UNUSED) SELECT k, v FROM SRC";
    ok(&s, &mv_from("CREATE VIEW mem.db.later", source, "sum(v)"));
    let mut recorded = recorded_sources(&views);
    recorded.sort();
    assert_eq!(
        recorded,
        ["spark_catalog.default.src", "spark_catalog.default.unused"]
    );
    let read = "SELECT k, MEASURE(total) AS t FROM mem.db.later GROUP BY k";
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
    // A table made later in the schema that was searched first does not take over.
    ok(&s, "CREATE TABLE first.src(k INT, v INT) USING parquet");
    assert_eq!(rows(&s, read), [(1, 30), (2, 5)]);
}

/// A path without a slash looks like a table's name, but the source reads the files.
#[test]
fn a_source_can_read_a_relative_path_without_a_slash() {
    let (s, views, _dir) = reader(None);
    let files = tempfile::Builder::new()
        .prefix("mv_source_")
        .tempdir_in(".")
        .unwrap();
    let path = files.path().canonicalize().unwrap();
    ok(
        &s,
        &format!(
            "CREATE TABLE ext(k INT, v INT) USING parquet LOCATION '{}'",
            path.display()
        ),
    );
    ok(&s, "INSERT INTO ext VALUES (4, 40), (4, 2)");
    let name = path.file_name().unwrap().to_str().unwrap();
    let source = format!("SELECT k, v FROM parquet.`{name}`");
    ok(&s, &mv_from("CREATE VIEW mem.db.files", &source, "sum(v)"));
    assert_eq!(recorded_sources(&views), [""; 0]);
    let read = "SELECT k, MEASURE(total) AS t FROM mem.db.files GROUP BY k";
    assert_eq!(rows(&s, read), [(4, 42)]);
    ok(&s, "USE mem.db");
    assert_eq!(rows(&s, read), [(4, 42)]);
}

/// Without the recorded sources a bare name is looked up where the creation looked first, and never
/// answered by a table of the same name elsewhere.
#[test]
fn a_source_the_catalog_forgot_resolves_on_the_captured_path() {
    let (s, views, _dir) = reader(None);
    ok(&s, "CREATE DATABASE first");
    ok(&s, "CREATE TABLE first.src(k INT, v INT) USING parquet");
    ok(&s, "INSERT INTO first.src VALUES (7, 7)");
    ok(&s, "SET spark.sql.path.enabled = true");
    ok(
        &s,
        "SET PATH = system.builtin, spark_catalog.first, spark_catalog.default",
    );
    ok(&s, &mv_from("CREATE VIEW mem.db.bare", "src", "sum(v)"));
    ok(&s, "SET PATH = system.builtin, spark_catalog.default");
    let read = "SELECT k, MEASURE(total) AS t FROM mem.db.bare GROUP BY k";
    assert_eq!(rows(&s, read), [(7, 7)]);
    views.forget_sources.store(true, Ordering::Relaxed);
    assert_eq!(rows(&s, read), [(7, 7)]);
    ok(&s, "DROP TABLE first.src");
    let e = read_error(&s, read);
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

/// A view the catalog says exists but does not show is a denied read, also under a policy that
/// allows everything, and no later entry of the path answers for it.
#[test]
fn a_withheld_view_is_a_denied_read() {
    let (s, views, _dir) = reader(None);
    ok(&s, "CREATE TABLE mv(k INT, total BIGINT) USING parquet");
    ok(&s, "INSERT INTO mv VALUES (8, 8)");
    ok(&s, "SET spark.sql.path.enabled = true");
    ok(
        &s,
        "SET PATH = system.builtin, mem.db, spark_catalog.default",
    );
    let bare = "SELECT k, MEASURE(total) AS t FROM mv GROUP BY k";
    assert_eq!(rows(&s, bare), [(1, 30), (2, 5)]);
    views.withhold.store(true, Ordering::Relaxed);
    for sql in [READ, bare, "SELECT k, total FROM mv"] {
        let e = read_error(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
        assert!(e.to_string().contains("`mem`.`db`.`mv`"), "{sql}: {e}");
    }
    // A name the catalog does not know is still a missing one.
    let e = read_error(&s, "SELECT * FROM mem.db.nosuch");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

#[test]
fn a_name_found_earlier_hides_the_view() {
    let (s, _, _dir) = reader(None);
    ok(&s, "USE mem.db");
    ok(&s, "CREATE TEMPORARY VIEW mv AS SELECT 3 AS k, 4L AS total");
    assert_eq!(rows(&s, "SELECT k, total FROM mv"), [(3, 4)]);
    assert_eq!(
        rows(
            &s,
            "WITH mv AS (SELECT 5 AS k, 6L AS total) SELECT k, total FROM mv"
        ),
        [(5, 6)]
    );
    // The full name is the view's.
    assert_eq!(rows(&s, READ), [(1, 30), (2, 5)]);
}

#[test]
fn time_travel_is_refused() {
    let (s, _, _dir) = reader(None);
    let e = read_error(
        &s,
        "SELECT k, MEASURE(total) AS t FROM mem.db.mv VERSION AS OF 1 GROUP BY k",
    );
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTimeTravel,
        "{e}"
    );
    assert!(e.to_string().contains("`mem`.`db`.`mv`"), "{e}");
}

/// Denies the securables whose text holds `deny`, and records every question.
struct Record {
    deny: Mutex<Option<&'static str>>,
    asked: Mutex<Vec<String>>,
}

impl AccessPolicy for Record {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let asked = format!("{privilege} {securable}");
        let denied = self.deny.lock().unwrap().is_some_and(|d| asked.contains(d));
        self.asked.lock().unwrap().push(asked);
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

#[test]
fn the_policy_is_asked_about_the_view_and_its_source() {
    let policy = Arc::new(Record {
        deny: Mutex::new(None),
        asked: Mutex::default(),
    });
    let (s, _, _dir) = reader(Some(Arc::clone(&policy) as Arc<dyn AccessPolicy>));
    policy.asked.lock().unwrap().clear();
    assert_eq!(rows(&s, READ), [(1, 30), (2, 5)]);
    let asked = policy.asked.lock().unwrap().clone();
    for name in ["`mem`.`db`.`mv`", "`spark_catalog`.`default`.`src`"] {
        assert!(asked.iter().any(|a| a.contains(name)), "{name}: {asked:?}");
    }
    for name in ["view `mem`.`db`.`mv`", "`default`.`src`"] {
        *policy.deny.lock().unwrap() = Some(name);
        let e = read_error(&s, READ);
        assert!(
            e.to_string().contains("[KRISHIV_INSUFFICIENT_PERMISSIONS]"),
            "{name}: {e}"
        );
    }
}

/// Once `.0` is set, the table `src` is read only through a row filter and a mask of `v`. Not
/// before: nobody may write to a table with a filter. The version follows `.0`, so no plan from
/// before the switch is reused.
struct FilteredSource(AtomicBool);

impl AccessPolicy for FilteredSource {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(u64::from(self.0.load(Ordering::Relaxed)))
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let parsed = |text| {
            krishiv_sql::parse_and_lower_named_expression(
                text,
                &krishiv_sql::ParserOptions::default(),
                krishiv_plan::SourceId(0),
            )
        };
        let decision = match securable {
            Securable::Table(t)
                if t.name == "src"
                    && privilege == Privilege::Select
                    && self.0.load(Ordering::Relaxed) =>
            {
                AccessDecision::AllowWith(RowColumnPolicy {
                    row_filter: Some(parsed("v > 5").unwrap()),
                    column_masks: BTreeMap::from([("v".to_owned(), parsed("v + 1").unwrap())]),
                })
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The measures are computed over the rows and values the reader may see.
#[test]
fn the_row_filter_and_the_masks_of_the_source_apply() {
    let policy = Arc::new(FilteredSource(AtomicBool::new(false)));
    let (s, _, _dir) = reader(Some(Arc::clone(&policy) as Arc<dyn AccessPolicy>));
    assert_eq!(rows(&s, READ), [(1, 30), (2, 5)]);
    policy.0.store(true, Ordering::Relaxed);
    let table = "SELECT k, sum(v) FROM spark_catalog.default.src GROUP BY k";
    assert_eq!(rows(&s, table), [(1, 32)]);
    assert_eq!(rows(&s, READ), [(1, 32)]);
    let query = "SELECT k, v FROM spark_catalog.default.src";
    ok(&s, &mv_from("CREATE VIEW mem.db.q", query, "sum(v)"));
    assert_eq!(rows(&s, &READ.replace("db.mv", "db.q")), [(1, 32)]);
}

/// `global_temp` is the session's own, whatever catalog is current.
#[test]
fn a_global_temporary_view_is_renamed_under_a_declared_catalog() {
    let (s, _) = session();
    ok(&s, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS a");
    ok(&s, "USE mem.db");
    ok(&s, "ALTER VIEW global_temp.g RENAME TO h");
    ok(&s, "SELECT a FROM global_temp.h");
}

/// Under the `grants` provider the creator of a metric view owns it: they read and drop it without
/// a grant on it, and nobody else does.
#[test]
fn the_creator_owns_the_view() {
    let rt = runtime(&Arc::new(Views {
        views: true,
        ..Views::default()
    }));
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let user = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let root = user("root", true);
    ok(&root, "CREATE TABLE src(k INT, v INT) USING parquet");
    ok(&root, "GRANT CREATE ON SCHEMA mem.db TO user:ana");
    for name in ["ana", "bob"] {
        ok(&root, &format!("GRANT SELECT ON TABLE src TO user:{name}"));
    }
    let (ana, bob) = (user("ana", false), user("bob", false));
    ok(&ana, &mv("CREATE VIEW mem.db.mv", "sum(v)"));
    assert!(rows(&ana, READ).is_empty());
    let denied = ErrorClass::KrishivInsufficientPermissions;
    assert_eq!(read_error(&bob, READ).error_class(), denied);
    fails(&bob, "DROP VIEW mem.db.mv", denied, "");
    ok(&ana, "DROP VIEW mem.db.mv");
}
