// SPDX-License-Identifier: Apache-2.0
//! `CREATE [OR REPLACE] VIEW ... WITH METRICS`, `DROP VIEW`, `DROP TABLE` and `ALTER VIEW` on a
//! declared catalog that keeps metric views. The errors are those of Spark 4.3.0's v2 commands
//! (krishiv-internal `research/2026-12-22-mv-v2-spark`).
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogViews, CatalogWrite, CreateMetricViewOutcome,
    CreateMetricViewRequest, CreateMode, ExistingKind, LoadedMetricView, MetricFieldKind, NameForm,
    NamespaceChange, NamespaceInfo, TableChange, TableColumn, TableIdent, TableInfo, TableKind,
    TableMeta,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup, ServerIdentity,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_types::DataType;

/// A catalog with the table `db.t` that keeps metric views when `views` is set.
#[derive(Debug, Default)]
struct Views {
    views: bool,
    /// Answer an existing name without its kind, as a catalog that hides it does.
    hide_kind: bool,
    kept: Mutex<BTreeMap<String, CreateMetricViewRequest>>,
    creates: Mutex<Vec<CreateMetricViewRequest>>,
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
        _version: Option<TableVersion>,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok((id.name == "t").then(|| TableMeta {
                ident: id.clone(),
                columns: vec![TableColumn::new("x", DataType::Integer, true)],
                version: None,
                kind: TableKind::Table,
                file_metadata: Default::default(),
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
            Ok(self
                .kept
                .lock()
                .unwrap()
                .get(&id.name)
                .map(|r| LoadedMetricView {
                    ident: id.clone(),
                    version: "1".to_owned(),
                    content: Some(r.content.clone()),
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
    let views = Arc::new(views);
    let rt = EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(Factory(Arc::clone(&views))))
                .setting("krishiv.catalog.mem.type", "memory"),
        )
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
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
    let sources: Vec<_> = c.sources.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(sources, ["src"]);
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
    assert!(block_on(s.sql(&mv("CREATE OR REPLACE VIEW mem.db.mv", "nosuch(v)"))).is_err());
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
