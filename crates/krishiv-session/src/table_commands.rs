// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE`, `DROP TABLE`, `INSERT` and `TRUNCATE TABLE` on the
//! permanent catalog ([`crate::store`]).
//!
//! DDL is metadata only and never enters a plan. `CREATE TABLE` creates the
//! table's directory before it inserts the metadata, so metadata never
//! points at missing data; `DROP TABLE` removes the metadata first and then
//! deletes a managed table's directory. `INSERT` and `CREATE TABLE ... AS
//! SELECT` are writes: the query is analysed, stored into the table's
//! columns by Spark's ANSI store-assignment rules, and written as files to
//! the table's directory with the session's writer. A failed or cancelled
//! write keeps the old data; `INSERT OVERWRITE` deletes the old files only
//! once every new file is complete, but a reader listing the directory in
//! between sees old and new files together: atomic publication is the
//! manifest commit's (P2-T082b), as `krishiv-io`'s commit module says. A
//! CTAS adds its metadata only after the commit.
//!
//! Names of new tables and namespaces are checked as Spark checks them
//! (letters, digits and `_`), so a name can never be a path; everything the
//! commands delete lies inside the warehouse, is never a link, and is
//! authorised against the session's policy first.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use krishiv_common::error::{
    DataSourceNotFound, InternalError, InvalidAttributeNameSyntax, InvalidSchemaOrRelationName,
    KrishivError, KrishivUnsupportedFeature, LocationAlreadyExists,
    NotSupportedCommandWithoutHiveSupport, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound,
    TableOrViewNotFound, UnresolvedColumnWithSuggestion, UnsupportedFeatureDropDatabase,
    UnsupportedFeatureTableOperation, UnsupportedOverwriteTable, WrongCommandForObjectType,
};
use krishiv_common::names::check_column_name_duplication;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{Privilege, Securable, TableColumn};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{
    AlterColumnAction, AlterNamespace, AlterNamespaceAction, AlterTable, AlterTableAction,
    AlterView, AlterViewAction, Analyze, AnalyzeColumns, AnalyzeTables, ChangeColumnAction,
    ColumnName, CreateNamespace, CreatePermanentView, CreateTable, CreateTableLike, CreateView,
    DdlName, DropBehavior, DropNamespace, DropPermanentView, DropTable, Ident, Insert,
    InsertClause, Query, TableElement, Truncate, Use, ViewColumn,
};
use krishiv_types::DataType;

use crate::access::refuse_secret_options;
use crate::dataframe::DataFrame;
use crate::functions::{col, expr, lit_null};
use crate::query_fold::Admitted;
use crate::session::{QueryEnv, Session};
use crate::store::{
    CatalogStore, CatalogTable, CreateMode, DEFAULT_NAMESPACE, DropNamespaceError, NamespaceMeta,
    StoreColumn, TableLayout, ViewDef, managed_location,
};
use crate::table_commands::namespace_names::written_namespace;

/// The file formats a table can have.
pub(crate) const PROVIDERS: &[&str] = &["parquet", "csv", "json", "text", "orc", "avro"];

/// Whether `name` is a name Spark accepts for a new table or namespace: letters, digits and `_`.
fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `INVALID_SCHEMA_OR_RELATION_NAME` (and for `.` and `..`, which Spark's parser rejects as attribute names,
/// `INVALID_ATTRIBUTE_NAME_SYNTAX`) unless `name` is a valid new table or namespace name.
pub(crate) fn check_new_name(name: &str) -> Result<(), KrishivError> {
    if valid_name(name) {
        Ok(())
    } else if name.chars().all(|c| c == '.') && !name.is_empty() {
        Err(InvalidAttributeNameSyntax {
            name: format!("`{name}`"),
        }
        .into())
    } else {
        Err(InvalidSchemaOrRelationName {
            name: format!("`{name}`"),
        }
        .into())
    }
}

/// The parts of a name as written, each quoted (`` `db`.`t` ``); `None` for a computed name.
fn written_parts(name: &DdlName) -> Option<String> {
    match name {
        DdlName::Parts(n) => Some(
            n.parts
                .iter()
                .map(|p| format!("`{}`", p.value.replace('`', "``")))
                .collect::<Vec<_>>()
                .join("."),
        ),
        _ => None,
    }
}

/// `spark_catalog`.`ns`.`name`, as Spark prints a table.
fn quoted(namespace: &str, name: &str) -> String {
    format!("`spark_catalog`.`{namespace}`.`{name}`")
}

/// What a `DELETE`, `UPDATE` or `MERGE` asks of a table, for the checks that come before Spark finds
/// that the table cannot change.
pub(crate) struct RowChanges<'a> {
    /// The columns assigned.
    pub(crate) targets: &'a [&'a krishiv_sql::ast::ObjectName],
    /// The new values.
    pub(crate) values: &'a [&'a krishiv_sql::ast::Expr],
    /// The `WHERE` condition.
    pub(crate) condition: Option<&'a krishiv_sql::ast::Expr>,
    /// The target's `WITH (...)` options.
    pub(crate) options: &'a [krishiv_sql::ast::TableOption],
    /// More expressions whose subqueries Spark analyzes first (a `MERGE`'s `ON` and clause conditions).
    pub(crate) more: &'a [&'a krishiv_sql::ast::Expr],
    /// Queries Spark analyzes first (a `MERGE` source that is a subquery).
    pub(crate) sources: &'a [&'a krishiv_sql::ast::Query],
}

/// The scalar subqueries anywhere in the expression.
fn scalar_subqueries<'a>(
    e: &'a krishiv_sql::ast::Expr,
    out: &mut Vec<&'a krishiv_sql::ast::Query>,
) {
    if let krishiv_sql::ast::ExprKind::Subquery(q) = &e.kind {
        out.push(q);
    }
    e.for_each_child(&mut |c| scalar_subqueries(c, out));
}

/// Every subquery (scalar, `IN` and `EXISTS`) anywhere in the expression.
pub(crate) fn all_subqueries<'a>(
    e: &'a krishiv_sql::ast::Expr,
    out: &mut Vec<&'a krishiv_sql::ast::Query>,
) {
    match &e.kind {
        krishiv_sql::ast::ExprKind::Subquery(q) | krishiv_sql::ast::ExprKind::Exists(q) => {
            out.push(q);
        }
        krishiv_sql::ast::ExprKind::InSubquery { query, .. } => out.push(query),
        _ => {}
    }
    e.for_each_child(&mut |c| all_subqueries(c, out));
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// An `ALTER` found its table dropped or altered by another statement while it ran.
pub(crate) fn concurrent_change(name: &TableName) -> KrishivError {
    internal(format!(
        "{} was changed by another statement while this one ran; retry",
        name.quoted()
    ))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// A table named in a command: its namespace and name, folded unless the
/// session is case sensitive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableName {
    pub(crate) namespace: String,
    pub(crate) name: String,
    /// The name as written, quoted part by part, for Spark's "not found" errors.
    pub(crate) written: String,
    /// The name had no namespace part.
    pub(crate) bare: bool,
}

impl TableName {
    pub(crate) fn resolve(
        parts: &[String],
        current: &str,
        env: &QueryEnv,
    ) -> Result<Self, KrishivError> {
        let fold = |s: &str| {
            if env.analysis.conf.case_sensitive {
                s.to_owned()
            } else {
                s.to_lowercase()
            }
        };
        let (namespace, name, bare) = match parts {
            [name] => (current.to_owned(), fold(name), true),
            [ns, name] => (fold(ns), fold(name), false),
            [catalog, ns, name] if catalog.eq_ignore_ascii_case(crate::catalog::CATALOG) => {
                (fold(ns), fold(name), false)
            }
            // No other catalog is registered, so a longer name is a namespace of several parts in
            // the session catalog, which takes one.
            _ => return Err(namespace_names::nested_namespace(parts)),
        };
        Ok(Self {
            namespace,
            name,
            written: krishiv_common::names::quote_parts(parts),
            bare,
        })
    }

    pub(crate) fn quoted(&self) -> String {
        quoted(&self.namespace, &self.name)
    }

    /// Spark's `TABLE_OR_VIEW_NOT_FOUND` for this name: as written, with the search path.
    /// `search_path` is the session's ([`Session::search_path`]).
    pub(crate) fn not_found(&self, search_path: String) -> KrishivError {
        TableOrViewNotFound {
            relation_name: self.written.clone(),
            search_path,
        }
        .into()
    }
}

impl Session {
    pub(crate) fn table_name(
        &self,
        name: &DdlName,
        env: &QueryEnv,
    ) -> Result<TableName, KrishivError> {
        let parts = crate::access::ddl_parts(name, env)?;
        TableName::resolve(&parts, &self.namespace_for(&parts, env)?, env)
    }

    /// Refuses a table, view or SQL function in a schema with a default collation (`spark.sql.collation.schemaLevel.enabled`):
    /// Krishiv does not apply the default to the new columns yet, and would type them `UTF8_BINARY`.
    pub(crate) fn refuse_collated_namespace(&self, name: &TableName) -> Result<(), KrishivError> {
        let collated = self
            .state
            .catalog
            .store
            .namespaces()
            .into_iter()
            .any(|(n, m)| n.eq_ignore_ascii_case(&name.namespace) && m.collation.is_some());
        if collated {
            return Err(unsupported(
                "a table or view in a schema with a DEFAULT COLLATION",
            ));
        }
        Ok(())
    }

    pub(crate) fn warehouse_dir(&self) -> Result<PathBuf, KrishivError> {
        let configured = crate::conf::get(&self.state.conf.snapshot(), "spark.sql.warehouse.dir");
        self.state
            .catalog
            .warehouse
            .root(configured.as_deref())
            .map_err(|e| internal(format!("cannot create the warehouse directory: {e}")))
    }

    /// The path [`Self::warehouse_dir`] gives, without making the runtime's own directory (the
    /// analyze API's lookup, review D3: an analysis changes nothing on disk).
    pub(crate) fn warehouse_path(&self) -> PathBuf {
        let configured = crate::conf::get(&self.state.conf.snapshot(), "spark.sql.warehouse.dir");
        self.state.catalog.warehouse.path(configured.as_deref())
    }

    /// Whether `name` is a temporary view (or table) that a bare table name
    /// resolves to before any permanent table.
    pub(crate) fn temp_entry_of(&self, name: &TableName, env: &QueryEnv) -> bool {
        name.bare
            && !crate::catalog::is_global_key(&name.name)
            && self
                .state
                .catalog
                .exists(&name.name, env.analysis.conf.case_sensitive)
    }

    /// Whether `name` is a global temporary view (`global_temp.v`) of the session.
    pub(crate) fn global_entry_of(&self, name: &TableName, env: &QueryEnv) -> bool {
        !name.bare
            && name
                .namespace
                .eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
            && self.state.catalog.exists(
                &crate::catalog::global_key(&name.name),
                env.analysis.conf.case_sensitive,
            )
    }

    /// `CREATE DATABASE|SCHEMA|NAMESPACE [IF NOT EXISTS] name ...`.
    pub(crate) async fn exec_create_namespace(
        &self,
        n: &CreateNamespace,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let name = self.namespace_name(&n.name, &env)?;
        check_new_name(&name)?;
        // `global_temp` is the reserved home of global temporary views: it always exists.
        if name.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) {
            if n.if_not_exists {
                return self.empty_frame().await;
            }
            return Err(SchemaAlreadyExists {
                schema_name: format!("`{name}`"),
            }
            .into());
        }
        let collation = match &n.collation {
            Some(c) => {
                let parts: Vec<&str> = c.parts.iter().map(|p| p.value.as_str()).collect();
                Some(krishiv_types::Collation::parse(&parts.join("."))?.name())
            }
            None => None,
        };
        let meta = NamespaceMeta {
            collation,
            comment: n.comment.clone(),
            location: n
                .location
                .as_deref()
                .map(|l| qualified_namespace_location(l, || self.warehouse_dir()))
                .transpose()?,
            properties: options_of(&n.properties, original),
        };
        if !self.state.catalog.store.create_namespace(&name, meta) && !n.if_not_exists {
            return Err(SchemaAlreadyExists {
                schema_name: format!("`{name}`"),
            }
            .into());
        }
        self.empty_frame().await
    }

    /// `ALTER DATABASE|SCHEMA|NAMESPACE name SET PROPERTIES | SET LOCATION`, and `COMMENT ON SCHEMA`.
    pub(crate) async fn exec_alter_namespace(
        &self,
        a: &AlterNamespace,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let name = match &a.action {
            AlterNamespaceAction::SetComment(_) => self.commented_namespace(&a.name, &env)?,
            _ => self.database_name(&a.name, &env)?,
        };
        let change: Box<dyn Fn(&mut NamespaceMeta)> = match &a.action {
            AlterNamespaceAction::SetProperties(properties) => {
                let properties = options_of(properties, original);
                Box::new(move |m| m.properties.extend(properties.clone()))
            }
            AlterNamespaceAction::SetLocation(l) => {
                let l = qualified_namespace_location(l, || self.warehouse_dir())?;
                Box::new(move |m| m.location = Some(l.clone()))
            }
            AlterNamespaceAction::SetComment(c) => {
                let c = c.clone();
                Box::new(move |m| m.comment.clone_from(&c))
            }
            // Reaches here only with `spark.sql.collation.schemaLevel.enabled` (the parser refuses it
            // otherwise).
            AlterNamespaceAction::DefaultCollation(c) => {
                let parts: Vec<&str> = c.parts.iter().map(|p| p.value.as_str()).collect();
                let c = krishiv_types::Collation::parse(&parts.join("."))?.name();
                Box::new(move |m| m.collation = Some(c.clone()))
            }
            _ => return Err(unsupported("this ALTER SCHEMA action")),
        };
        let found = self.state.catalog.store.alter_namespace(&name, &*change);
        drop(change);
        if !found {
            return Err(crate::catalog::schema_not_found(&name));
        }
        self.empty_frame().await
    }

    /// `DROP DATABASE|SCHEMA|NAMESPACE [IF EXISTS] name [RESTRICT|CASCADE]`.
    pub(crate) async fn exec_drop_namespace(
        &self,
        n: &DropNamespace,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let name = self.database_name(&n.name, &env)?;
        let written = written_namespace(&n.name, &env)?;
        let cascade = matches!(n.behavior, Some(DropBehavior::Cascade));
        // Every check on every table's files comes before the first change, so a refused delete leaves the
        // namespace as it was.
        let mut dirs = Vec::new();
        if cascade {
            for t in self.state.catalog.store.tables_in(&name) {
                dirs.extend(self.deletable_dir(&t).await?);
            }
        }
        match self.state.catalog.store.drop_namespace(&name, cascade) {
            Ok(tables) => {
                for t in &tables {
                    self.state
                        .cache
                        .invalidate_table(&format!("{}.{}", t.namespace, t.name));
                }
                // The metadata is gone: leave the dropped namespace first, then try every directory and report the
                // first failure.
                if self.state.catalog.current_namespace() == name {
                    self.state.catalog.use_namespace(DEFAULT_NAMESPACE);
                }
                let mut first_error = None;
                for dir in dirs {
                    if let Err(e) = remove_dir(&dir) {
                        first_error.get_or_insert(e);
                    }
                }
                if let Some(e) = first_error {
                    return Err(e);
                }
            }
            Err(DropNamespaceError::Default) => {
                return Err(UnsupportedFeatureDropDatabase {
                    database: format!("`{name}`"),
                }
                .into());
            }
            Err(DropNamespaceError::Missing) if n.if_exists => {}
            Err(DropNamespaceError::Missing) => {
                return Err(crate::catalog::schema_not_found(&written));
            }
            Err(DropNamespaceError::NotEmpty) => {
                return Err(SchemaNotEmpty {
                    schema_name: format!("`{name}`"),
                }
                .into());
            }
            Err(DropNamespaceError::Changed) => {
                return Err(internal(format!(
                    "`{name}` was changed by another statement while this one ran; retry"
                )));
            }
        }
        self.empty_frame().await
    }

    /// `USE [NAMESPACE|DATABASE|SCHEMA] name`.
    pub(crate) async fn exec_use(&self, u: &Use) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        // Spark's catalog-first rule: unless the statement says NAMESPACE, a
        // first part that names a catalog is the catalog.
        let parts = crate::access::ddl_parts(&u.name, &env)?;
        // A declared catalog counts only when the principal sees it (design P3-T067 §2.4): a
        // hidden one is a namespace name like any other.
        let declared = self.declared_catalogs();
        let canonical = |p: &str| -> Option<String> {
            if crate::system::is_system(p) {
                Some("system".to_owned())
            } else if p.eq_ignore_ascii_case(crate::catalog::CATALOG) {
                Some(crate::catalog::CATALOG.to_owned())
            } else {
                declared.canonical(p)
            }
        };
        let quoted = |ps: &[String]| format!("`{}`", ps.join("`.`"));
        if u.kind.is_none()
            && let Some(catalog) = parts.first().and_then(|p| canonical(p))
        {
            match (catalog.as_str(), &parts[1..]) {
                (_, []) => {
                    self.state.catalog.use_catalog(&catalog);
                    return self.empty_frame().await;
                }
                (c, _) if c != "system" && c != crate::catalog::CATALOG => {
                    // A declared catalog's namespaces are its own: `USE cat.ns` arrives with them.
                    return Err(krishiv_common::error::KrishivUnsupportedFeature {
                        feature: format!("USE of a namespace in the declared catalog `{c}`"),
                    }
                    .into());
                }
                ("system", rest) => {
                    return Err(SchemaNotFound {
                        schema_name: quoted(&[vec!["system".to_owned()], rest.to_vec()].concat()),
                    }
                    .into());
                }
                (_, [_]) => {}
                (_, rest) => {
                    return Err(SchemaNotFound {
                        schema_name: quoted(
                            &[vec![crate::catalog::CATALOG.to_owned()], rest.to_vec()].concat(),
                        ),
                    }
                    .into());
                }
            }
        } else if self.names_a_system_namespace() {
            return Err(SchemaNotFound {
                schema_name: quoted(&[vec!["system".to_owned()], parts].concat()),
            }
            .into());
        } else if parts.len() > 1
            && (u.kind.is_some() || parts.first().and_then(|p| canonical(p)).is_none())
        {
            // No catalog has the first part's name, or the statement has a namespace keyword
            // (NAMESPACE, SCHEMA or DATABASE), under which no part is a catalog: every part is a
            // namespace of the session catalog, which has none that deep. Spark 4.3.0: `USE dummy.x`
            // and `USE NAMESPACE a.b.c` name `spark_catalog`.`dummy`.`x` and
            // `spark_catalog`.`a`.`b`.`c`; `USE SCHEMA spark_catalog.default` names
            // `spark_catalog`.`spark_catalog`.`default`, though `USE spark_catalog.default` works.
            // Under a declared catalog the name is a namespace of that catalog: refused, as the
            // one-part form is.
            self.refuse_declared_current()?;
            return Err(SchemaNotFound {
                schema_name: quoted(&[vec![crate::catalog::CATALOG.to_owned()], parts].concat()),
            }
            .into());
        }
        let name = self.namespace_name(&u.name, &env)?;
        // One the principal may not list reads as missing (review r2 R4).
        if !self.state.catalog.store.has_namespace(&name) || self.namespace_hidden(&name).await {
            let written = written_namespace(&u.name, &env)?;
            return Err(crate::catalog::schema_not_found(&written));
        }
        self.state
            .catalog
            .use_position(crate::catalog::CATALOG, &name);
        self.empty_frame().await
    }

    /// `CREATE [OR REPLACE] VIEW ...` for a permanent view.
    pub(crate) async fn exec_create_permanent_view(
        &self,
        v: &CreatePermanentView,
        original: &str,
        (ids, written): (&[krishiv_sql::ast::Span], &[String]),
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let cte_precedence = env.analysis.conf.cte_precedence;
        if v.global && v.using.is_none() {
            return self.create_global_temp_view(v, &env, ids).await;
        }
        let frozen_path = env.catalog.sql_path_snapshot();
        let frozen_namespace = env
            .catalog
            .namespace()
            .first()
            .cloned()
            .unwrap_or_else(|| self.state.catalog.current_namespace());
        if v.temporary && !v.global && v.using.is_some() && v.query.is_none() {
            return self.create_datasource_temp_view(v, &env, original).await;
        }
        if v.temporary || v.global {
            return Err(unsupported("qualified and datasource temporary views"));
        }
        let (None, Some(query)) = (&v.using, &v.query) else {
            return Err(unsupported("datasource views"));
        };
        let schema_mode = crate::view_schema::create_mode(
            v.schema_binding.map(|b| b.mode),
            !v.columns.is_empty(),
            &env.config,
        );
        let name = self.table_name(&v.name, &env)?;
        self.refuse_collated_namespace(&name)?;
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        self.check_namespace(&name)?;
        let mode = match (v.or_replace, v.if_not_exists) {
            (true, true) => {
                return Err(krishiv_common::error::CreateViewWithIfNotExistsAndReplace {
                    view_name: format!("`{}`", name.name),
                }
                .into());
            }
            (true, false) => CreateMode::Replace,
            (false, true) => CreateMode::IfNotExists,
            (false, false) => CreateMode::ErrorIfExists,
        };
        if let Some(existing) = self.state.catalog.store.table(&name.namespace, &name.name) {
            if mode == CreateMode::IfNotExists {
                return self.empty_frame().await;
            }
            if existing.view.is_none() && mode == CreateMode::Replace {
                return Err(krishiv_common::error::ExpectViewNotTableNoAlternative {
                    table_name: name.quoted(),
                    operation: "CREATE OR REPLACE VIEW".to_owned(),
                }
                .into());
            }
        }
        // The view's `DEFAULT COLLATION`: its query analyses under it, and it is stored with the view.
        let collation = match &v.collation {
            Some(c) => krishiv_types::Collation::parse(
                &c.parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join("."),
            )?,
            None => krishiv_types::Collation::UTF8_BINARY,
        };
        let mut env = env;
        env.analysis.conf.default_collation = collation;
        let sql = original
            .get(query.span.start..query.span.end)
            .unwrap_or_default()
            .to_owned();
        let plan = krishiv_sql::lower_identified(
            query,
            self.next_source_id(),
            self.parser_options().case_sensitive,
            ids,
        )
        .map_err(|e| e.error)?;
        let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        let case_sensitive = env.analysis.conf.case_sensitive;
        let analysis = df.analyzed_in(env.clone()).await?;
        env.catalog
            .check_reference_options(analysis.analyzed.plan.root())?;
        if let Some(temp) = crate::catalog::reads_temporary(
            &self.state.catalog,
            plan.root(),
            env.analysis.conf.case_sensitive,
        ) {
            return Err(crate::view_session_refs::refusal(
                &name.quoted(),
                format!("`{temp}`"),
                "VIEW",
            ));
        }
        self.refuse_session_objects(&name.quoted(), plan.root(), &env)
            .await?;
        let query_columns: Vec<String> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| c.name.clone())
            .collect();
        crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
        let mut columns = crate::char_write::output_columns(&analysis.analyzed, None);
        if !v.columns.is_empty() {
            let mut declared = Vec::with_capacity(v.columns.len());
            for alias in &v.columns {
                let ColumnName::Ident(ident) = &alias.name else {
                    return Err(unsupported("IDENTIFIER() column names"));
                };
                declared.push(ident.value.clone());
            }
            let quote = |n: &str| format!("`{}`", n.replace('`', "``"));
            let list = |names: &[String]| {
                names
                    .iter()
                    .map(|n| quote(n))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            match declared.len().cmp(&columns.len()) {
                std::cmp::Ordering::Greater => {
                    return Err(
                        krishiv_common::error::CreateViewColumnArityMismatchNotEnoughDataColumns {
                            view_name: name.quoted(),
                            view_columns: list(&declared),
                            data_columns: list(&query_columns),
                        }
                        .into(),
                    );
                }
                std::cmp::Ordering::Less => {
                    return Err(
                        krishiv_common::error::CreateViewColumnArityMismatchTooManyDataColumns {
                            view_name: name.quoted(),
                            view_columns: list(&declared),
                            data_columns: list(&query_columns),
                        }
                        .into(),
                    );
                }
                std::cmp::Ordering::Equal => {}
            }
            for (column, alias) in columns.iter_mut().zip(&v.columns) {
                let ColumnName::Ident(ident) = &alias.name else {
                    return Err(unsupported("IDENTIFIER() column names"));
                };
                ident.value.clone_into(&mut column.name);
                // Spark's `aliasPlan`: a listed comment replaces the column's; without one the alias keeps the
                // query column's metadata, its comment included.
                if alias.comment.is_some() {
                    column.comment.clone_from(&alias.comment);
                }
            }
        }
        // Spark checks the names after the aliases: a repeated one is `COLUMN_ALREADY_EXISTS`.
        check_column_name_duplication(columns.iter().map(|c| c.name.as_str()), case_sensitive)?;
        let definer = matches!(v.security, Some(krishiv_sql::ast::SqlSecurity::Definer));
        // A definer view's functions are bound now, through the path frozen with it (review r8
        // item 1).
        let functions = definer.then(|| {
            env.sql_functions.bound_calls(
                plan.root(),
                &frozen_namespace,
                &frozen_path,
                self.state.profile,
            )
        });
        let view = CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: false,
            provider: String::new(),
            provider_written: String::new(),
            location: PathBuf::new(),
            columns,
            options: BTreeMap::new(),
            properties: options_of(&v.tblproperties, original),
            comment: v.comment.clone(),
            created_ms: now_ms(),
            root: PathBuf::new(),
            view: Some(ViewDef {
                sql,
                namespace: frozen_namespace,
                path: frozen_path,
                query_columns,
                schema_mode,
                identifier_spans: crate::identifier_clause::spans_within(ids, query.span),
                written: crate::identifier_clause::written_within(
                    original, ids, written, query.span,
                ),
                // `SQL SECURITY DEFINER` reads as its creator (P3-T062 §2.4).
                definer: definer.then(|| self.state.principal.name.clone()),
                // Spark captures the session's SQL configs with the view (`views.scala` line 557).
                cte_precedence: Some(cte_precedence),
                timestamp_ntz: Some(env.parser.timestamp_ntz),
                functions,
                // The store sets the version (review r10 M10).
                revision: 0,
                author: self.state.principal.name.clone(),
                kind: crate::store::ViewKind::Sql,
                collation,
            }),
            layout: TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        self.state.catalog.store.create_table(view, mode)?;
        self.empty_frame().await
    }

    /// `DROP VIEW [IF EXISTS] name` for a permanent view (a temporary view of that bare name is dropped first).
    pub(crate) async fn exec_drop_permanent_view(
        &self,
        d: &DropPermanentView,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        if let Some(done) =
            self.drop_global_temp_view(&crate::access::ddl_parts(&d.name, &env)?, d.if_exists)
        {
            done?;
            return self.empty_frame().await;
        }
        let name = self.table_name(&d.name, &env)?;
        self.drop_stored_view(&name, d.if_exists)?;
        self.empty_frame().await
    }

    /// `CREATE [OR REPLACE] GLOBAL TEMPORARY VIEW name [(columns)] AS query`, kept in `global_temp`.
    async fn create_global_temp_view(
        &self,
        v: &CreatePermanentView,
        env: &QueryEnv,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        let parts = crate::access::ddl_parts(&v.name, env)?;
        let (Some(query), [name]) = (&v.query, parts.as_slice()) else {
            return Err(unsupported("qualified global temporary views"));
        };
        let columns = v
            .columns
            .iter()
            .map(|c| match &c.name {
                ColumnName::Ident(name) => Ok(ViewColumn {
                    name: name.clone(),
                    comment: c.comment.clone(),
                    span: c.span,
                }),
                _ => Err(unsupported("IDENTIFIER() column names in views")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let view = CreateView {
            or_replace: v.or_replace,
            if_not_exists: v.if_not_exists,
            name: Ident {
                value: name.clone(),
                quoted: false,
                span: v.span,
            },
            columns,
            collation: None,
            query: query.clone(),
            span: v.span,
        };
        self.create_temp_view(&view, true, ids, None).await
    }

    /// `CREATE TEMPORARY VIEW name (col type, ...) USING format [OPTIONS (...)]`: a read of the
    /// format's files (the `path` option), typed by the declared columns. Nothing is read until a
    /// query uses the view.
    async fn create_datasource_temp_view(
        &self,
        v: &CreatePermanentView,
        env: &QueryEnv,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let parts = crate::access::ddl_parts(&v.name, env)?;
        let [name] = parts.as_slice() else {
            return Err(unsupported("qualified datasource temporary views"));
        };
        if crate::catalog::is_reserved_view_name(name) {
            return Err(crate::catalog::reserved_temp_view_name(name));
        }
        // The parser rejects IF NOT EXISTS on temporary views, as Spark does.
        let exists = self
            .state
            .catalog
            .exists(name, env.analysis.conf.case_sensitive);
        if exists && !v.or_replace {
            return Err(krishiv_common::error::TempTableOrViewAlreadyExists {
                relation_name: format!("`{name}`"),
            }
            .into());
        }
        #[cfg(feature = "delta")]
        {
            let written = v.using.as_ref().map(|u| {
                u.parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            });
            if written.is_some_and(|w| crate::delta::handles(&short_provider(&w))) {
                self.create_delta_temp_view(v, name, env, original).await?;
                return self.empty_frame().await;
            }
        }
        let columns = v
            .columns
            .iter()
            .map(|c| {
                let (ColumnName::Ident(ident), Some(spec)) = (&c.name, &c.data_type) else {
                    return Err(unsupported(
                        "datasource views without declared column types",
                    ));
                };
                Ok(TableColumn::new(
                    ident.value.clone(),
                    spec.to_data_type()?,
                    !c.not_null,
                ))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        // No column list: Spark reads the schema from the files when the view is created (SQL-19, RS-8).
        let infer = columns.is_empty();
        let mut options = options_of(refuse_secret_options(&v.options, original)?, original);
        let path_key = options
            .keys()
            .find(|k| k.eq_ignore_ascii_case("path"))
            .cloned();
        let paths = path_key
            .and_then(|k| options.remove(&k))
            .map(|p| vec![OptionValue::from_user("path", p)])
            .unwrap_or_default();
        // Spark resolves the data source when the view is created.
        let written = v
            .using
            .as_ref()
            .map(|u| {
                u.parts
                    .iter()
                    .map(|p| p.value.clone())
                    .collect::<Vec<_>>()
                    .join(".")
            })
            .unwrap_or_default();
        let provider = self.provider_of(Some(short_provider(&written)))?;
        // The policy is asked before the path is looked at, so a denial never tells whether it exists.
        for path in paths.iter().filter_map(OptionValue::as_plain) {
            // Asked in the qualified form a read by path asks (`TargetObject::Path`): it is read, not
            // written, so it is not resolved as a table's directory is.
            let qualified = self.qualify_path(path)?;
            self.authorize_securable(
                &Securable::Path(OptionValue::from_user("path", qualified)),
                &[Privilege::Select],
                StatementClass::Ddl,
            )
            .await?;
        }
        if let Some(path) = paths.first().and_then(OptionValue::as_plain) {
            let local = path.strip_prefix("file:").unwrap_or(path);
            let native = krishiv_exec::files::native_path(local);
            if !path.contains("://") && !native.exists() {
                let path = krishiv_exec::files::file_display(&native);
                return Err(krishiv_common::error::PathNotFound { path }.into());
            }
        }
        let columns = if infer {
            let plain: Vec<&str> = paths.iter().filter_map(OptionValue::as_plain).collect();
            if plain.is_empty() {
                return Err(unsupported(
                    "datasource views without declared column types",
                ));
            }
            let inferred = self.infer_file_columns(&provider, &plain, &options).await?;
            if inferred.is_empty() {
                return Err(unsupported(
                    "datasource views without declared column types",
                ));
            }
            inferred
                .into_iter()
                .map(|c| TableColumn::new(c.name, c.data_type, true))
                .collect()
        } else {
            columns
        };
        // A view with no `path` has no files to list: it stays an empty relation of its declared columns.
        let has_files = !paths.is_empty();
        let options: BTreeMap<String, OptionValue> = options
            .into_iter()
            .map(|(k, val)| {
                let val = OptionValue::from_user(&k, val);
                (k, val)
            })
            .collect();
        // Declared columns over files are the read's user schema (Spark's `CreateTempViewUsing` resolves the
        // relation with it now): the partition columns under the path come last, typed as declared, else
        // inferred. Unlike Spark, which keeps the file listing it made here, each query lists the path again, so
        // a partition directory added later is read (with the columns fixed now). Inferred columns read as a read
        // by path does.
        let (columns, schema) = if infer || !has_files {
            (columns, None)
        } else {
            let schema = krishiv_types::StructType::new(columns.iter().map(|c| {
                krishiv_types::StructField::new(&c.name, c.data_type.clone(), c.nullable)
            }));
            let resolver = env
                .analysis
                .files
                .as_ref()
                .ok_or_else(|| unsupported("reading files in this session"))?;
            let columns = resolver
                .with_schema(&provider, &paths, &options, &schema)
                .await?
                .into_iter()
                .map(|c| TableColumn {
                    nullable: true,
                    data_type: c.data_type.as_nullable(),
                    ..c
                })
                .collect();
            (columns, Some(schema))
        };
        let source = krishiv_plan::ReadSource::files(provider, paths, options);
        let source = match schema {
            Some(schema) => source.with_schema(schema),
            None => source,
        };
        self.state.catalog.put(
            name,
            crate::catalog::TempTable::Files {
                source,
                columns,
                // A view reads its files as a read by path does, partition directories included, so no registered
                // partition set stands in for the listing (an empty one read nothing from a partitioned directory:
                // RS-8). A declared column list is the read's user schema.
                known: !has_files,
                permanent: false,
                partitions: (!has_files).then(Default::default),
            },
        );
        // A replaced view must not keep serving the rows of the old one.
        self.state.cache.invalidate_table(name);
        self.empty_frame().await
    }

    /// The columns Spark infers for `USING <format>` over `paths` when a table or view is created without a column list: what
    /// a read of the same files with the same options returns (CSV `header` and `inferSchema` included).
    ///
    /// # Errors
    /// The read's: a missing path, an unreadable file, an unknown format.
    pub(crate) async fn infer_file_columns(
        &self,
        format: &str,
        paths: &[&str],
        options: &BTreeMap<String, String>,
    ) -> Result<Vec<StoreColumn>, KrishivError> {
        let mut reader = self.read().format(format);
        for (k, v) in options {
            reader = reader.option(k, v);
        }
        let schema = reader.load(paths.iter().copied()).schema().await?;
        schema
            .fields()
            .iter()
            .map(|f| {
                Ok(StoreColumn {
                    name: f.name().clone(),
                    data_type: krishiv_types::DataType::from_arrow_field(f)?,
                    nullable: true,
                    default: None,
                    comment: None,
                    char_varchar: None,
                    metric: None,
                })
            })
            .collect()
    }

    /// `DROP VIEW global_temp.name`: the global temporary view, when the name is one.
    fn drop_global_temp_view(
        &self,
        parts: &[String],
        if_exists: bool,
    ) -> Option<Result<(), KrishivError>> {
        let [namespace, name] = parts else {
            return None;
        };
        if !namespace.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) {
            return None;
        }
        let key = crate::catalog::global_key(name);
        let cs = self.query_env().analysis.conf.case_sensitive;
        if self.state.catalog.exists(&key, cs) {
            self.state.catalog.drop_table(&key);
            self.state.cache.invalidate_table(name);
            return Some(Ok(()));
        }
        Some(if if_exists {
            Ok(())
        } else {
            Err(TableOrViewNotFound {
                relation_name: format!("`{}`.`{name}`", crate::catalog::GLOBAL_NAMESPACE),
                search_path: self.search_path(),
            }
            .into())
        })
    }

    /// `DROP VIEW name` after no temporary view of that bare name was found: the stored view in the current
    /// namespace.
    pub(crate) fn drop_bare_stored_view(
        &self,
        name: &str,
        if_exists: bool,
        env: &crate::session::QueryEnv,
    ) -> Result<(), KrishivError> {
        let name = TableName::resolve(&[name.to_owned()], &self.stored_namespace_in(env)?, env)?;
        self.drop_stored_view(&name, if_exists)
    }

    /// Drops the stored view `name`; a table of that name is `WRONG_COMMAND_FOR_OBJECT_TYPE`.
    fn drop_stored_view(&self, name: &TableName, if_exists: bool) -> Result<(), KrishivError> {
        match self.state.catalog.store.table(&name.namespace, &name.name) {
            Some(t) if t.view.is_some() => {
                self.forget_cached(name);
                self.state
                    .catalog
                    .store
                    .drop_table(&name.namespace, &name.name);
                Ok(())
            }
            Some(t) => Err(WrongCommandForObjectType {
                operation: "DROP VIEW".to_owned(),
                // Spark 4.2 drops either view kind and names both (`ddl.scala`); earlier
                // releases have no metric view (3.5.7 and 4.1.0 gate goldens).
                required_type: match self.state.profile {
                    krishiv_plan::analyzer::SparkProfile::V3_5
                    | krishiv_plan::analyzer::SparkProfile::V4_0
                    | krishiv_plan::analyzer::SparkProfile::V4_1 => "VIEW",
                    _ => "VIEW or METRIC_VIEW",
                }
                .to_owned(),
                // `CatalogTable.qualifiedName`, with the catalog (all releases).
                object_name: format!(
                    "{}.{}.{}",
                    crate::catalog::CATALOG,
                    name.namespace,
                    name.name
                ),
                found_type: if t.managed { "MANAGED" } else { "EXTERNAL" }.to_owned(),
                alternative: "DROP TABLE".to_owned(),
            }
            .into()),
            None if if_exists => Ok(()),
            None => Err(self.drop_view_not_found(&name.namespace, &name.name)),
        }
    }

    /// `ALTER VIEW name ...`: `AS query`, `WITH SCHEMA ...` and `SET|UNSET TBLPROPERTIES` and `RENAME TO`.
    pub(crate) async fn exec_alter_view(
        &self,
        a: &AlterView,
        original: &str,
        (ids, written): (&[krishiv_sql::ast::Span], &[String]),
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let cte_precedence = env.analysis.conf.cte_precedence;
        let frozen_path = env.catalog.sql_path_snapshot();
        let frozen_namespace = env
            .catalog
            .namespace()
            .first()
            .cloned()
            .unwrap_or_else(|| self.state.catalog.current_namespace());
        let name = self.table_name(&a.name, &env)?;
        if matches!(a.action, AlterViewAction::SetSchemaBinding(_))
            && self.temp_entry_of(&name, &env)
        {
            return Err(
                krishiv_common::error::UnsupportedFeatureTemporaryViewWithSchemaBindingMode {}
                    .into(),
            );
        }
        if let AlterViewAction::RenameTo { name: to, .. } = &a.action {
            self.check_new_name_parts(&a.name, to, &env)?;
            if let Some(done) = self.rename_if_temporary(&a.name, &name, to, &env).await? {
                return Ok(done);
            }
        }
        let Some(existing) = self.state.catalog.store.table(&name.namespace, &name.name) else {
            let path = self.search_path();
            // `ALTER VIEW .. RENAME TO` resolves its view with a path that lacks `system.builtin` (4.2 and 4.3 runs).
            let path = if matches!(a.action, AlterViewAction::RenameTo { .. }) {
                path.replacen("`system`.`builtin`, ", "", 1)
            } else {
                path
            };
            return Err(name.not_found(path));
        };
        if existing.view.is_none() {
            let rename = matches!(a.action, AlterViewAction::RenameTo { .. });
            // `verifyAlterTableType` (the rename) names the stored table alone; the other actions resolve an
            // `UnresolvedView`, whose error carries the full name and the action in the operation.
            let table_name = if rename {
                format!("`{}`", existing.name.replace('`', "``"))
            } else {
                written_view_target(&a.name, &name)
            };
            // One operation per action (`AstBuilder` `createUnresolvedView` callers); `AS` and
            // `WITH SCHEMA` have no `ALTER TABLE` form to point at.
            let (no_alternative, operation) = match &a.action {
                AlterViewAction::SetQuery { .. } => (true, "ALTER VIEW ... AS"),
                AlterViewAction::SetSchemaBinding(_) => (true, "ALTER VIEW ... WITH SCHEMA ..."),
                AlterViewAction::SetTblProperties(..) => {
                    (false, "ALTER VIEW ... SET TBLPROPERTIES")
                }
                AlterViewAction::UnsetTblProperties { .. } => {
                    (false, "ALTER VIEW ... UNSET TBLPROPERTIES")
                }
                _ => (false, "ALTER VIEW"),
            };
            let operation = operation.to_owned();
            return Err(if no_alternative {
                krishiv_common::error::ExpectViewNotTableNoAlternative {
                    table_name,
                    operation,
                }
                .into()
            } else {
                krishiv_common::error::ExpectViewNotTableUseAlterTable {
                    table_name,
                    operation,
                }
                .into()
            });
        }
        if let AlterViewAction::RenameTo { name: to, .. } = &a.action {
            // A view keeps its kind, text and column metadata under the new name (a metric view: 4.2.1
            // golden; a plain view: Spark 4.2.0 `AlterTableRenameCommand`, same checks as a table's).
            return self
                .rename_table(&existing, &self.table_name(to, &env)?)
                .await;
        }
        let mut changed = (*existing).clone();
        let collation = existing
            .view
            .as_ref()
            .map_or(krishiv_types::Collation::UTF8_BINARY, |v| v.collation);
        let mut env = env;
        env.analysis.conf.default_collation = collation;
        match &a.action {
            AlterViewAction::SetQuery {
                query,
                schema_binding: None,
                ..
            } => {
                let plan = krishiv_sql::lower_identified(
                    query,
                    self.next_source_id(),
                    self.parser_options().case_sensitive,
                    ids,
                )
                .map_err(|e| e.error)?;
                let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
                let analysis = df.analyzed_in(env.clone()).await?;
                env.catalog
                    .check_reference_options(analysis.analyzed.plan.root())?;
                if let Some(temp) = crate::catalog::reads_temporary(
                    &self.state.catalog,
                    plan.root(),
                    env.analysis.conf.case_sensitive,
                ) {
                    return Err(crate::view_session_refs::refusal(
                        &name.quoted(),
                        format!("`{temp}`"),
                        "VIEW",
                    ));
                }
                self.refuse_session_objects(&name.quoted(), plan.root(), &env)
                    .await?;
                crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
                changed.columns = crate::char_write::output_columns(&analysis.analyzed, None);
                let query_columns = analysis
                    .analyzed
                    .output
                    .iter()
                    .map(|c| c.name.clone())
                    .collect();
                // `ALTER VIEW ... AS` keeps the mode (`AlterViewAsCommand`).
                let schema_mode = existing.view.as_ref().and_then(|v| v.schema_mode);
                let definer = existing.view.as_ref().is_some_and(|v| v.definer.is_some());
                // A definer view's functions are bound again with its new query (review r8 item 1).
                let functions = definer.then(|| {
                    env.sql_functions.bound_calls(
                        plan.root(),
                        &frozen_namespace,
                        &frozen_path,
                        self.state.profile,
                    )
                });
                changed.view = Some(ViewDef {
                    sql: original
                        .get(query.span.start..query.span.end)
                        .unwrap_or_default()
                        .to_owned(),
                    namespace: frozen_namespace,
                    path: frozen_path,
                    query_columns,
                    schema_mode,
                    identifier_spans: crate::identifier_clause::spans_within(ids, query.span),
                    written: crate::identifier_clause::written_within(
                        original, ids, written, query.span,
                    ),
                    // A definer view keeps its mode, and its new query reads as whoever wrote it:
                    // never as the previous definer, whose rights the new text could reach.
                    definer: definer.then(|| self.state.principal.name.clone()),
                    // Captured again with the new query, as Spark's `ALTER VIEW .. AS` does.
                    cte_precedence: Some(cte_precedence),
                    timestamp_ntz: Some(env.parser.timestamp_ntz),
                    functions,
                    // A new text: the store gives it a new version (review r10 M10).
                    revision: 0,
                    author: self.state.principal.name.clone(),
                    // Spark's `AlterViewAsCommand` keeps the table type: a metric view's text
                    // becomes the query, read later as YAML (4.2.1 golden).
                    kind: existing
                        .view
                        .as_ref()
                        .map_or(crate::store::ViewKind::Sql, |v| v.kind.clone()),
                    // `ALTER VIEW .. AS` keeps the view's default collation (design 3.2).
                    collation,
                });
            }
            AlterViewAction::SetSchemaBinding(binding) => {
                // `AlterViewSchemaBindingCommand`: the mode only (`EVOLUTION` stores no query names: the view's
                // own names stand for them).
                let mode = crate::view_schema::from_ast(binding.mode);
                let names: Vec<String> = changed.columns.iter().map(|c| c.name.clone()).collect();
                if let Some(view) = &mut changed.view {
                    if mode == crate::store::ViewSchemaMode::Evolution {
                        view.query_columns = names;
                    }
                    view.schema_mode = Some(mode);
                }
                self.forget_cached(&name);
            }
            AlterViewAction::SetTblProperties(props) => {
                changed.properties.extend(options_of(props, original));
            }
            AlterViewAction::UnsetTblProperties { keys, .. } => {
                for key in options_of(keys, original).keys() {
                    changed.properties.remove(key);
                }
            }
            _ => return Err(unsupported("this ALTER VIEW")),
        }
        if !self.state.catalog.store.replace_table(&existing, changed) {
            return Err(concurrent_change(&name));
        }
        self.empty_frame().await
    }

    /// `ALTER TABLE name ...`: `ADD COLUMNS`, `RENAME TO`, `SET` and `UNSET TBLPROPERTIES`. Spark's file-source
    /// tables refuse the other changes (or they need the files rewritten), which fail as unsupported here.
    pub(crate) async fn exec_alter_table(
        &self,
        a: &AlterTable,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        if let AlterTableAction::RenameTo { name: to, .. } = &a.action {
            // `AlterTableRenameCommand` renames a temporary view before it checks the table's type.
            self.check_new_name_parts(&a.table, to, &env)?;
            let name = self.table_name(&a.table, &env)?;
            if let Some(done) = self.rename_if_temporary(&a.table, &name, to, &env).await? {
                return Ok(done);
            }
        }
        let (name, table) = self.altered_table(a, &env)?;
        let mut changed = (*table).clone();
        match &a.action {
            AlterTableAction::AddColumns(defs, positions) => {
                let mut added = Vec::with_capacity(defs.len());
                for def in defs {
                    let ColumnName::Ident(ident) = &def.name else {
                        return Err(unsupported("IDENTIFIER() column names"));
                    };
                    added.push(ident);
                }
                // Spark checks the new and the existing names together (`AlterTableAddColumnsCommand`).
                check_column_name_duplication(
                    changed
                        .columns
                        .iter()
                        .map(|c| c.name.as_str())
                        .chain(added.iter().map(|i| i.value.as_str())),
                    env.analysis.conf.case_sensitive,
                )?;
                for ((def, ident), position) in defs.iter().zip(added).zip(positions) {
                    // Spark 4.2.0 runs `FIRST` and `AFTER` on a file table but ignores the position: the
                    // columns are appended in statement order. An `AFTER` column must exist among the table's
                    // columns and the ones added before it (`AlterTableAddColumnsCommand`).
                    if let Some(ChangeColumnAction::After(ColumnName::Ident(after))) = position {
                        let same = |c: &str| {
                            if env.analysis.conf.case_sensitive {
                                c == after.value
                            } else {
                                c.eq_ignore_ascii_case(&after.value)
                            }
                        };
                        if !changed.columns.iter().any(|c| same(&c.name)) {
                            return Err(krishiv_common::error::FieldNotFound {
                                // Spark names the column being added, not the `AFTER` target.
                                field_name: format!("`{}`", ident.value.replace('`', "``")),
                                // Spark lists every column, the partition columns included.
                                fields: changed
                                    .columns
                                    .iter()
                                    .map(|c| c.name.as_str())
                                    .collect::<Vec<_>>()
                                    .join(", "),
                            }
                            .into());
                        }
                    }
                    // Spark alters the data schema: new columns go before the partition columns.
                    let at = changed.data_columns().count();
                    // Existing files have no such column: it reads as NULL.
                    // A table `DEFAULT COLLATION` applies to the new string column too.
                    let spec = match changed.collation.filter(|c| !c.is_utf8_binary()) {
                        Some(c) => create::with_default_collation(
                            &def.data_type,
                            &krishiv_sql::ast::ObjectName {
                                parts: vec![krishiv_sql::ast::Ident {
                                    value: c.name(),
                                    quoted: false,
                                    span: Default::default(),
                                }],
                                span: Default::default(),
                            },
                        ),
                        None => def.data_type.clone(),
                    };
                    // Spark checks the resolved type: a table default can collate a map key.
                    crate::collation_defaults::refuse_collated_map_key(
                        &spec.without_char_varchar().to_data_type()?,
                    )?;
                    let column = StoreColumn::declared(
                        ident.value.clone(),
                        &spec,
                        None,
                        def.comment.clone(),
                    )?;
                    changed.columns.insert(at, column);
                }
            }
            AlterTableAction::ChangeColumn {
                name: column,
                action,
                ..
            } => {
                let change = match action {
                    ChangeColumnAction::Type(t) => {
                        let (ty, declared) = t.to_column_type()?;
                        ColumnChange::Type(ty, declared)
                    }
                    ChangeColumnAction::Comment(c) => ColumnChange::Comment(Some(c.clone())),
                    ChangeColumnAction::First | ChangeColumnAction::After(_) => {
                        ColumnChange::Position
                    }
                    ChangeColumnAction::SetNotNull | ChangeColumnAction::DropNotNull => {
                        ColumnChange::Nullability
                    }
                    _ => return Err(unsupported("this CHANGE COLUMN")),
                };
                self.change_column(&mut changed, column, change, &env)?;
            }
            AlterTableAction::AlterColumn {
                name: column,
                action,
                ..
            } => {
                let change = match action {
                    AlterColumnAction::Comment(c) => ColumnChange::Comment(Some(c.clone())),
                    AlterColumnAction::SetNotNull | AlterColumnAction::DropNotNull => {
                        ColumnChange::Nullability
                    }
                    AlterColumnAction::DropDefault => ColumnChange::DropDefault,
                    _ => return Err(unsupported("ALTER COLUMN ... SET DEFAULT")),
                };
                self.change_column(&mut changed, column, change, &env)?;
            }
            AlterTableAction::CommentOnColumns { columns, .. } => {
                // `AlterTableChangeColumnCommentsCommand`: every column is resolved first, then a column
                // named twice is refused.
                let mut resolved = Vec::with_capacity(columns.len());
                for (column, _) in columns {
                    resolved.push(resolve_column(&changed, column, &env)?);
                }
                for (i, at) in resolved.iter().enumerate() {
                    if resolved[..i].contains(at) {
                        return Err(krishiv_common::error::NotSupportedChangeSameColumn {
                            table: name.quoted(),
                            field_name: krishiv_common::names::quote_parts(&[changed.columns[*at]
                                .name
                                .clone()]),
                        }
                        .into());
                    }
                }
                for (column, comment) in columns {
                    self.change_column(
                        &mut changed,
                        column,
                        ColumnChange::Comment(comment.clone()),
                        &env,
                    )?;
                }
            }
            AlterTableAction::RenameColumn { from, .. } => {
                resolve_column(&changed, from, &env)?;
                return Err(table_operation(&name, "RENAME COLUMN"));
            }
            AlterTableAction::DropColumns(columns) => {
                for c in columns {
                    resolve_column(&changed, c, &env)?;
                }
                return Err(table_operation(&name, "DROP COLUMN"));
            }
            AlterTableAction::AddPartition { .. }
            | AlterTableAction::SetPartitionLocation { .. } => {
                changed = self.alter_partitions(&table, &a.action, original).await?;
            }
            // It swaps the catalog entry itself, between its directory move and the statement's end.
            AlterTableAction::RenamePartition { from, to, .. } => {
                self.rename_partition(&table, &name, [from, to], original)
                    .await?;
                return self.empty_frame().await;
            }
            // It swaps the catalog entry itself, between its log commit and its deletes.
            AlterTableAction::DropPartition {
                if_exists, specs, ..
            } => {
                self.drop_partitions(&table, &name, specs, *if_exists, original)
                    .await?;
                return self.empty_frame().await;
            }
            // `ALTER TABLE .. RECOVER PARTITIONS` is `MSCK REPAIR TABLE .. ADD PARTITIONS`.
            AlterTableAction::RecoverPartitions => {
                return self
                    .repair_resolved(&name, "ALTER TABLE RECOVER PARTITIONS", None)
                    .await;
            }
            AlterTableAction::SetTblProperties(props) => {
                // The `comment` property is the table comment (`AlterTableSetPropertiesCommand`); the
                // catalog shows it as `Comment`, not among the properties (Spark 4.2 golden
                // describe-table-after-alter-table).
                for (k, v) in options_of(props, original) {
                    if k == "comment" {
                        changed.comment = Some(v);
                    } else {
                        changed.properties.insert(k, v);
                    }
                }
            }
            AlterTableAction::SetComment(comment) => {
                changed.comment = comment.clone();
            }
            AlterTableAction::UnsetTblProperties { keys, .. } => {
                for key in options_of(keys, original).keys() {
                    changed.properties.remove(key);
                    // Spark keeps the table comment as the `comment` property.
                    if key == "comment" {
                        changed.comment = None;
                    }
                }
            }
            AlterTableAction::SetSerdeProperties(props) => {
                // The storage properties are the table's options (what the reader and writer get):
                // a server-scoped store key in them is `Manage` on the cluster (P3-T067b).
                let props = options_of(props, original);
                self.authorize_store_options(
                    krishiv_sql::StatementClass::Ddl,
                    &self.state.conf.snapshot(),
                    props.keys().map(String::as_str),
                )
                .await?;
                changed.options.extend(props);
            }
            AlterTableAction::RenameTo { name: to, .. } => {
                return self.rename_table(&table, &self.table_name(to, &env)?).await;
            }
            _ => return Err(unsupported("this ALTER TABLE")),
        }
        if !self.state.catalog.store.replace_table(&table, changed) {
            return Err(concurrent_change(&name));
        }
        self.empty_frame().await
    }

    /// `ALTER TABLE ... CHANGE | ALTER COLUMN` on a file-source table (`ResolveSessionCatalog` and
    /// `AlterTableChangeColumnCommand`): only the comment changes, and the default can be dropped; the type
    /// must stay the same, positions and nullability are refused, and partition columns cannot change.
    fn change_column(
        &self,
        table: &mut CatalogTable,
        column: &ColumnName,
        change: ColumnChange,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let at = resolve_column(table, column, env)?;
        let name = TableName {
            namespace: table.namespace.clone(),
            name: table.name.clone(),
            written: String::new(),
            bare: false,
        };
        match change {
            ColumnChange::Position => {
                return Err(table_operation(&name, "ALTER COLUMN ... FIRST | AFTER"));
            }
            ColumnChange::Nullability => {
                return Err(table_operation(&name, "ALTER COLUMN ... SET NOT NULL"));
            }
            _ => {}
        }
        let written = match column {
            ColumnName::Ident(i) => i.value.clone(),
            _ => table.columns[at].name.clone(),
        };
        if table
            .layout
            .partition_columns
            .contains(&table.columns[at].name)
        {
            return Err(krishiv_common::error::CannotAlterPartitionColumn {
                table_name: name.quoted(),
                column_name: format!("`{}`", written.replace('`', "``")),
            }
            .into());
        }
        let current = &mut table.columns[at];
        match change {
            ColumnChange::Type(t, declared)
                if t != current.data_type || declared != current.char_varchar =>
            {
                return Err(current.change_type_error(name.quoted(), &t, declared.as_deref()));
            }
            ColumnChange::Comment(c) => current.comment = c,
            ColumnChange::DropDefault => current.default = None,
            _ => {}
        }
        Ok(())
    }

    /// The table an `ALTER TABLE` changes, and its name: a view is refused (`ALTER VIEW` changes it), as
    /// is a temporary view or a missing table (`table_for_write`). The run's first step, and analyze's.
    pub(super) fn altered_table(
        &self,
        a: &AlterTable,
        env: &QueryEnv,
    ) -> Result<(TableName, Arc<CatalogTable>), KrishivError> {
        let name = self.table_name(&a.table, env)?;
        if self
            .state
            .catalog
            .store
            .table(&name.namespace, &name.name)
            .is_some_and(|t| t.view.is_some())
        {
            if matches!(a.action, AlterTableAction::SetComment(_)) {
                // Spark's error for a view here is not recorded in the goldens yet.
                return Err(unsupported("COMMENT ON TABLE of a view"));
            }
            if let AlterTableAction::CommentOnColumns { list_form, .. } = &a.action {
                return Err(krishiv_common::error::ExpectTableNotViewNoAlternative {
                    operation: if *list_form {
                        "COMMENT ON TABLE ... COLUMN"
                    } else {
                        "COMMENT ON COLUMN"
                    }
                    .to_owned(),
                    view_name: name.quoted(),
                }
                .into());
            }
            let stored = self.state.catalog.store.table(&name.namespace, &name.name);
            let stored_name = stored.as_ref().map(|t| t.name.clone());
            let metric = stored
                .and_then(|t| t.view.as_ref().map(crate::store::ViewDef::is_metric))
                .unwrap_or(false);
            // The partition commands resolve a table by name (`UnresolvedTable`, `AstBuilder`);
            // a metric view there is refused with no alternative (4.2.1 golden).
            let partition_operation = match a.action {
                AlterTableAction::AddPartition { .. } => Some("ALTER TABLE ... ADD PARTITION ..."),
                AlterTableAction::DropPartition { .. } => {
                    Some("ALTER TABLE ... DROP PARTITION ...")
                }
                AlterTableAction::RenamePartition { .. } => {
                    Some("ALTER TABLE ... RENAME TO PARTITION")
                }
                AlterTableAction::RecoverPartitions => Some("ALTER TABLE ... RECOVER PARTITIONS"),
                AlterTableAction::SetLocation(..) if !metric => {
                    Some("ALTER TABLE ... SET LOCATION ...")
                }
                AlterTableAction::AddColumns(..) if !metric => Some("ALTER TABLE ... ADD COLUMNS"),
                _ => None,
            };
            // Spark 4.2.0 refuses these on a plain view the same way (goldens `view_partition_actions`).
            if let Some(operation) = partition_operation {
                return Err(krishiv_common::error::ExpectTableNotViewNoAlternative {
                    operation: operation.to_owned(),
                    view_name: name.quoted(),
                }
                .into());
            }
            // `AlterTableRenameCommand` (`verifyAlterTableType`) names the operation and the view as written,
            // for a plain view too (4.0 to 4.3 goldens `alter_view_rename_plain`).
            let as_written = metric || matches!(a.action, AlterTableAction::RenameTo { .. });
            return Err(krishiv_common::error::ExpectTableNotViewUseAlterView {
                // Spark quotes the operation for a plain view only (4.2.1 goldens).
                operation: if as_written {
                    "ALTER TABLE"
                } else if matches!(a.action, AlterTableAction::SetTblProperties(..)) {
                    "ALTER TABLE ... SET TBLPROPERTIES"
                } else {
                    "`ALTER TABLE`"
                }
                .to_owned(),
                // ... and names a metric view as written, a plain view renamed by its stored name alone
                // (`ddl.scala` passes `tableMetadata.identifier.table`), any other fully qualified.
                view_name: if as_written && !metric {
                    stored_name
                        .map_or_else(|| name.quoted(), |n| format!("`{}`", n.replace('`', "``")))
                } else if as_written {
                    match &a.table {
                        DdlName::Parts(n) => n
                            .parts
                            .iter()
                            .map(|p| format!("`{}`", p.value.replace('`', "``")))
                            .collect::<Vec<_>>()
                            .join("."),
                        _ => format!("`{}`", name.name.replace('`', "``")),
                    }
                } else {
                    name.quoted()
                },
            }
            .into());
        }
        let operation = if let AlterTableAction::CommentOnColumns { list_form, .. } = &a.action {
            if *list_form {
                "COMMENT ON TABLE ... COLUMN"
            } else {
                "COMMENT ON COLUMN"
            }
        } else if matches!(a.action, AlterTableAction::SetComment(_)) {
            "COMMENT ON TABLE"
        } else {
            "ALTER TABLE"
        };
        let table = self.table_for_write(&name, operation, env)?;
        Ok((name, table))
    }

    /// The checks of `ALTER TABLE old RENAME TO new` before anything moves (the run's and analyze's,
    /// `questions.rs`): the new name, in the source's namespace when bare (a table never changes namespace,
    /// Spark 4.2), and not taken.
    pub(super) fn rename_target(
        &self,
        table: &CatalogTable,
        to: &TableName,
    ) -> Result<TableName, KrishivError> {
        let mut to = to.clone();
        if to.bare {
            to.namespace.clone_from(&table.namespace);
        }
        // `SessionCatalog.renameTable` compares the databases before it looks the new one up.
        if to.namespace != table.namespace {
            return Err(self.database_mismatch(&table.namespace, &to.namespace));
        }
        check_new_name(&to.namespace)?;
        check_new_name(&to.name)?;
        self.check_namespace(&to)?;
        if self
            .state
            .catalog
            .store
            .table(&to.namespace, &to.name)
            .is_some()
        {
            return Err(krishiv_common::error::TableOrViewAlreadyExists {
                // Spark's `TableAlreadyExistsException(db, table)`: no catalog.
                relation_name: format!(
                    "`{}`.`{}`",
                    to.namespace.replace('`', "``"),
                    to.name.replace('`', "``")
                ),
            }
            .into());
        }
        Ok(to)
    }

    /// `ALTER TABLE old RENAME TO new`: a managed table's directory moves first, then the metadata; a failure in
    /// between puts the directory back.
    async fn rename_table(
        &self,
        table: &Arc<CatalogTable>,
        to: &TableName,
    ) -> Result<DataFrame, KrishivError> {
        let to = &self.rename_target(table, to)?;
        let store = &self.state.catalog.store;
        let mut renamed = (**table).clone();
        renamed.namespace.clone_from(&to.namespace);
        renamed.name.clone_from(&to.name);
        // The canonical directories moved (to, from), to move back on a failure.
        let mut moved: Option<(PathBuf, PathBuf)> = None;
        if table.managed {
            let warehouse = self.warehouse_dir()?;
            renamed.location = managed_location(&warehouse, &to.namespace, &to.name);
            renamed.root = warehouse;
            // Partitions inside the table's directory move with it.
            for p in &mut renamed.layout.partitions {
                if let Ok(rest) = p.location.strip_prefix(&table.location) {
                    p.location = renamed.location.join(rest);
                }
            }
            // Authorized before any file moves: the source must be deletable and the target creatable.
            // Ordering: the files move first, on the canonical paths checked and verified after the move
            // (`move_checked_dir`, which moves them back if a link was swapped in), then the catalog. If the
            // catalog change fails the files move back. A move back that fails is the one state left where
            // the catalog names an empty location: it is logged at error level with both paths and the
            // statement fails with an internal error; the catalog is never pointed outside the checked paths.
            let source = self.deletable_dir(table).await?;
            self.allow_managed_location(&renamed.namespace, &renamed.name, &renamed.location);
            let target = self
                .authorize_path(&renamed.location, &[Privilege::Create], StatementClass::Ddl)
                .await?;
            let source = source.unwrap_or_else(|| table.location.clone());
            self.move_checked_dir(&source, &target, StatementClass::Ddl)?;
            moved = Some((target.path, source));
        }
        self.state
            .cache
            .invalidate_table(&format!("{}.{}", table.namespace, table.name));
        // The entry read, swapped for the renamed one under one store lock: both names or neither,
        // and no window where a reader finds neither or a restore replaces a newer object.
        let failed = match store.rename_table_entry(table, renamed) {
            Ok(Some(_)) => None,
            Ok(None) => Some(internal(format!(
                "{} was changed by another statement while this one ran; retry",
                quoted(&table.namespace, &table.name)
            ))),
            Err(e) => Some(e),
        };
        if let Some(e) = failed {
            if let Some((target, source)) = moved {
                self.move_back(&target, &source)?;
            }
            return Err(e);
        }
        self.empty_frame().await
    }
}

/// What an `ALTER TABLE ... CHANGE | ALTER COLUMN` asks for.
enum ColumnChange {
    /// The type and the `CHAR(n)` / `VARCHAR(n)` string the new type was written with.
    Type(DataType, Option<String>),
    /// The new comment; `None` removes it.
    Comment(Option<String>),
    Position,
    Nullability,
    DropDefault,
}

fn explicit_key<'a, V: 'a>(
    options: impl IntoIterator<Item = (&'a String, &'a V)>,
    plain: impl Fn(&'a V) -> Option<&'a str>,
) -> Option<&'a str> {
    options
        .into_iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION))
        .and_then(|(_, v)| plain(v))
}

/// The writer of `df` into `table` with `mode` and the write's own idempotency `key` (never the stored options'); into a bucketed table each row goes to its bucket's file.
fn table_writer(
    table: &CatalogTable,
    df: &DataFrame,
    mode: &str,
    key: Option<&str>,
) -> Result<crate::dataframe::DataFrameWriter, KrishivError> {
    let mut writer = df.write().format(&table.provider).mode(mode);
    if let Some(bucket) = &table.layout.bucket {
        writer = writer.for_table_bucket(bucket);
    }
    if table.is_partitioned() {
        writer = writer.partition_by(&table.layout.partition_columns);
    }
    for (k, v) in &table.options {
        // A key stored before this rule would deduplicate every later write.
        if k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION) {
            continue;
        }
        writer = writer.option(k, v);
    }
    if let Some(key) = key {
        writer = writer.option(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION, key);
    }
    // Stored when an admin (or a `Manage` holder) created or altered the table: not asked again.
    Ok(writer.options_are_the_tables())
}

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for `operation` on the table `name`.
fn table_operation(name: &TableName, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: name.quoted(),
        operation: operation.to_owned(),
    }
    .into()
}

/// Where an insert's rows go: the listed columns (empty: all, by position, or by name with `by_name`), and
/// the static partition values of `PARTITION (...)`.
#[derive(Clone, Copy)]
struct InsertTarget<'a> {
    listed: &'a [String],
    by_name: bool,
    overwrite: bool,
    statics: &'a [(String, String)],
    /// Checked through to the rows it would write, not written.
    dry: bool,
    /// The writer's options (`writeTo(..).option(..)`, `saveAsTable`'s): a Delta append reads
    /// `maxRecordsPerFile` from them, a file table's write the idempotency key; `None` for SQL.
    options: Option<&'a BTreeMap<String, OptionValue>>,
    /// The name delta-spark's errors give a Delta table written by path (`` delta.`file:/p` ``);
    /// `None` for a catalog table.
    delta_name: Option<&'a str>,
    /// `options` are a Delta table's write options ([`delta_options`]), as delta-spark reads
    /// those of `saveAsTable` append and `writeTo(..).append()`; `insertInto` reads only
    /// `maxRecordsPerFile` of them (`tests/fixtures/delta-4.4.1/CATALOG-OPTIONS.json`).
    #[cfg_attr(
        not(feature = "delta"),
        expect(dead_code, reason = "read by the Delta write path only")
    )]
    delta_writer_options: bool,
    /// The statement's `INSERT .. WITH (..)` options: a Delta table's write options
    /// ([`delta_options`]); empty for the DataFrame writers.
    #[cfg_attr(
        not(feature = "delta"),
        expect(dead_code, reason = "read by the Delta write path only")
    )]
    sql_options: &'a [(String, String)],
}

/// A clause of a multi-table insert as a single-table one: its query reads `FROM source`, as
/// Spark's `visitMultiInsertQuery` gives each body the shared relation.
fn from_source(source: &krishiv_sql::ast::FromClause, c: &InsertClause) -> InsertClause {
    InsertClause {
        query: Box::new(krishiv_sql::shared_from_query(source, &c.query)),
        ..c.clone()
    }
}

/// The `PARTITIONED BY` column names and `CLUSTERED BY` of a new table.
struct LayoutRequest<'a> {
    partition_by: &'a [String],
    bucket: Option<&'a krishiv_sql::ast::BucketSpec>,
}

/// What [`Session::exec_write_v2`] writes: the table name as written and
/// the builder state of [`DataFrameWriterV2`](crate::DataFrameWriterV2).
/// Tables are managed (the writer has no `LOCATION`).
pub(crate) struct V2WriteSpec {
    /// The table name as written (`t`, `db.t` or `spark_catalog.db.t`).
    pub table: String,
    /// `using`: `None` for `spark.sql.sources.default`.
    pub provider: Option<String>,
    /// `option`/`options`: the table's options and its read options.
    pub options: BTreeMap<String, OptionValue>,
    /// `tableProperty`: the `TBLPROPERTIES`.
    pub properties: BTreeMap<String, String>,
    /// `partitionedBy` columns.
    pub partitioned_by: Vec<String>,
    /// `clusterBy` columns.
    pub cluster_by: Vec<String>,
    /// `bucketBy` and `sortBy` (a `saveAsTable` only).
    pub bucket: Option<krishiv_sql::ast::BucketSpec>,
}

/// `CLUSTERED BY (columns) SORTED BY (sort) INTO buckets BUCKETS` as `bucketBy`/`sortBy` give it.
pub(crate) fn bucket_spec(
    buckets: u64,
    columns: &[String],
    sort: &[String],
) -> krishiv_sql::ast::BucketSpec {
    let ident = |name: &String| krishiv_sql::ast::Ident {
        value: name.clone(),
        quoted: false,
        span: krishiv_sql::ast::Span::default(),
    };
    krishiv_sql::ast::BucketSpec {
        clustered_by: columns.iter().map(ident).collect(),
        sorted_by: sort
            .iter()
            .map(|c| krishiv_sql::ast::OrderedIdent {
                name: ident(c),
                asc: None,
                span: krishiv_sql::ast::Span::default(),
            })
            .collect(),
        buckets,
        span: krishiv_sql::ast::Span::default(),
    }
}

/// What [`Session::exec_write_v2`] does with the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum V2Mode {
    /// Create it; an existing table fails with `TABLE_OR_VIEW_ALREADY_EXISTS`.
    Create,
    /// Replace it (unsupported for file-source tables).
    Replace,
    /// Create or replace it (unsupported for file-source tables).
    CreateOrReplace,
    /// Append the rows to the existing table.
    Append,
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

mod partition_fields;
mod rename;
mod resolve_column;
use crate::catalog::TempRename;
use partition_fields::partition_fields;
use rename::written_view_target;
use resolve_column::resolve_column;
mod provider;
pub(crate) use provider::short_provider;
mod assign;
use assign::{Source, assign, can_store, overflow_in_table_insert};

mod files;
pub(crate) use files::CheckedDir;
mod questions;
use files::remove_dir;
mod location;
mod options;
use location::qualified_namespace_location;
use options::options_of;

#[cfg(test)]
mod tests;

mod namespace_names;
pub(crate) use namespace_names::nested_namespace;
mod owned_directory;
pub(crate) use owned_directory::{OwnedDirectory, OwnedDirectoryError};

#[cfg(test)]
mod owned_directory_tests;

#[cfg(feature = "unstable-ir")]
mod insert_parameters;
mod writes;

mod create;
pub(crate) use create::with_default_collation;
#[cfg(feature = "delta")]
mod delta;
mod metric_view;
#[cfg(feature = "delta")]
pub(crate) use delta::{delta_write_refused, is_delta_table};
#[cfg(feature = "delta")]
mod delta_options;
#[cfg(feature = "delta")]
mod delta_writes;
#[cfg(feature = "delta")]
pub(crate) use delta_writes::{DeltaTarget, delta_source};

mod merge;
mod merge_checks;
mod merge_source;
mod pipeline;
mod row_level;
pub(crate) use row_level::rewrite_files::RewriteArgs;
