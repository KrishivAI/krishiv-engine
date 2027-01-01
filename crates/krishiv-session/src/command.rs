// SPDX-License-Identifier: Apache-2.0
//! `SET`, `RESET`, `CREATE TEMPORARY VIEW`, `DROP VIEW`, `CREATE`/`DROP
//! TEMPORARY FUNCTION` and the session variable commands (`DECLARE`, `SET
//! VARIABLE`, `DROP TEMPORARY VARIABLE`) as [`Session::sql`](crate::Session::sql) runs them: parsing
//! is in `krishiv-sql`, and the session state they touch (configuration,
//! temporary views, variables) is the session's own, through the same APIs
//! every other surface uses.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::StreamExt;
use krishiv_common::config::REGISTRY;
use krishiv_common::error::{
    AssignmentArityMismatch, CreateViewColumnArityMismatchNotEnoughDataColumns,
    CreateViewColumnArityMismatchTooManyDataColumns, CreateViewWithIfNotExistsAndReplace,
    DefaultPlacementInvalid, DuplicateAssignments, DuplicateRoutineParameterNames,
    DuplicateRoutineReturnsColumns, DuplicateVariableNameInsideDeclare, ErrorClass,
    ErrorQueryContext, InvalidDefaultValueSubqueryExpression, InvalidSqlFunctionDataAccess,
    KrishivError, KrishivUnsupportedFeature, RoutineAlreadyExists, RowSubqueryTooManyRows,
    TableOrViewNotFound, TempTableOrViewAlreadyExists, UnresolvedVariable,
    UnsupportedCharOrVarcharAsString, UnsupportedFeatureSetPathWhenDisabled,
    UnsupportedFeatureSetVariableUsingSet, UserDefinedFunctionsCannotReplaceNonSqlUdfWithSqlUdf,
    UserDefinedFunctionsNotAValidDefaultExpression,
    UserDefinedFunctionsNotAValidDefaultParameterPosition,
    UserDefinedFunctionsNotNullOnFunctionParameters,
    UserDefinedFunctionsSqlTableUdfBodyMustBeAQuery, VariableAlreadyExists, VariableNotFound,
};
use krishiv_common::names::check_column_name_duplication;
use krishiv_common::redact::{REDACTED, RedactedSql, is_redacted_setting};
use krishiv_plan::analyzer::{
    FunctionLookup, SqlFunction, SqlParam, TableColumn, VariableValue, variable_name,
};
use krishiv_plan::{
    Expr as PlanExpr, ExprNode, Literal, LogicalPlan, Origin, PlanNode, SubqueryKind,
};
use krishiv_sql::ast::{
    Cache, CacheKind, ColumnDef, ColumnName, CreateFunction, CreateView, DataTypeSpec, DdlName,
    DeclareVariable, DropVariable, FunctionBodyKind, FunctionReturnsKind, Ident, ObjectName,
    Refresh, RefreshKind, Reset, Set, SetKind, SetVariable, SetVariableKind, Span, SqlDataAccess,
    TimeZone,
};
use krishiv_types::DataType;

use self::cache_level::quoted_name;
use self::default_row::{default_row_query, row_query_has_embedded_default};
use crate::analyze::command_schema as cols;
pub(crate) use crate::arrow_values::{arrow_field_value, arrow_value, declared_value};
use crate::catalog::{TempTable, ViewBinding};
use crate::catalog::{is_unwritable_view_name, reserved_temp_view_name};
use crate::column::Column;
use crate::conf::{RuntimeConf, shown};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::sql_functions::Entry;
use crate::store::{CatalogStore, StoredFunction};
use crate::variables::{
    DECLARE_SEARCH_PATH, StoredVariable, quote_name, quote_normalized, variable_key,
};

/// What `SET key` shows for a key with no value, as in Spark.
const UNDEFINED: &str = "<undefined>";

/// The configuration key `SET TIME ZONE` sets and shows, as in Spark.
const TIME_ZONE_KEY: &str = "spark.sql.session.timeZone";

impl Session {
    /// Runs `SET`, `SET -v`, `SET key` or `SET key = value` as Spark's
    /// `spark.sql` does: setting a key goes through the session
    /// configuration, so validation and error classes are its own, and the
    /// result is a frame of string `key` and `value` columns (`SET -v`
    /// adds `meaning` and `Since version`).
    pub(crate) async fn exec_set(
        &self,
        s: &Set,
        text: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        match &s.kind {
            SetKind::All => {
                // Every explicitly set key (the frame sorts by key).
                let rows = self.state.conf.explicit_entries();
                self.string_frame(
                    cols::SET,
                    rows.into_iter()
                        .map(|(key, value)| {
                            let value = shown(&key, value);
                            vec![Some(key), Some(value)]
                        })
                        .collect(),
                )
                .await
            }
            SetKind::Verbose => {
                // Every registered entry with its meaning and version (the
                // frame sorts by key). Unregistered keys are not listed, as
                // in Spark.
                let rows: Vec<Vec<Option<String>>> = REGISTRY
                    .iter()
                    .map(|entry| {
                        let value = self
                            .state
                            .conf
                            .value(entry.key)
                            .map(|v| {
                                // Spark's `SET -v` hides nothing; a registered key that holds
                                // a secret (`krishiv.access.external.token`) is hidden here.
                                if is_redacted_setting(entry.key, Some(&v)) {
                                    REDACTED.to_owned()
                                } else {
                                    v
                                }
                            })
                            .unwrap_or_else(|| UNDEFINED.to_owned());
                        vec![
                            Some(entry.key.to_owned()),
                            Some(value),
                            Some(entry.doc.to_owned()),
                            Some(entry.version_added.to_owned()),
                        ]
                    })
                    .collect();
                self.string_frame(cols::SET_VERBOSE, rows).await
            }
            SetKind::Show { key, .. } => {
                // A key Spark registers and Krishiv does not shows Spark's default (SV-3).
                let value = match RuntimeConf::new(Arc::clone(&self.state.conf)).get_as_spark(key) {
                    crate::conf::SparkConfValue::Value(v) => v,
                    other => match other.into_error() {
                        Some(e) => return Err(e),
                        None => UNDEFINED.to_owned(),
                    },
                };
                let value = shown(key, value);
                self.string_frame(cols::SET, vec![vec![Some(key.clone()), Some(value)]])
                    .await
            }
            SetKind::Assign {
                key,
                value,
                key_span,
                ..
            } => {
                // A variable is never set with `SET`: `v`, `session.v` and
                // `system.session.v` name the variable `v` when it exists,
                // as in Spark (a backquoted key is one part, whatever dots
                // it holds).
                if let Some(parts) = assign_variable_parts(key, *key_span, text)
                    && let Some(variable) = parts.last()
                    && self.state.variables.get(&variable.to_lowercase()).is_some()
                {
                    return Err(UnsupportedFeatureSetVariableUsingSet {
                        variable_name: parts
                            .iter()
                            .map(|p| format!("`{}`", p.replace('`', "``")))
                            .collect::<Vec<_>>()
                            .join("."),
                    }
                    .into());
                }
                // `SET hivevar:name = v` stores `name`, which `${name}` reads
                // (Spark's `SetCommand.VariableName`); the row shows the key
                // as written. `hiveconf:` and other prefixes stay in the key.
                let stored = key
                    .strip_prefix("hivevar:")
                    .filter(|name| !name.is_empty())
                    .unwrap_or(key);
                self.authorize_set_key(stored).await?;
                // The assignment sets through the session configuration,
                // so validation and error classes are its own; the row
                // shows the value as written, as in Spark.
                self.conf().set(stored, value)?;
                self.string_frame(
                    cols::SET,
                    vec![vec![Some(key.clone()), Some(value.clone())]],
                )
                .await
            }
            SetKind::TimeZone { zone, .. } => {
                // `SET TIME ZONE` sets the session time zone and shows it,
                // as in Spark.
                let value = match zone {
                    TimeZone::Local => self.state.conf.local_zone().to_owned(),
                    TimeZone::Named(zone) => zone.clone(),
                    _ => {
                        return Err(crate::session::internal(
                            "unknown SET TIME ZONE form".to_owned(),
                        ));
                    }
                };
                self.conf().set(TIME_ZONE_KEY, &value)?;
                self.string_frame(
                    cols::SET,
                    vec![vec![Some(TIME_ZONE_KEY.to_owned()), Some(value)]],
                )
                .await
            }
            SetKind::Path { elements } => {
                let config = self.state.conf.snapshot();
                let enabled = config
                    .get(&krishiv_common::config::SQL_PATH_ENABLED)
                    .is_some_and(|v| v.to_string() == "true");
                if !enabled {
                    return Err(UnsupportedFeatureSetPathWhenDisabled {
                        config: "spark.sql.path.enabled".to_owned(),
                    }
                    .into());
                }
                let default_conf = config
                    .get(&krishiv_common::config::SQL_DEFAULT_PATH)
                    .map(ToString::to_string)
                    .unwrap_or_default();
                let current = self.state.catalog.current_position();
                let live = self
                    .state
                    .catalog
                    .stored_path()
                    .unwrap_or_else(|| crate::sql_path::default_entries(&default_conf));
                let entries = crate::sql_path::expand(elements, &live, &default_conf, &current)?;
                self.state.catalog.set_path(entries);
                self.empty_frame().await
            }
            // Later `SET` forms.
            _ => Err(crate::session::internal("unknown SET form".to_owned())),
        }
    }

    /// Runs `RESET` (every key the session set back to what the session
    /// was built with) or `RESET key`, returning an empty frame as in
    /// Spark.
    pub(crate) async fn exec_reset(&self, r: &Reset) -> Result<DataFrame, KrishivError> {
        match &r.key {
            None => self.state.conf.reset(), // every key it set passed `SET`'s check
            Some(key) => self.unset_key(key).await?,
        }
        self.empty_frame().await
    }

    /// Runs `CREATE [OR REPLACE] TEMPORARY VIEW name [(columns)] AS
    /// query`: a view that reads itself (through `OR REPLACE`) fails when
    /// it is created with `RECURSIVE_VIEW`, as in Spark; otherwise the
    /// view's query is analyzed now, so its errors come first. The query
    /// lowers with a source id of its own, so errors raised while a later
    /// query expands the view point into the view's text, not the outer
    /// statement's. Returns an empty frame as in Spark.
    ///
    /// # Errors
    /// `KRISHIV_RESERVED_TEMP_VIEW_NAME` when `name` starts with the
    /// reserved snapshot prefix `` `__krishiv_snapshot_` `` or the cache
    /// prefix `` `__krishiv_cache_` `` (in any letter case), which queries
    /// cannot spell either.
    pub(crate) async fn exec_create_view(
        &self,
        v: &CreateView,
        original: &str,
        ids: &[Span],
    ) -> Result<DataFrame, KrishivError> {
        self.create_temp_view(v, false, ids, Some(original)).await
    }

    /// `CREATE [OR REPLACE] [GLOBAL] TEMPORARY VIEW`: a global view lives in `global_temp`.
    pub(crate) async fn create_temp_view(
        &self,
        v: &CreateView,
        global: bool,
        ids: &[Span],
        original: Option<&str>,
    ) -> Result<DataFrame, KrishivError> {
        let key = if global {
            crate::catalog::global_key(&v.name.value)
        } else {
            v.name.value.clone()
        };
        let shown = if global {
            crate::catalog::taken_global_name(
                &v.name.value,
                self.query_env().analysis.conf.case_sensitive,
            )
        } else {
            quote(&v.name.value)
        };
        if is_unwritable_view_name(&v.name.value) {
            return Err(reserved_temp_view_name(&v.name.value));
        }
        if v.or_replace && v.if_not_exists {
            return Err(CreateViewWithIfNotExistsAndReplace {
                view_name: quote(&v.name.value),
            }
            .into());
        }
        let mut env = self.query_env();
        // The view's `DEFAULT COLLATION`: its query analyses under it, and it is kept with the view.
        let collation = match &v.collation {
            Some(c) => krishiv_types::Collation::parse(&c.value)?,
            None => krishiv_types::Collation::UTF8_BINARY,
        };
        env.analysis.conf.default_collation = collation;
        if !v.or_replace
            && self
                .state
                .catalog
                .exists(&key, env.analysis.conf.case_sensitive)
        {
            return Err(TempTableOrViewAlreadyExists {
                relation_name: shown.clone(),
            }
            .into());
        }
        let plan = krishiv_sql::lower_identified(&v.query, self.next_source_id(), false, ids)
            .map_err(|e| e.error)?;
        crate::catalog::check_view_cycle(
            &self.state.catalog,
            &key,
            plan.root(),
            env.analysis.conf.case_sensitive,
            self.session_qualifier(),
        )?;
        // Taken before the analysis: what the view's names mean is what they mean now.
        let binding = ViewBinding::capture(
            &self.state.catalog,
            plan.root(),
            env.analysis.conf.case_sensitive,
            env.sql_functions
                .called_temporaries(plan.root(), self.state.profile),
            self.catalog_names(),
        );
        let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        let case_sensitive = env.analysis.conf.case_sensitive;
        let analysis = df.analyzed_in(env.clone()).await?;
        env.catalog
            .check_reference_options(analysis.analyzed.plan.root())?;
        // With the views it reads inlined: the read may be in one of them. After the analysis, which authorizes.
        if collation != krishiv_types::Collation::UTF8_BINARY {
            let expanded = self.expand_plan(plan.root(), &env).await?;
            crate::lerobot::refuse_in_views(std::iter::once(&expanded.plan))?;
        }
        let output: Vec<String> =
            crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?
                .output
                .iter()
                .map(|c| c.name.clone())
                .collect();
        let mut columns: Vec<TableColumn> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect();
        if !v.columns.is_empty() {
            let declared: Vec<String> = v.columns.iter().map(|c| c.name.value.clone()).collect();
            match declared.len().cmp(&columns.len()) {
                Ordering::Greater => {
                    return Err(CreateViewColumnArityMismatchNotEnoughDataColumns {
                        view_name: quote(&v.name.value),
                        view_columns: list(&declared),
                        data_columns: list(&output),
                    }
                    .into());
                }
                Ordering::Less => {
                    return Err(CreateViewColumnArityMismatchTooManyDataColumns {
                        view_name: quote(&v.name.value),
                        view_columns: list(&declared),
                        data_columns: list(&output),
                    }
                    .into());
                }
                Ordering::Equal => {}
            }
            for (column, name) in columns.iter_mut().zip(&declared) {
                name.clone_into(&mut column.name);
            }
        }
        // Spark reports a repeated view column with `COLUMN_ALREADY_EXISTS`
        // (its view path checks field names with
        // `SchemaUtils.checkColumnNameDuplication`): after the aliases are
        // applied, so both a duplicated alias list and duplicate output
        // names fail, ignoring case unless `case_sensitive` (then the
        // repeated name is reported as written, else in lower case, as in
        // Spark 4.2 and as [`unique_columns`](crate::session) reports it
        // for writes).
        unique_view_columns(&columns, case_sensitive)?;
        // A comment in the column list replaces the one of the column under it; a column listed without one
        // keeps it (Spark's view alias carries `explicitMetadata` only for a written comment,
        // `column-comments/probe5.out`).
        let plan = if v.columns.iter().any(|c| c.comment.is_some()) {
            let names: Vec<String> = v.columns.iter().map(|c| c.name.value.clone()).collect();
            let exprs = v
                .columns
                .iter()
                .map(|c| {
                    let comment = c.comment.clone().map(Some);
                    crate::view_schema::read_column(&c.name.value, None, comment, &c.name.value)
                })
                .collect();
            let input = crate::view_schema::rename_by_position(
                Arc::clone(&df.plan),
                &v.name.value,
                names,
                krishiv_plan::Origin::UNKNOWN,
            );
            Arc::new(LogicalPlan::new(PlanNode::Project { input, exprs }))
        } else {
            Arc::clone(&df.plan)
        };
        let table = TempTable::sql_view(
            plan,
            columns,
            original
                .and_then(|o| o.get(v.query.span.start..v.query.span.end))
                .map(str::to_owned),
            collation,
        )
        .bound(binding);
        if v.or_replace {
            self.state.catalog.put(&key, table, case_sensitive);
        } else if !self.state.catalog.put_new(&key, table, case_sensitive) {
            // Another statement created the name while this one analyzed its query.
            return Err(TempTableOrViewAlreadyExists {
                relation_name: shown,
            }
            .into());
        }
        self.state.cache.forget_view(&v.name.value, case_sensitive);
        self.empty_frame().await
    }

    /// The name the cache knows the table `parts` by: a temporary view or table by its name, a
    /// permanent table as `namespace.name`. `None` when there is no such relation.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a permanent table's name while a declared catalog is
    /// current ([`Session::refuse_declared_current`]); [`Session::refuse_nested_name`]'s.
    fn cache_key(&self, parts: &[String]) -> Result<Option<String>, KrishivError> {
        let env = self.query_env();
        let case_sensitive = env.analysis.conf.case_sensitive;
        let fold = |s: &str| {
            if case_sensitive {
                s.to_owned()
            } else {
                krishiv_types::fold_name(s)
            }
        };
        let store = &self.state.catalog.store;
        if let Some(view) = self.session_view(parts) {
            return Ok(Some(view.clone()));
        }
        self.refuse_nested_name(parts)?;
        match parts {
            [only] => {
                if self.state.catalog.exists(only, case_sensitive) {
                    return Ok(Some(only.clone()));
                }
                self.refuse_declared_current()?;
                let Ok(namespace) = self.stored_namespace() else {
                    return Ok(None);
                };
                Ok(store
                    .table(&namespace, &fold(only))
                    .map(|_| format!("{namespace}.{}", fold(only))))
            }
            [namespace, name]
                if namespace.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
                    && self
                        .state
                        .catalog
                        .exists(&crate::catalog::global_key(name), case_sensitive) =>
            {
                // The cache records a view by the last part of the name it was read by.
                Ok(Some(name.clone()))
            }
            [namespace, name] => {
                if !namespace.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) {
                    self.refuse_declared_current()?;
                }
                if self.stored_namespace().is_err() {
                    return Ok(None);
                }
                Ok(store
                    .table(&fold(namespace), &fold(name))
                    .map(|_| format!("{}.{}", fold(namespace), fold(name))))
            }
            // `spark_catalog.ns.t`: the embedded table, whatever catalog is current.
            [catalog, namespace, name] if catalog.eq_ignore_ascii_case(crate::catalog::CATALOG) => {
                Ok(store
                    .table(&fold(namespace), &fold(name))
                    .map(|_| format!("{}.{}", fold(namespace), fold(name))))
            }
            _ => Ok(None),
        }
    }

    /// Runs `CACHE [LAZY] TABLE name [AS query]`, `CLEAR CACHE` and `UNCACHE TABLE [IF EXISTS] name`,
    /// all returning an empty frame as in Spark. `CACHE TABLE` registers the relation at the level
    /// of its `storageLevel` option and reads it once into the cache (`LAZY` only registers); with
    /// `AS query` it first creates the temporary view `name`.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` for `CACHE TABLE` of a missing table and for `UNCACHE TABLE` of one
    /// without `IF EXISTS`; `KRISHIV_INVALID_STORAGE_LEVEL` for an unknown storage level;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a dynamic table name or a `storageLevel` that is no string,
    /// number or boolean.
    pub(crate) async fn exec_cache(
        &self,
        c: &Cache,
        original: &str,
        ids: &[Span],
    ) -> Result<DataFrame, KrishivError> {
        match &c.kind {
            CacheKind::Clear => {
                self.clear_cache();
            }
            CacheKind::Uncache {
                if_exists, name, ..
            } => {
                let Some(parts) = ddl_table_parts(name) else {
                    return Err(KrishivUnsupportedFeature {
                        feature: "UNCACHE TABLE with a dynamic table name".to_owned(),
                    }
                    .into());
                };
                if self.session_view(&parts).is_none() {
                    self.refuse_system_table(&parts, true)?;
                }
                if let Some(key) = self.cache_key(&parts)? {
                    self.uncache_table(&key);
                } else if !if_exists {
                    return Err(table_not_found(&parts, self.search_path()));
                }
            }
            CacheKind::Cache {
                lazy,
                name,
                query,
                options,
                ..
            } => {
                // The options are never resolved: a `secret(..)` value would be kept as its text.
                crate::access::refuse_secret_options(options, original)?;
                let Some(parts) = ddl_table_parts(name) else {
                    return Err(KrishivUnsupportedFeature {
                        feature: "CACHE TABLE with a dynamic table name".to_owned(),
                    }
                    .into());
                };
                // Before the view is made: Spark refuses an unknown level without one.
                let level = match self.cache_level_of(options) {
                    Ok(level) => level,
                    Err(error) => {
                        // Spark resolves what it caches first, so a missing table is reported.
                        if let Some(q) = query {
                            let body = original.get(q.span.start..q.span.end).unwrap_or_default();
                            let spans = crate::identifier_clause::spans_within(ids, q.span);
                            Box::pin(self.sql_here_spanned(body, spans))
                                .await?
                                .analysis()
                                .await?;
                        } else {
                            self.table(&quoted_name(&parts)).analysis().await?;
                        }
                        return Err(error);
                    }
                };
                // `CACHE TABLE t AS query` first makes the temporary view `t`.
                if let Some(q) = query {
                    let [view] = parts.as_slice() else {
                        return Err(table_not_found(&parts, self.search_path()));
                    };
                    let body = original.get(q.span.start..q.span.end).unwrap_or_default();
                    let prefix = format!("CREATE TEMPORARY VIEW `{}` AS ", view.replace('`', "``"));
                    // The body's substituted `IDENTIFIER(..)` names, at their place in `create`.
                    let spans = crate::identifier_clause::spans_within(ids, q.span)
                        .into_iter()
                        .map(|s| Span::new(s.start + prefix.len(), s.end + prefix.len()))
                        .collect();
                    let create = format!("{prefix}{body}");
                    Box::pin(self.sql_here_spanned(&create, spans)).await?;
                }
                // Registered at once (`is_cached` answers from the call on); `LAZY` stops there,
                // else one `count()` reads every batch into the cache without keeping the rows.
                let rule = self.state.profile.name_rule();
                let label = parts
                    .iter()
                    .map(|p| krishiv_common::names::quote_if_needed(p, rule))
                    .collect::<Vec<_>>()
                    .join(".");
                let frame = self
                    .table(&quoted_name(&parts))
                    .persist_as(level, Some(&label));
                // Spark plans the relation itself, `LAZY` too (`cacheQuery` builds the in-memory
                // relation's physical plan at registration): a metric-view read no aggregate
                // rewrote fails there (the count's own aggregate would rewrite it).
                let filled = match frame.analysis().await {
                    Ok(a) => {
                        let root = a.analyzed.plan.root();
                        // A stream is refused here for `CACHE LAZY TABLE` too, as Spark refuses it.
                        match krishiv_plan::analyzer::refuse_unplannable(root)
                            .and_then(|()| Ok(krishiv_plan::analyzer::check_batch(root)?))
                        {
                            Ok(()) if *lazy => frame.is_cached().await.map(drop),
                            Ok(()) => frame.clone().internal().count().await.map(drop),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                };
                if let Err(error) = filled {
                    // A failed `CACHE TABLE` leaves nothing cached, nor the view `AS query` made.
                    let _ = frame.unpersist().await;
                    if let (Some(_), [view]) = (query, parts.as_slice()) {
                        let _ = self.drop_temp_view(view);
                    }
                    return Err(error);
                }
            }
            _ => {
                return Err(crate::session::internal("unknown CACHE form".to_owned()));
            }
        }
        self.empty_frame().await
    }

    /// Runs `REFRESH TABLE name`, `REFRESH FUNCTION name` and `REFRESH
    /// path`: all drop the cached relations they cover and return an empty
    /// frame. Refreshing a function only refuses (functions hold no cache,
    /// [`Session::refresh_function`]); refreshing a path never fails for a
    /// missing one.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` for `REFRESH TABLE` of a missing table;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a dynamic `IDENTIFIER(...)` name.
    pub(crate) async fn exec_refresh(&self, r: &Refresh) -> Result<DataFrame, KrishivError> {
        match &r.kind {
            RefreshKind::Table { name, .. } => {
                let Some(parts) = ddl_table_parts(name) else {
                    return Err(KrishivUnsupportedFeature {
                        feature: "REFRESH TABLE with a dynamic table name".to_owned(),
                    }
                    .into());
                };
                // A declared catalog's table (design P3-T067 §3.5): its metadata cache entry goes
                // and the catalog's epoch moves, so frames and plans reading it analyze again.
                if let [catalog, _, _, ..] = parts.as_slice()
                    && let Some(built) = self.declared_catalogs().built(catalog)
                {
                    let (built, caller) = built?;
                    let id = krishiv_plan::analyzer::TableIdent {
                        catalog: catalog.clone(),
                        namespace: parts[1..parts.len() - 1].to_vec(),
                        name: parts[parts.len() - 1].clone(),
                    };
                    if !built.refresh(&caller, &id).await? {
                        return Err(table_not_found(&parts, self.search_path()));
                    }
                    return self.empty_frame().await;
                }
                if self.session_view(&parts).is_none() {
                    self.refuse_system_table(&parts, false)?;
                }
                let Some(key) = self.cache_key(&parts)? else {
                    return Err(table_not_found(&parts, self.search_path()));
                };
                self.refresh_table(&key);
            }
            RefreshKind::Function { name, .. } => {
                if let DdlName::Parts(name) = name {
                    self.refresh_function(name).await?;
                }
            }
            #[cfg(feature = "delta")]
            RefreshKind::MaterializedView { name, full, .. } => {
                // Only a view Krishiv recorded is refreshed; every other name stays refused.
                let refreshed = match ddl_table_parts(name) {
                    Some(parts) => self.refresh_materialized_view(&parts, *full).await?,
                    None => false,
                };
                if !refreshed {
                    return Err(unsupported("REFRESH MATERIALIZED VIEW"));
                }
            }
            #[cfg(not(feature = "delta"))]
            RefreshKind::MaterializedView { .. } => {
                return Err(unsupported("REFRESH MATERIALIZED VIEW"));
            }
            RefreshKind::Path { .. } => {
                self.refresh_files();
                // As REFRESH TABLE: the key counts' answers are counted again.
                self.state.io.key_facts().clear();
            }
            _ => {
                return Err(crate::session::internal("unknown REFRESH form".to_owned()));
            }
        }
        self.empty_frame().await
    }

    /// Runs `DECLARE [OR REPLACE] [VARIABLE | VAR] name [, ...] [type]
    /// [{DEFAULT | =} expr]`: every name resolves on the declare search
    /// path, duplicates and (without `OR REPLACE`) existing variables
    /// fail, the default is evaluated by running a one-row query through
    /// the normal pipeline and cast to the declared type, and all names
    /// share the value. Returns Spark's empty result shape.
    pub(crate) async fn exec_declare(
        &self,
        v: &DeclareVariable,
        original: &str,
        text: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        let mut keys = Vec::with_capacity(v.names.len());
        for name in &v.names {
            let Some(key) = variable_key(name) else {
                return Err(unresolved_variable(name, DECLARE_SEARCH_PATH, text));
            };
            keys.push(key);
        }
        let mut seen = HashSet::new();
        for key in &keys {
            if !seen.insert(key) {
                return Err(DuplicateVariableNameInsideDeclare {
                    variable_name: quote_normalized(key),
                }
                .into());
            }
        }
        if !v.or_replace {
            for key in &keys {
                if self.state.variables.get(key).is_some() {
                    return Err(VariableAlreadyExists {
                        variable_name: quote_normalized(key),
                    }
                    .into());
                }
            }
        }
        let declared = v
            .data_type
            .as_ref()
            .map(DataTypeSpec::to_data_type)
            .transpose()?;
        let (data_type, value, default_query) = match (&declared, &v.default) {
            (_, None) => match declared {
                Some(t) => (t.clone(), Literal::Null(Some(t)).into(), None),
                None => (DataType::Null, Literal::Null(None).into(), None),
            },
            (declared, Some(default)) => {
                if contains_subquery(default) {
                    return Err(InvalidDefaultValueSubqueryExpression {
                        col_name: quote_normalized(&keys[0]),
                        default_value: text
                            .fragment(default.span.start..default.span.end)
                            .to_owned(),
                        statement: "DECLARE VARIABLE".to_owned(),
                    }
                    .into());
                }
                let slice = original
                    .get(default.span.start..default.span.end)
                    .unwrap_or_default();
                let sql = match declared {
                    Some(t) => padded_select(
                        "SELECT CAST(",
                        slice,
                        default.span.start,
                        &format!(" AS {})", t),
                    ),
                    None => padded_select("SELECT ", slice, default.span.start, ""),
                };
                let (inferred, value) =
                    self.eval_variable(&sql, text, v.span, default.span).await?;
                let data_type = declared.clone().unwrap_or(inferred);
                (data_type, value, Some(sql))
            }
        };
        for key in keys {
            self.state.variables.put(
                key,
                StoredVariable {
                    data_type: data_type.clone(),
                    value: value.clone(),
                    default_query: default_query.clone(),
                },
            );
        }
        self.empty_frame().await
    }

    /// Runs `SET VAR[IABLE] v = expr [, ...]` or `SET VAR[IABLE] (v, ...)
    /// = (query)`: every name resolves on the resolve search path, all
    /// right-hand sides are evaluated before any is assigned, a row query
    /// assigns its single row (no rows assign NULL) and `DEFAULT` reads
    /// the variable's default. Returns Spark's empty result shape.
    /// Evaluate-then-assign spans no lock: concurrent writers must be
    /// externally synchronized.
    pub(crate) async fn exec_set_variable(
        &self,
        v: &SetVariable,
        original: &str,
        text: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        match &v.kind {
            SetVariableKind::Single { assignments } => {
                let mut keys = Vec::with_capacity(assignments.len());
                for a in assignments {
                    let Some(key) = variable_key(&a.name) else {
                        return Err(unresolved_variable(&a.name, &self.search_path(), text));
                    };
                    keys.push(key);
                }
                duplicate_targets(&keys)?;
                let mut stored = Vec::with_capacity(keys.len());
                for key in &keys {
                    let Some(var) = self.state.variables.get(key) else {
                        return Err(VariableNotFound {
                            variable_name: quote_normalized(key),
                        }
                        .into());
                    };
                    stored.push(var);
                }
                let has_default_var = self.state.variables.get("default").is_some();
                let mut pending = Vec::with_capacity(keys.len());
                for ((key, var), a) in keys.iter().zip(&stored).zip(assignments) {
                    let value = if is_bare_default(&a.value) && !has_default_var {
                        match &var.default_query {
                            Some(query) => {
                                let (_, value) = self
                                    .eval_variable(query, text, v.span, a.value.span)
                                    .await?;
                                value
                            }
                            None => Literal::Null(Some(var.data_type.clone())).into(),
                        }
                    } else {
                        if contains_default(&a.value) && !has_default_var {
                            return Err(DefaultPlacementInvalid {}.into());
                        }
                        let slice = original
                            .get(a.value.span.start..a.value.span.end)
                            .unwrap_or_default();
                        let sql = padded_select(
                            "SELECT CAST(",
                            slice,
                            a.value.span.start,
                            &format!(" AS {})", var.data_type.simple_string()),
                        );
                        let (_, value) =
                            self.eval_variable(&sql, text, v.span, a.value.span).await?;
                        value
                    };
                    pending.push((key.clone(), var.clone(), value));
                }
                for (key, var, value) in pending {
                    self.state.variables.put(
                        key,
                        StoredVariable {
                            data_type: var.data_type,
                            value,
                            default_query: var.default_query,
                        },
                    );
                }
                self.empty_frame().await
            }
            SetVariableKind::Row { targets, query } => {
                let mut keys = Vec::with_capacity(targets.len());
                for name in targets {
                    let Some(key) = variable_key(name) else {
                        return Err(unresolved_variable(name, &self.search_path(), text));
                    };
                    keys.push(key);
                }
                duplicate_targets(&keys)?;
                let mut stored = Vec::with_capacity(keys.len());
                for key in &keys {
                    let Some(var) = self.state.variables.get(key) else {
                        return Err(VariableNotFound {
                            variable_name: quote_normalized(key),
                        }
                        .into());
                    };
                    stored.push(var);
                }
                // The row query's static output: the arity check needs it
                // even when the query returns no rows.
                let inner = original
                    .get(query.span.start..query.span.end)
                    .unwrap_or_default();
                let mut inner_sql = padded_select("", inner, query.span.start, "");
                let mut first = self.analyze_variable_query(&inner_sql).await;
                // A bare `DEFAULT` that is no column of the query reads the target's default.
                if let Err(e) = &first
                    && e.error_class().name().starts_with("UNRESOLVED_COLUMN")
                {
                    // An embedded `DEFAULT` is invalid even beside a bare one (which would read the default).
                    if row_query_has_embedded_default(query, keys.len())
                        && !self.star_row_is_wider(query, inner, keys.len()).await
                        && self.default_is_unresolved(query, inner).await
                    {
                        return Err(DefaultPlacementInvalid {}.into());
                    }
                    if let Some(rewritten) = default_row_query(query, inner, &stored) {
                        inner_sql = padded_select("", &rewritten, query.span.start, "");
                        first = self.analyze_variable_query(&inner_sql).await;
                    }
                }
                let inner_analysis =
                    first.map_err(|e| map_variable_error(e, text, v.span, query.span))?;
                let width = inner_analysis.analyzed.output.len();
                if width != targets.len() {
                    return Err(AssignmentArityMismatch {
                        num_target: targets.len().to_string(),
                        num_expr: width.to_string(),
                    }
                    .into());
                }
                // Spark's shape (`ResolveSetVariable`): the casts to the targets' types are part of the
                // analyzed plan, over the row query and under `LIMIT 2`. A cast that does not analyze
                // fails whatever the row count; one that fails on a row that is read fails before the
                // row count is looked at. The assignment is one listed run.
                // Known divergence: only the rows under the limit are cast here. Spark 4.2 folds the
                // casts into a local relation before the limit (`ConvertToLocalRelation`), so an
                // unsorted `VALUES ('1'), ('2'), ('x')` is `CAST_INVALID_INPUT` there and
                // `ROW_SUBQUERY_TOO_MANY_ROWS` here.
                let prefix = format!(
                    "SELECT {} FROM (",
                    stored
                        .iter()
                        .enumerate()
                        .map(|(i, var)| format!(
                            "CAST(q._c{i} AS {}) AS _c{i}",
                            var.data_type.simple_string()
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                let aliases = (0..stored.len())
                    .map(|i| format!("_c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let wrapper = format!("{prefix}{inner_sql}) AS q({aliases}) LIMIT 2");
                let analysis = self
                    .analyze_variable_query(&wrapper)
                    .await
                    .map_err(|e| map_variable_error(e, text, v.span, query.span))?;
                let values = self
                    .run_analyzed_variable_query(&analysis)
                    .await
                    .map_err(|e| map_variable_error(e, text, v.span, query.span))?;
                let total: usize = values.iter().map(RecordBatch::num_rows).sum();
                if total > 1 {
                    return Err(RowSubqueryTooManyRows {}.into());
                }
                if total == 0 {
                    for (key, var) in keys.iter().zip(&stored) {
                        self.state.variables.put(
                            key.clone(),
                            StoredVariable {
                                data_type: var.data_type.clone(),
                                value: Literal::Null(Some(var.data_type.clone())).into(),
                                default_query: var.default_query.clone(),
                            },
                        );
                    }
                    return self.empty_frame().await;
                }
                let batch = values.iter().find(|b| b.num_rows() > 0).ok_or_else(|| {
                    crate::session::internal("a row assignment returned no batches".to_owned())
                })?;
                for ((key, var), i) in keys.iter().zip(&stored).zip(0..) {
                    let (_, value) = if crate::nested_value::is_nested(batch.column(i).data_type())
                    {
                        crate::nested_value::declared_variable_value(
                            batch.column(i),
                            0,
                            Some(&var.data_type),
                        )?
                    } else {
                        let (t, l) = arrow_field_value(batch, i, 0)?;
                        (t, l.into())
                    };
                    self.state.variables.put(
                        key.clone(),
                        StoredVariable {
                            data_type: var.data_type.clone(),
                            value,
                            default_query: var.default_query.clone(),
                        },
                    );
                }
                self.empty_frame().await
            }
            // Later `SET VARIABLE` forms.
            _ => Err(KrishivUnsupportedFeature {
                feature: "this SET VARIABLE form".to_owned(),
            }
            .into()),
        }
    }

    /// Runs `DROP TEMPORARY VAR[IABLE] [IF EXISTS] name`, returning an
    /// empty frame as in Spark.
    pub(crate) async fn exec_drop_variable(
        &self,
        v: &DropVariable,
        text: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        let Some(key) = variable_key(&v.name) else {
            return Err(unresolved_variable(&v.name, &self.search_path(), text));
        };
        if self.state.variables.remove(&key).is_none() && !v.if_exists {
            return Err(VariableNotFound {
                variable_name: quote_normalized(&key),
            }
            .into());
        }
        self.empty_frame().await
    }

    /// Runs `CREATE [OR REPLACE] TEMPORARY FUNCTION name (params) [RETURNS
    /// type] RETURN body` (`redacted` is the statement, redacted): checks the declaration as Spark does, then resolves a call of
    /// the new function once, with every parameter a typed `NULL` and every
    /// default applied, so that the body, the defaults and the return type
    /// are checked now and recursion is found (the call is made against
    /// the functions as they will be). The function is defined from the
    /// statement's text, which the body's spans index. Returns an empty
    /// frame as in Spark.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for persisted functions (without
    /// `TEMPORARY`), `IDENTIFIER(...)` names
    /// and table functions (`RETURNS TABLE`); `ROUTINE_ALREADY_EXISTS`
    /// without `OR REPLACE`; Spark's `USER_DEFINED_FUNCTIONS.*` and
    /// `DUPLICATE_ROUTINE_*` errors for the declaration; whatever the
    /// analysis of the body raises, including `CYCLIC_FUNCTION_REFERENCE`.
    pub(crate) async fn exec_create_function(
        &self,
        f: &CreateFunction,
        redacted: &RedactedSql,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        if let Some(language) = &f.characteristics.language
            && !language.value.eq_ignore_ascii_case("SQL")
        {
            return self
                .exec_create_language_function(f, redacted, &language.value)
                .await;
        }
        let (namespace, part) = if f.temporary {
            // The parser admits a qualifier only from Spark 4.2 and only the session's.
            let Some(part) = f.name.parts.last() else {
                return Err(unsupported("a function without a name"));
            };
            (None, part)
        } else {
            let (namespace, part) = self.stored_function_name(&f.name.parts)?;
            // Spark gives a SQL function its schema's default collation (`ApplyDefaultCollation`).
            self.refuse_collated_namespace(&crate::table_commands::TableName {
                namespace: namespace.clone(),
                name: part.value.clone(),
                written: String::new(),
                bare: false,
                session_view: false,
            })?;
            (Some(namespace), part)
        };
        let name = part.value.to_lowercase();
        let conf = self.query_env().analysis.conf;
        let case_sensitive = conf.case_sensitive;
        let source = self.next_source_id();
        let declared = crate::sql_functions::Declared {
            source,
            case_sensitive,
            ansi: conf.ansi,
            ids,
        };
        let mut entry = self.declare(f, &name, &declared, redacted)?;
        let reads = self.reads_data(&entry.def);
        if reads && f.characteristics.data_access == Some(SqlDataAccess::ContainsSql) {
            return Err(InvalidSqlFunctionDataAccess {}.into());
        }
        entry.def = Arc::new(SqlFunction {
            reads_data: reads,
            ..(*entry.def).clone()
        });
        if let Some(namespace) = &namespace {
            entry.def = Arc::new(SqlFunction {
                qualifier: vec![crate::catalog::CATALOG.to_owned(), namespace.clone()],
                path: self.query_env().catalog.sql_path_snapshot(),
                ..(*entry.def).clone()
            });
            return self
                .create_stored_function(f, (namespace, part), entry, redacted, ids)
                .await;
        }
        // A built-in or a registered UDF of the name is not ours to replace
        // or shadow (Spark: `ROUTINE_ALREADY_EXISTS`, or with `OR REPLACE`
        // `CANNOT_REPLACE_NON_SQL_UDF_WITH_SQL_UDF`).
        if !self.state.sql_functions.snapshot().dropped_table(&name)
            && !matches!(
                self.state
                    .functions
                    .lookup(std::slice::from_ref(&name), self.state.profile),
                FunctionLookup::NotFound
            )
        {
            return Err(if f.or_replace {
                UserDefinedFunctionsCannotReplaceNonSqlUdfWithSqlUdf {
                    name: quote(&part.value),
                }
                .into()
            } else {
                RoutineAlreadyExists {
                    new_routine_type: "function".to_owned(),
                    routine_name: quote(&part.value),
                    existing_routine_type: "function".to_owned(),
                }
                .into()
            });
        }
        // Another statement may change the functions while the body is
        // checked; a few laps are enough in practice, and a statement that
        // keeps losing the race fails instead of looping.
        for _ in 0..MAX_DEFINE_ATTEMPTS {
            let current = self.state.sql_functions.snapshot();
            if !f.or_replace && current.get(&name).is_some() {
                return Err(RoutineAlreadyExists {
                    new_routine_type: "function".to_owned(),
                    routine_name: quote(&part.value),
                    existing_routine_type: "function".to_owned(),
                }
                .into());
            }
            let mut env = self.query_env();
            let candidate = Arc::new(
                env.sql_functions
                    .over(Arc::new(current.with(entry.clone()))),
            );
            env.analysis.functions = Arc::clone(&candidate) as _;
            env.sql_functions = Arc::clone(&candidate);
            env.functions_version = krishiv_plan::analyzer::FunctionRegistry::version(&*candidate);
            let (output, columns) = self.probe(&entry.def, &[], env, redacted).await?;
            crate::sql_functions::check_return_names(f, &part.value, ids)?;
            let mut entry = entry.clone();
            self.describe_determinism(f, &mut entry, &*candidate);
            entry.described = crate::sql_functions::with_columns(&entry, columns);
            if entry.def.returns.is_none() {
                let def = SqlFunction {
                    returns: Some(output),
                    ..(*entry.def).clone()
                };
                entry.def = Arc::new(def);
            }
            // Another statement changed the functions while the body was
            // checked: check again against the new ones.
            if self.state.sql_functions.define(entry, current.version()) {
                return self.empty_frame().await;
            }
        }
        Err(crate::session::internal(
            "the session's functions kept changing while CREATE FUNCTION was checked".to_owned(),
        ))
    }

    /// Sets the described determinism of a function that declares none from its body, as the
    /// functions of `registry` have it. Called on every definition attempt: another statement may
    /// have replaced a function the body calls.
    fn describe_determinism(
        &self,
        f: &CreateFunction,
        entry: &mut Entry,
        registry: &dyn krishiv_plan::analyzer::FunctionRegistry,
    ) {
        if f.characteristics.deterministic.is_none() {
            entry.described = Arc::new(crate::sql_functions::Described {
                deterministic: crate::sql_functions::body_deterministic(
                    registry,
                    self.state.profile,
                    &entry.def,
                ),
                ..(*entry.described).clone()
            });
        }
    }

    /// The function `f` declares, as an entry: the declaration's own
    /// checks, and the lowering of its defaults and body.
    fn declare(
        &self,
        f: &CreateFunction,
        name: &str,
        declared: &crate::sql_functions::Declared<'_>,
        redacted: &RedactedSql,
    ) -> Result<Entry, KrishivError> {
        let crate::sql_functions::Declared {
            source,
            case_sensitive,
            ansi,
            ids,
        } = *declared;
        let fold = |n: &str| {
            if case_sensitive {
                n.to_owned()
            } else {
                n.to_lowercase()
            }
        };
        let params: Vec<(String, &ColumnDef)> = f
            .params
            .iter()
            .map(|p| match &p.name {
                ColumnName::Ident(i) => Ok((i.value.clone(), p)),
                _ => Err(unsupported("IDENTIFIER(...) as a parameter name")),
            })
            .collect::<Result<_, _>>()?;
        let returned = match f.returns.as_ref().map(|r| &r.kind) {
            Some(FunctionReturnsKind::Table(columns)) => Some(columns.as_deref().unwrap_or(&[])),
            _ => None,
        };
        if f.params.iter().any(|p| p.not_null) {
            return Err(not_null(redacted, f.params_span));
        }
        if let Some(columns) = returned
            && let (Some(first), Some(last)) = (columns.first(), columns.last())
            && columns.iter().any(|c| c.not_null)
        {
            return Err(not_null(redacted, first.span.to(last.span)));
        }
        let duplicates = |names: Vec<String>| {
            let mut seen = std::collections::HashSet::new();
            let mut out: Vec<String> = Vec::new();
            for n in names.iter().map(|n| fold(n)) {
                if !seen.insert(n.clone()) && !out.contains(&n) {
                    out.push(n);
                }
            }
            out
        };
        let repeated = duplicates(params.iter().map(|(n, _)| n.clone()).collect());
        if !repeated.is_empty() {
            return Err(DuplicateRoutineParameterNames {
                routine_name: name.to_owned(),
                names: list(&repeated),
            }
            .into());
        }
        if let Some(columns) = returned {
            let repeated = duplicates(columns.iter().map(|c| c.name.value.clone()).collect());
            if !repeated.is_empty() {
                return Err(DuplicateRoutineReturnsColumns {
                    routine_name: name.to_owned(),
                    columns: list(&repeated),
                }
                .into());
            }
        }
        // A default is followed only by defaults.
        for (i, (n, p)) in params.iter().enumerate() {
            if p.default.is_some()
                && let Some((next, _)) = params[i + 1..].iter().find(|(_, q)| q.default.is_none())
            {
                return Err(UserDefinedFunctionsNotAValidDefaultParameterPosition {
                    function_name: name.to_owned(),
                    parameter_name: n.clone(),
                    next_parameter_name: next.clone(),
                }
                .into());
            }
        }
        let lower_err = |e: krishiv_sql::ParseError| e.error;
        let mut out_params = Vec::with_capacity(params.len());
        for (n, p) in &params {
            let default = match &p.default {
                Some(d) => {
                    let lowered = krishiv_sql::lower_expression(d, source).map_err(lower_err)?;
                    if has_subquery(&lowered) {
                        return Err(UserDefinedFunctionsNotAValidDefaultExpression {
                            function_name: name.to_owned(),
                            parameter_name: n.clone(),
                        }
                        .into());
                    }
                    Some(Arc::new(lowered))
                }
                None => None,
            };
            out_params.push(SqlParam {
                name: n.clone(),
                data_type: data_type(&p.data_type)?,
                default,
                comment: p.comment.clone(),
            });
        }
        let returns = match f.returns.as_ref().map(|r| &r.kind) {
            Some(FunctionReturnsKind::Type(t)) => Some(data_type(t)?),
            _ => None,
        };
        // A function's query body is a scalar subquery: for a scalar function its value, for a
        // table function its rows. `RETURN (query)` is a query to Spark's grammar (its `query`
        // takes brackets), which the parser reads as an expression.
        let query = match &f.body.kind {
            FunctionBodyKind::Query(q) => Some(&**q),
            other if returned.is_some() => crate::sql_functions::bracketed_query(other),
            _ => None,
        };
        let body = match (&f.body.kind, query) {
            (_, Some(q)) => {
                // Its `IDENTIFIER(..)` columns are named as in a query (`c1.c2`).
                let plan =
                    krishiv_sql::lower_identified(q, source, false, ids).map_err(lower_err)?;
                PlanExpr::new(ExprNode::Subquery {
                    kind: SubqueryKind::Scalar,
                    plan: Arc::clone(plan.root()),
                })
                .with_origin(origin(source, f.body.span))
            }
            (FunctionBodyKind::Expr(_), None) if returned.is_some() => {
                return Err(UserDefinedFunctionsSqlTableUdfBodyMustBeAQuery {
                    name: name.to_owned(),
                }
                .into());
            }
            (FunctionBodyKind::Expr(e), None) => {
                krishiv_sql::lower_expression(e, source).map_err(lower_err)?
            }
            _ => return Err(unsupported("this kind of function body")),
        };
        let returns_table = match returned {
            Some(columns) => Some(
                columns
                    .iter()
                    .map(|c| Ok((c.name.value.clone(), data_type(&c.data_type)?)))
                    .collect::<Result<Vec<_>, KrishivError>>()?,
            ),
            None => None,
        };
        let def = SqlFunction {
            name: name.to_owned(),
            qualifier: Vec::new(),
            path: Vec::new(),
            returns_table,
            params: out_params,
            returns,
            body: Arc::new(body),
            body_text: redacted.fragment(f.body.span.range()).to_owned(),
            source,
            deterministic: f.characteristics.deterministic.unwrap_or(true),
            reads_data: f.characteristics.data_access == Some(SqlDataAccess::ReadsSqlData),
            ansi: Some(ansi),
        };
        Ok(Entry {
            def: Arc::new(def),
            text: redacted.clone(),
            described: Arc::new(crate::sql_functions::Described::declared(
                f,
                f.characteristics.deterministic.unwrap_or(true),
                redacted,
                &self.state.conf,
            )),
        })
    }

    /// Resolves `SELECT name(NULL, ...)` in `env`, calling `def` with a
    /// typed `NULL` for each parameter it needs (defaults fill the rest):
    /// the type of the result.
    pub(crate) async fn probe(
        &self,
        def: &SqlFunction,
        qualifier: &[String],
        env: QueryEnv,
        redacted: &RedactedSql,
    ) -> Result<(DataType, Vec<(String, DataType)>), KrishivError> {
        let plan = crate::sql_functions::null_call(def, qualifier);
        let table = def.returns_table.is_some();
        let analysis = DataFrame::new(self.clone(), plan)
            .analyzed_in_with_text(env, Some(redacted))
            .await?;
        // A table function is probed by reading its rows; the check matters, and its columns
        // for `DESCRIBE FUNCTION` when it declares none (`RETURNS TABLE` alone).
        if table {
            let columns = analysis
                .analyzed
                .output
                .iter()
                .map(|c| (c.name.clone(), c.data_type.clone()))
                .collect();
            return Ok((DataType::Null, columns));
        }
        analysis
            .analyzed
            .output
            .first()
            .map(|c| (c.data_type.clone(), Vec::new()))
            .ok_or_else(|| crate::session::internal("a function call without a result".to_owned()))
    }

    /// The namespace and name a stored function is named by: `f` (the
    /// current namespace), `ns.f` or `spark_catalog.ns.f`.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND` for a namespace the catalog lacks;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for another catalog or an
    /// `IDENTIFIER(...)` name.
    pub(crate) fn stored_function_name<'a>(
        &self,
        parts: &'a [Ident],
    ) -> Result<(String, &'a Ident), KrishivError> {
        let (namespace, part) = match parts {
            [part] => (self.stored_namespace()?, part),
            [ns, part] => (self.function_namespace(&ns.value)?, part),
            [catalog, ns, part] if catalog.value.eq_ignore_ascii_case(crate::catalog::CATALOG) => {
                (ns.value.clone(), part)
            }
            _ => {
                let written: Vec<String> = parts.iter().map(|p| p.value.clone()).collect();
                self.refuse_nested_name(&written)?;
                return Err(unsupported(
                    "functions of catalogs other than spark_catalog",
                ));
            }
        };
        let namespace = if self.query_env().analysis.conf.case_sensitive {
            namespace
        } else {
            krishiv_types::fold_name(&namespace)
        };
        if !self.state.catalog.store.has_namespace(&namespace) {
            return Err(crate::catalog::schema_not_found(&namespace));
        }
        Ok((namespace, part))
    }

    /// The first temporary SQL function or session UDF (Spark: a temporary function too) the body
    /// or a default of `def` calls by a bare or session-qualified name (built-ins rank first):
    /// the qualifier and name as the call wrote them.
    fn reads_temporary_function(&self, def: &SqlFunction) -> Option<(Vec<String>, String)> {
        let temporary = self.state.sql_functions.snapshot();
        let mut stack: Vec<&PlanExpr> = std::iter::once(&*def.body)
            .chain(def.params.iter().filter_map(|p| p.default.as_deref()))
            .collect();
        while let Some(e) = stack.pop() {
            if let ExprNode::Function(call) = &e.node {
                let bare = call.qualifier.is_empty();
                let session = matches!(call.qualifier.as_slice(), [q] if q.eq_ignore_ascii_case("session"))
                    || matches!(call.qualifier.as_slice(), [s, q]
                        if s.eq_ignore_ascii_case("system") && q.eq_ignore_ascii_case("session"));
                // A built-in by its own name (a bare lookup would find a session UDF too).
                let builtin = bare
                    && (krishiv_plan::function::Builtin::from_name(&call.name).is_some()
                        || !matches!(
                            self.state.functions.lookup(
                                &["system".to_owned(), "builtin".to_owned(), call.name.clone()],
                                self.state.profile
                            ),
                            FunctionLookup::NotFound
                        ));
                // A session UDF (review r8 item 2), as Spark's `isTemporaryFunction` counts one.
                let udf = || {
                    !matches!(
                        self.state.functions.lookup(
                            &["session".to_owned(), call.name.clone()],
                            self.state.profile
                        ),
                        FunctionLookup::NotFound
                    )
                };
                if (bare || session) && !builtin && (temporary.get(&call.name).is_some() || udf()) {
                    return Some((call.qualifier.clone(), call.name.clone()));
                }
            }
            if let ExprNode::Subquery { plan, .. } = &e.node {
                let mut plans = vec![plan];
                while let Some(p) = plans.pop() {
                    // A table function of the session, called by a bare or
                    // session-qualified name.
                    if let PlanNode::TableFunction { name, .. } = &p.node {
                        let parts: Vec<&str> =
                            name.split(krishiv_plan::TABLE_FUNCTION_NAME_SEP).collect();
                        let function = match parts.as_slice() {
                            [f] => Some(*f),
                            [q, f] if q.eq_ignore_ascii_case("session") => Some(*f),
                            [s, q, f]
                                if s.eq_ignore_ascii_case("system")
                                    && q.eq_ignore_ascii_case("session") =>
                            {
                                Some(*f)
                            }
                            _ => None,
                        };
                        if let Some(f) = function
                            && temporary
                                .get(f)
                                .is_some_and(|t| t.def.returns_table.is_some())
                        {
                            let qualifier = &parts[..parts.len() - 1];
                            return Some((
                                qualifier.iter().map(|q| (*q).to_owned()).collect(),
                                f.to_owned(),
                            ));
                        }
                    }
                    p.for_each_expr(&mut |x| stack.push(x));
                    p.for_each_child(&mut |c| plans.push(c));
                }
            }
            e.for_each_child(&mut |c| stack.push(c));
        }
        None
    }

    /// Whether the function reads data: its declaration says so, or says
    /// nothing and its body reads a relation (not `range` or `VALUES`) or
    /// calls a function that reads data.
    fn reads_data(&self, def: &SqlFunction) -> bool {
        if def.reads_data {
            return true;
        }
        let functions = self.query_env().sql_functions;
        let reads_calls = |name: &[String]| {
            matches!(
                krishiv_plan::analyzer::FunctionRegistry::lookup(&*functions, name, self.state.profile),
                FunctionLookup::Sql(d) if d.reads_data
            )
        };
        let roots = std::iter::once(&*def.body)
            .chain(def.params.iter().filter_map(|p| p.default.as_deref()))
            .collect();
        if crate::sql_functions::any_call(roots, reads_calls) {
            return true;
        }
        crate::sql_functions::reads_relation(
            &def.body,
            self.query_env().analysis.conf.case_sensitive,
        )
    }

    /// `CREATE [OR REPLACE] FUNCTION` of a function stored in `namespace`
    /// of the session's catalog: checked and installed as a temporary one
    /// is, against the stored functions as they will be.
    async fn create_stored_function(
        &self,
        f: &CreateFunction,
        (namespace, part): (&str, &Ident),
        entry: Entry,
        redacted: &RedactedSql,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        let store = &self.state.catalog.store;
        let qualified = [
            crate::catalog::CATALOG.to_owned(),
            namespace.to_owned(),
            part.value.clone(),
        ];
        // Spark names the missing columns before a reference to the session's objects (its
        // analysis sees them; the probe below cannot, so a body that also fails analysis is
        // refused here first).
        crate::sql_functions::check_return_names(f, &part.value, ids)?;
        // A stored function may not depend on an object of the session; Spark
        // names the function by namespace and name, and the object by kind.
        let object = format!("`{namespace}`.{}", quote(&entry.def.name));
        if let Some(temp) = crate::sql_functions::reads_temporary_view(
            &self.state.catalog,
            &entry.def.body,
            self.query_env().analysis.conf.case_sensitive,
            self.session_qualifier(),
        ) {
            return Err(krishiv_common::error::InvalidTempObjReference {
                obj_name: object,
                obj: "FUNCTION".to_owned(),
                temp_obj_name: temp.in_function(),
                temp_obj: "VIEW".to_owned(),
            }
            .into());
        }
        if let Some((qualifier, temp)) = self.reads_temporary_function(&entry.def) {
            self.refuse_qualified_session_call(&qualifier, &temp)?;
            return Err(krishiv_common::error::InvalidTempObjReference {
                obj_name: object,
                obj: "FUNCTION".to_owned(),
                temp_obj_name: quote(&temp),
                temp_obj: "FUNCTION".to_owned(),
            }
            .into());
        }
        for _ in 0..MAX_DEFINE_ATTEMPTS {
            // A namespace dropped while the body was checked is not one to
            // store into.
            if !store.has_namespace(namespace) {
                return Err(crate::catalog::schema_not_found(namespace));
            }
            let current = store.functions();
            let exists = !f.or_replace && current.get(namespace, &entry.def.name).is_some();
            if exists && !f.if_not_exists {
                return Err(RoutineAlreadyExists {
                    new_routine_type: "function".to_owned(),
                    routine_name: quote_all(&qualified),
                    existing_routine_type: "function".to_owned(),
                }
                .into());
            }
            let stored = StoredFunction {
                namespace: namespace.to_owned(),
                entry: entry.clone(),
                revision: 0,
                author: self.state.principal.name.clone(),
            };
            let mut env = self.query_env();
            let candidate = Arc::new(
                env.sql_functions
                    .over_stored(Arc::new(current.with(stored)))
                    .defining(namespace, &entry.def.name),
            );
            env.analysis.functions = Arc::clone(&candidate) as _;
            env.sql_functions = Arc::clone(&candidate);
            env.functions_version = krishiv_plan::analyzer::FunctionRegistry::version(&*candidate);
            let unvaried = env.clone();
            let (output, columns) = self
                .probe(&entry.def, &entry.def.qualifier, env, redacted)
                .await?;
            self.refuse_session_variables(&object, &entry.def, unvaried, redacted)
                .await?;
            // Spark analyses the body first, then `IF NOT EXISTS` leaves the existing function alone.
            if exists {
                return self.empty_frame().await;
            }
            let mut entry = entry.clone();
            self.describe_determinism(f, &mut entry, &*candidate);
            entry.described = crate::sql_functions::with_columns(&entry, columns);
            if entry.def.returns.is_none() {
                entry.def = Arc::new(SqlFunction {
                    returns: Some(output),
                    ..(*entry.def).clone()
                });
            }
            let stored = StoredFunction {
                namespace: namespace.to_owned(),
                entry,
                revision: 0,
                author: self.state.principal.name.clone(),
            };
            if store.define_function(stored, current.version()) {
                return self.empty_frame().await;
            }
        }
        Err(crate::session::internal(
            "the catalog's functions kept changing while CREATE FUNCTION was checked".to_owned(),
        ))
    }

    /// An empty result with no columns, as Spark's `CREATE VIEW`,
    /// `DROP VIEW` and `RESET` return.
    pub(crate) async fn empty_frame(&self) -> Result<DataFrame, KrishivError> {
        let df = DataFrame::new(
            self.clone(),
            Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
        )
        .select(Vec::<Column>::new())
        .limit(0);
        let env = self.query_env();
        df.analyzed_in(env).await?;
        Ok(df)
    }

    /// `SHOW ...`: only `SHOW CURRENT NAMESPACE` runs for now; the rest is
    /// unsupported.
    pub(crate) async fn exec_show(
        &self,
        s: &krishiv_sql::ast::Show,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        match &s.kind {
            krishiv_sql::ast::ShowKind::CurrentNamespace { .. } => {
                // `system` (and a declared catalog) has no namespace here: after `USE system` the
                // row says so rather than naming the default database of another catalog.
                let row = self.current_namespace_row();
                self.string_frame(cols::SHOW_CURRENT_NAMESPACE, vec![row])
                    .await
            }
            krishiv_sql::ast::ShowKind::Catalogs { pattern, .. } => {
                // The declared catalogs this principal sees join them (design P3-T067 §2.4).
                let rows = (self.catalog_names().into_iter())
                    .filter(|n| crate::introspection::keep(pattern.as_ref(), n))
                    .map(|n| vec![Some(n)])
                    .collect();
                self.ordered_frame(cols::SHOW_CATALOGS, &[], rows).await
            }
            _ => self.exec_show_catalog(s, original).await,
        }
    }
}

/// How often `CREATE FUNCTION` checks a body again after a concurrent change.
const MAX_DEFINE_ATTEMPTS: usize = 16;

/// `KRISHIV_UNSUPPORTED_FEATURE` for `feature`.
pub(crate) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// `NOT_NULL_ON_FUNCTION_PARAMETERS`, quoting `span` of the statement.
pub(crate) fn not_null(redacted: &RedactedSql, span: Span) -> KrishivError {
    UserDefinedFunctionsNotNullOnFunctionParameters {
        input: redacted.fragment(span.range()).to_owned(),
    }
    .into()
}

/// An origin in the statement `source` names.
fn origin(source: krishiv_plan::SourceId, span: Span) -> Origin {
    let at = |v: usize| u32::try_from(v).unwrap_or(u32::MAX);
    Origin::sql(
        source,
        krishiv_plan::Span::new(at(span.start), at(span.end)),
    )
}

/// The type `spec` names. `CHAR` and `VARCHAR` are for table schemas only:
/// Spark rejects them in a function's signature.
pub(crate) fn data_type(spec: &DataTypeSpec) -> Result<DataType, KrishivError> {
    if spec.has_char_or_varchar() {
        return Err(UnsupportedCharOrVarcharAsString {}.into());
    }
    spec.to_data_type()
}

/// Whether `e` holds a subquery.
fn has_subquery(e: &PlanExpr) -> bool {
    let mut found = false;
    let mut stack = vec![e];
    while let Some(x) = stack.pop() {
        if matches!(x.node, ExprNode::Subquery { .. }) {
            found = true;
            break;
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    found
}

/// A name as Spark quotes it in errors: `` `name` ``.
pub(crate) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Every part of a name as Spark quotes it in errors: `` `a`.`b` ``.
fn quote_all(parts: &[String]) -> String {
    parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join(".")
}

/// Every part of a table name as written; `None` for a dynamic
/// `IDENTIFIER(...)` name or an empty one.
fn ddl_table_parts(name: &DdlName) -> Option<Vec<String>> {
    match name {
        DdlName::Parts(parts) if !parts.parts.is_empty() => {
            Some(parts.parts.iter().map(|p| p.value.clone()).collect())
        }
        _ => None,
    }
}

/// `TABLE_OR_VIEW_NOT_FOUND` quoting the whole multipart name, as Spark does.
fn table_not_found(parts: &[String], search_path: String) -> KrishivError {
    TableOrViewNotFound {
        relation_name: parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join("."),
        search_path,
    }
    .into()
}

/// Column names as Spark lists them in errors: `` `a`, `b` ``.
pub(crate) fn list(names: &[String]) -> String {
    names
        .iter()
        .map(|n| quote(n))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A repeated view column, as Spark 4.2 reports it with `COLUMN_ALREADY_EXISTS`
/// (`check_column_name_duplication`).
fn unique_view_columns(columns: &[TableColumn], case_sensitive: bool) -> Result<(), KrishivError> {
    check_column_name_duplication(columns.iter().map(|c| c.name.as_str()), case_sensitive)
}

/// `name` on `search_path`, which it is not shaped like, as Spark reports
/// an unresolvable variable name: the written parts quoted, at the name.
pub(crate) fn unresolved_variable(
    name: &ObjectName,
    search_path: &str,
    text: &RedactedSql,
) -> KrishivError {
    KrishivError::from(UnresolvedVariable {
        variable_name: quote_name(name),
        search_path: search_path.to_owned(),
    })
    .with_query_context(ErrorQueryContext::sql(
        text.fragment(name.span.start..name.span.end),
        name.span.start,
        name.span.end.saturating_sub(1),
    ))
}

/// The duplicate targets of one assignment, as Spark reports them: the
/// lower-case name quoted, like `` `var1` ``.
pub(crate) fn duplicate_targets(keys: &[String]) -> Result<(), KrishivError> {
    let mut seen = HashSet::new();
    for key in keys {
        if !seen.insert(key) {
            return Err(DuplicateAssignments {
                name_list: format!("`{}`", key.replace('`', "``")),
            }
            .into());
        }
    }
    Ok(())
}

/// The parts of a plain `SET key = ...` assignment when the key is shaped
/// like a variable (`v`, `session.v` or `system.session.v`, in any letter
/// case): a backquoted key is one part, whatever dots it holds. The shape
/// check is [`variable_name`]'s, so resolution here cannot drift from the
/// analyzer's.
fn assign_variable_parts(key: &str, key_span: Span, text: &RedactedSql) -> Option<Vec<String>> {
    if key.is_empty() {
        return None;
    }
    let parts: Vec<String> = if text.fragment(key_span.start..key_span.end).starts_with('`') {
        vec![key.to_owned()]
    } else {
        key.split('.').map(str::to_owned).collect()
    };
    let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
    variable_name(&refs).is_some().then_some(parts)
}

/// `prefix + slice + suffix` with `slice` starting at its offset in the
/// command: spaces pad the gap, so error spans inside `slice` keep the
/// command's coordinates.
pub(crate) fn padded_select(prefix: &str, slice: &str, slice_start: usize, suffix: &str) -> String {
    let mut sql = String::new();
    sql.push_str(prefix);
    for _ in 0..slice_start.saturating_sub(prefix.len()) {
        sql.push(' ');
    }
    sql.push_str(slice);
    sql.push_str(suffix);
    sql
}

impl Session {
    /// The analysis of `sql` (a synthesized variable query): the row
    /// assignment's arity check needs the static output even when the
    /// query returns no rows.
    pub(crate) async fn analyze_variable_query(
        &self,
        sql: &str,
    ) -> Result<Arc<crate::dataframe::Analysis>, KrishivError> {
        self.analyze_variable_query_in(sql, self.query_env()).await
    }

    /// Runs analyzed `analysis` (from [`Self::analyze_variable_query`])
    /// through the physical planner and the executor, collecting its
    /// batches.
    pub(crate) async fn run_analyzed_variable_query(
        &self,
        analysis: &Arc<crate::dataframe::Analysis>,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        // The query is listed under the command it is evaluated for, when there is one.
        let run = async {
            let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
            let mut stream = self.run_internal(&physical, &analysis.env).await?;
            let mut out = Vec::new();
            while let Some(batch) = stream.next().await {
                out.push(batch?);
            }
            Ok(out)
        };
        crate::session::as_evaluation(run)
            .await
            .inspect_err(|_| crate::session::evaluation_failed(&analysis.env.row))
    }

    /// The value of `sql` (a synthesized one-row `SELECT`): its single
    /// row and column as a typed literal.
    ///
    /// Execution errors carry no query context of their own; they are
    /// attached where Spark reports them: an assignment cast that reads
    /// malformed input at the command, an overflow nowhere (as Spark
    /// leaves it), anything else at the default or assigned expression.
    /// Errors that already have a context (analysis errors, whose aligned
    /// spans point into the command) are kept.
    pub(crate) async fn eval_variable_value(
        &self,
        sql: &str,
        text: &RedactedSql,
        command_span: Span,
        expr_span: Span,
    ) -> Result<(DataType, Literal), KrishivError> {
        let (batch, declared) = self
            .eval_variable_row(sql, text, command_span, expr_span)
            .await?;
        declared_value(batch.column(0), 0, declared.as_ref())
    }

    /// As [`Self::eval_variable_value`], for a variable's value, which may
    /// be an `ARRAY`, `STRUCT` or `MAP` ([`crate::nested_value`]).
    pub(crate) async fn eval_variable(
        &self,
        sql: &str,
        text: &RedactedSql,
        command_span: Span,
        expr_span: Span,
    ) -> Result<(DataType, VariableValue), KrishivError> {
        let (batch, declared) = self
            .eval_variable_row(sql, text, command_span, expr_span)
            .await?;
        crate::nested_value::declared_variable_value(batch.column(0), 0, declared.as_ref())
    }

    /// The one-row, one-column batch of `sql`.
    async fn eval_variable_row(
        &self,
        sql: &str,
        text: &RedactedSql,
        command_span: Span,
        expr_span: Span,
    ) -> Result<(RecordBatch, Option<DataType>), KrishivError> {
        let analysis = self
            .analyze_variable_query(sql)
            .await
            .map_err(|e| map_variable_error(e, text, command_span, expr_span))?;
        let batches = self
            .run_analyzed_variable_query(&analysis)
            .await
            .map_err(|e| map_variable_error(e, text, command_span, expr_span))?;
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if total != 1 {
            return Err(crate::session::internal(
                "a variable expression returned more than one row".to_owned(),
            ));
        }
        let batch = batches.iter().find(|b| b.num_rows() > 0).ok_or_else(|| {
            crate::session::internal("a variable expression returned no batches".to_owned())
        })?;
        if batch.num_columns() != 1 {
            return Err(crate::session::internal(
                "a variable expression returned more than one column".to_owned(),
            ));
        }
        let declared = analysis
            .analyzed
            .output
            .first()
            .map(|c| c.data_type.clone());
        Ok((batch.clone(), declared))
    }
}

/// Attaches the query context Spark reports for an execution error from a
/// variable default or assignment (see
/// [`Session::eval_variable_value`](Session::eval_variable_value)).
fn map_variable_error(
    error: KrishivError,
    text: &RedactedSql,
    command_span: Span,
    expr_span: Span,
) -> KrishivError {
    if !error.query_contexts().is_empty() {
        return error;
    }
    let at = |span: Span| {
        ErrorQueryContext::sql(
            text.fragment(span.start..span.end),
            span.start,
            span.end.saturating_sub(1),
        )
    };
    match error.error_class() {
        ErrorClass::CastInvalidInput => error.with_query_context(at(command_span)),
        ErrorClass::CastOverflow => error,
        _ => error.with_query_context(at(expr_span)),
    }
}

/// Whether `e` is exactly the bare `DEFAULT` keyword (through
/// parentheses): `SET var = DEFAULT` reads the variable's default.
pub(crate) use krishiv_sql::is_bare_default;

mod cache_level;
mod default_row;
mod drop_view;
mod expr_scan;
mod frames;
mod persisted_function;

pub(crate) use expr_scan::{contains_default, contains_subquery};

#[cfg(test)]
mod tests;
