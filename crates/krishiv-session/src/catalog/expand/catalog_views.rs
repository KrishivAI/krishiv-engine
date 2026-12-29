// SPDX-License-Identifier: Apache-2.0
//! Reading a view that a declared catalog stores (an Iceberg view), as Iceberg's `ResolveViews`.
//!
//! Expansion does no I/O. A name that may be such a view is noted in `Expander::missing_views`, the caller loads it
//! into a [`CatalogViewSource`] and expands the original plan again, until nothing is missing. Each name is loaded
//! once per query.
//!
//! The names in a view's text belong to the view's own default catalog and namespace, never to the reader's: see
//! [`CatalogScope`]. The output is matched by position, or by name for a view of a Hive metastore
//! ([`StoredView::metastore`]), which Spark reads as a view of its session catalog.

use std::collections::BTreeMap;

use krishiv_common::error::{
    ColumnOrdinalOutOfBounds, LegacyErrorTemp1321, UnsupportedFeatureTimeTravel,
    ViewExceedMaxNestedDepth,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_plan::analyzer::{
    CatalogResolver, CtePrecedencePolicy, NameForm, StoredView, TableIdent, table_ident,
};

use super::*;
use crate::view_schema::ReadProjection;

/// How deep catalog views may nest (`spark.sql.view.maxNestedViewDepth`, whose default this is).
const MAX_NESTED_VIEWS: usize = 100;

/// The name a Hive metastore has as a catalog in the views it holds, whatever its name is here.
const SPARK_SESSION_CATALOG: &str = "spark_catalog";

/// The catalog views one query has loaded, and where it loads them from.
pub(crate) struct CatalogViewSource<'a> {
    catalogs: &'a dyn CatalogResolver,
    /// The reader's settings, which a metastore's view must have been made under.
    config: &'a krishiv_common::config::Config,
    case_sensitive: bool,
    /// The Spark version whose rules a view that stores no ANSI mode reads by.
    profile: krishiv_plan::analyzer::SparkProfile,
    /// The answer for each name asked. A failure is kept, to be raised only after the reads are authorized.
    loaded: BTreeMap<TableIdent, Result<Option<Arc<StoredView>>, KrishivError>>,
}

impl<'a> CatalogViewSource<'a> {
    /// A source that has loaded nothing yet.
    pub(crate) fn new(
        catalogs: &'a dyn CatalogResolver,
        config: &'a krishiv_common::config::Config,
        case_sensitive: bool,
        profile: krishiv_plan::analyzer::SparkProfile,
    ) -> Self {
        Self {
            catalogs,
            config,
            case_sensitive,
            profile,
            loaded: BTreeMap::new(),
        }
    }

    /// Asks the catalogs for the names in `missing` that were not asked for before.
    pub(crate) async fn load(&mut self, missing: Vec<TableIdent>) {
        for ident in missing {
            if !self.loaded.contains_key(&ident) {
                let answer = self.load_one(&ident).await;
                self.loaded.insert(ident, answer);
            }
        }
    }

    async fn load_one(&self, ident: &TableIdent) -> Result<Option<Arc<StoredView>>, KrishivError> {
        let Some(catalog) = self.catalogs.catalog(&ident.catalog) else {
            return Ok(None);
        };
        let Some(views) = catalog.as_view_catalog() else {
            return Ok(None);
        };
        let form = NameForm {
            case_sensitive: self.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        Ok(views.load_view(ident, form).await?.map(Arc::new))
    }

    /// Whether `name` is a catalog of the session.
    fn is_catalog(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case(CATALOG)
            || crate::system::is_system(name)
            || self.catalogs.catalog(name).is_some()
    }

    /// Whether the reader's SQL path looks in the current namespace, where a bare name is a catalog's view.
    fn path_has_current(&self) -> bool {
        let namespace = self.catalogs.current_namespace();
        // An earlier entry may hold the name, so only the first one that can hold a table counts.
        let path = self.catalogs.sql_path();
        path.iter()
            .filter_map(|entry| entry.split_first())
            .find(|(catalog, _)| !crate::system::is_system(catalog))
            .is_some_and(|(catalog, rest)| {
                catalog == self.catalogs.current_catalog() && rest == namespace
            })
    }

    /// The table `name` means, when its catalog can store views. `in_session_view` is the text of a view of the
    /// session catalog, whose names are the session catalog's unless they start with another catalog's name.
    fn ident(&self, name: &[String], in_scope: bool, in_session_view: bool) -> Option<TableIdent> {
        let first = name.first()?;
        let names_catalog = name.len() > 1 && self.is_catalog(first);
        if !names_catalog
            && (in_session_view || (name.len() == 1 && !in_scope && !self.path_has_current()))
        {
            return None;
        }
        let ident = table_ident(self.catalogs, name)?;
        let elsewhere =
            ident.catalog.eq_ignore_ascii_case(CATALOG) || crate::system::is_system(&ident.catalog);
        let stores_views = || {
            self.catalogs
                .catalog(&ident.catalog)
                .is_some_and(|catalog| catalog.as_view_catalog().is_some())
        };
        (!elsewhere && stores_views()).then_some(ident)
    }
}

/// Where the names of a catalog view's text are looked up: its default catalog and namespace.
#[derive(Debug, Clone)]
pub(super) struct CatalogScope {
    /// The catalog's name, then the namespace's parts.
    parts: Vec<String>,
    /// For a view of a Hive metastore, the catalog it was read from.
    metastore: Option<String>,
}

impl CatalogScope {
    fn of(view: &StoredView) -> Self {
        let catalog = view.default_catalog.as_ref().unwrap_or(&view.ident.catalog);
        let mut parts = vec![catalog.clone()];
        parts.extend(view.default_namespace.iter().cloned());
        Self {
            parts,
            metastore: view.metastore.as_ref().map(|_| view.ident.catalog.clone()),
        }
    }

    /// `name` in full. A bare name gets the catalog and the namespace; a longer one that does not start with a
    /// catalog of the session gets the catalog only.
    pub(super) fn qualify(&self, name: &[String], source: &CatalogViewSource<'_>) -> Vec<String> {
        if let Some(own) = &self.metastore {
            return self.qualify_metastore(name, own, source);
        }
        let prefix: &[String] = match name {
            [_] => self.parts.as_slice(),
            [first, ..] if !source.is_catalog(first) => self.parts.get(..1).unwrap_or_default(),
            _ => &[],
        };
        prefix.iter().chain(name).cloned().collect()
    }

    /// `name` in full, in the text of a view of the metastore that is the catalog `own` here. `db.t` is always a
    /// table of a database, never of a catalog of this session that has the database's name; `spark_catalog` is the
    /// metastore itself; a bare name is the reader's where the view stores no namespace.
    fn qualify_metastore(
        &self,
        name: &[String],
        own: &str,
        source: &CatalogViewSource<'_>,
    ) -> Vec<String> {
        let prefix: Vec<String> = match name {
            [_] if self.parts.len() == 1 => {
                let catalogs = source.catalogs;
                std::iter::once(catalogs.current_catalog().to_owned())
                    .chain(catalogs.current_namespace().iter().cloned())
                    .collect()
            }
            [_] => self.parts.clone(),
            [first, rest @ ..] if first.eq_ignore_ascii_case(SPARK_SESSION_CATALOG) => {
                return std::iter::once(own)
                    .chain(rest.iter().map(String::as_str))
                    .map(str::to_owned)
                    .collect();
            }
            [_, _] => self.parts.iter().take(1).cloned().collect(),
            [first, ..] if !source.is_catalog(first) => {
                self.parts.iter().take(1).cloned().collect()
            }
            _ => Vec::new(),
        };
        prefix.iter().chain(name).cloned().collect()
    }
}

/// One catalog view that a query read, for the check of its text's output against its stored columns.
#[derive(Debug, Clone)]
pub(crate) struct CatalogViewRead {
    /// The view.
    pub(crate) view: Arc<StoredView>,
    /// The view's query as it was put into the plan. The check finds it there by identity.
    pub(crate) query: Arc<LogicalPlan>,
    /// The mode a view of a metastore reads by; unused for others.
    pub(crate) mode: Option<crate::store::ViewSchemaMode>,
    /// The ANSI mode the text of a metastore's view runs in; `None` for others, which run in the session's.
    pub(crate) ansi: Option<bool>,
    /// Whether a bare `TIMESTAMP` in the text of a metastore's view is `TIMESTAMP_NTZ`; `None` as for `ansi`.
    pub(crate) timestamp_ntz: Option<bool>,
    /// Whether the read is in the text of a definer view, whose failures the reader is not told.
    pub(crate) in_definer: bool,
    /// How many stored views were inlined before this one: a view's text is checked after the views it reads.
    pub(crate) after: usize,
}

impl Expander<'_> {
    /// Puts the catalog view `name` into the plan in place of its read. `None` when no catalog can hold a view of
    /// that name, so that the caller goes on; otherwise the answer is final, and is `plan` itself for a table, for
    /// a name not loaded yet and for a failure that is raised later.
    pub(super) fn expand_catalog_view(
        &mut self,
        plan: &Arc<LogicalPlan>,
        name: &[String],
        options: &BTreeMap<String, krishiv_common::secret::OptionValue>,
        time_travel: bool,
    ) -> Result<Option<Arc<LogicalPlan>>, KrishivError> {
        let Some(source) = self.stored.and_then(|stored| stored.catalog_views) else {
            return Ok(None);
        };
        let in_scope = self.catalog_scope.is_some();
        let in_session_view = !in_scope && self.view_namespace.is_some();
        let Some(ident) = source.ident(name, in_scope, in_session_view) else {
            return Ok(None);
        };
        let Some(answer) = source.loaded.get(&ident) else {
            if !self.missing_views.contains(&ident) {
                self.missing_views.push(ident);
            }
            return Ok(Some(Arc::clone(plan)));
        };
        // Recorded whatever the answer is: a reader who may not read the name learns nothing from which name the
        // refusal gives.
        let view = answer.as_ref().ok().and_then(Option::as_ref);
        self.record_read(ReadCandidate {
            written: name.to_vec(),
            view: view.map(|_| ident.parts()),
            declared: None,
            withheld: false,
        });
        // The read options that ask for time travel or a change feed range are refused as the clause is: the
        // view's text would drop them and answer with its current rows.
        let refused = || {
            if time_travel {
                return Some(
                    UnsupportedFeatureTimeTravel {
                        relation_id: ident.to_string(),
                    }
                    .into(),
                );
            }
            crate::catalog::declared::option_travel_refusal(options, || ident.to_string())
                .or_else(|| crate::catalog::declared::option_feed_refusal(options))
        };
        let failure = match answer {
            Ok(None) => return Ok(Some(Arc::clone(plan))),
            Ok(Some(view)) => {
                match refused().map_or_else(|| self.inline_catalog_view(plan, &ident, view), Err) {
                    Ok(read) => {
                        self.inlined_catalog_views += 1;
                        return Ok(Some(read));
                    }
                    Err(error) => error,
                }
            }
            Err(error) => error.clone(),
        };
        self.inlined_catalog_views += 1;
        if self.deferred.is_none() {
            self.deferred = Some(failure);
            self.deferred_in_definer = !self.in_definer.is_empty();
        }
        Ok(Some(Arc::clone(plan)))
    }

    fn inline_catalog_view(
        &mut self,
        plan: &Arc<LogicalPlan>,
        ident: &TableIdent,
        view: &Arc<StoredView>,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        let mut key = format!("catalog view {ident}");
        if !self.case_sensitive {
            // A cycle may spell the view another way each time round.
            key = key.to_lowercase();
        }
        if self.path.len() >= MAX_NESTED_VIEWS
            || (view.metastore.is_some() && self.path.contains(&key))
        {
            // Spark reads a metastore view's cycle until the depth is reached.
            return Err(ViewExceedMaxNestedDepth {
                view_name: ident.to_string(),
                max_nested_depth: MAX_NESTED_VIEWS.to_string(),
            }
            .into());
        }
        if self.path.contains(&key) {
            return Err(invalid_view(ident));
        }
        let mut ansi = None;
        if let Some(source) = self.stored.and_then(|s| s.catalog_views) {
            crate::view_schema::check_view_settings(view, source.config)?;
            ansi = crate::view_schema::view_ansi(view, source.profile);
        }
        let text = self.catalog_view_text(ident, view, ansi)?;
        self.path.push(key);
        let scope = self.catalog_scope.replace(CatalogScope::of(view));
        let namespace = self.view_namespace.take();
        let path = self.view_path.take();
        let functions = self.view_functions.take();
        let binding = self.binding.take();
        let in_stored_view = std::mem::take(&mut self.in_stored_view);
        let query = self.go(text, &mut Vec::new());
        self.in_stored_view = in_stored_view;
        self.binding = binding;
        self.view_functions = functions;
        self.view_path = path;
        self.view_namespace = namespace;
        self.catalog_scope = scope;
        self.path.pop();
        let query = query?;

        let mut columns: Vec<String> = view.columns.iter().map(|c| c.name.clone()).collect();
        let alias = ident.parts().join(&ALIAS_PART_SEP.to_string());
        let binding = self.stored.is_some_and(|s| s.binding_enabled);
        let mode = crate::view_schema::catalog_view_mode(view, binding);
        let projection = match &view.metastore {
            Some(_) => crate::view_schema::projection(mode),
            None => ReadProjection::Cast,
        };
        // The check of the read widens the names given by position when the query has more columns than the view.
        let (named, names) = match &view.metastore {
            Some(rules) => crate::view_schema::read_names(
                Arc::clone(&query),
                &rules.query_columns,
                &alias,
                plan.origin,
            ),
            None => {
                let names: Vec<String> = (0..view.columns.len())
                    .map(crate::view_schema::read_name)
                    .collect();
                let named = crate::view_schema::rename_by_position(
                    Arc::clone(&query),
                    &alias,
                    names.clone(),
                    plan.origin,
                );
                (named, names)
            }
        };
        let exprs = names
            .iter()
            .zip(&view.columns)
            .map(|(name, column)| {
                crate::view_schema::read_column(
                    name,
                    (projection == ReadProjection::Cast).then(|| column.data_type.clone()),
                    Some(view.column_comments.get(&column.name).cloned()),
                    &column.name,
                )
            })
            .collect();
        let read = if projection == ReadProjection::Output {
            // `EVOLUTION`: the view is its text's output, whatever the stored schema says.
            columns.clear();
            Arc::clone(&query)
        } else {
            Arc::new(
                LogicalPlan::new(PlanNode::Project {
                    input: named,
                    exprs,
                })
                .with_origin(plan.origin),
            )
        };
        self.views.push(view_read(
            ident.parts(),
            &alias,
            plan.origin,
            ViewSecurity::Invoker,
        ));
        self.catalog_reads.push(CatalogViewRead {
            view: Arc::clone(view),
            query,
            mode,
            ansi,
            timestamp_ntz: view.metastore.as_ref().map(crate::view_schema::view_ntz),
            in_definer: !self.in_definer.is_empty(),
            after: self.stored_reads.len(),
        });
        Ok(Arc::new(
            LogicalPlan::new(PlanNode::SubqueryAlias {
                input: read,
                alias,
                columns,
            })
            .with_origin(plan.origin),
        ))
    }

    /// The view's Spark text as a plan, its own `WITH` names already put in place.
    fn catalog_view_text(
        &self,
        ident: &TableIdent,
        view: &StoredView,
        ansi: Option<bool>,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        let Some(stored) = self.stored else {
            return Err(InternalError {
                message: format!("view {ident} was loaded without a parser"),
            }
            .into());
        };
        let Some(text) = view.text() else {
            return Err(InternalError {
                message: format!("Cannot load SQL for view {ident}"),
            }
            .into());
        };
        let query = if let Some(rules) = &view.metastore {
            let parser =
                crate::view_schema::view_parser(rules, stored.parser, ansi.unwrap_or(true));
            // Spark 4 parses the text as a query and shows the parser's error; 3.5 has a class of its own for it.
            Box::new(krishiv_sql::parse_query(&text.sql, &parser).map_err(|e| e.error)?)
        } else if let krishiv_sql::ast::Statement::Query(query) =
            krishiv_sql::parse_statement(&text.sql, &stored.parser)
                .map_err(|_| invalid_view(ident))?
        {
            query
        } else {
            // Spark plans the command, which has no columns, and then looks for the view's first one. The
            // command never runs.
            return Err(ColumnOrdinalOutOfBounds {
                attributes_length: "0".to_owned(),
                ordinal: "0".to_owned(),
                attributes: String::new(),
            }
            .into());
        };
        let lowered =
            krishiv_sql::lower_with(&query, (stored.next_source)(), stored.parser.case_sensitive)
                .map_err(|e| e.error)?;
        krishiv_plan::analyzer::inline_view_ctes(
            lowered.root(),
            view.metastore
                .as_ref()
                .map_or_else(CtePrecedencePolicy::default, crate::view_schema::view_ctes),
            stored.cte_precedence,
            self.case_sensitive,
        )
    }
}

/// Spark 4.0's and 4.1's error for a view whose text does not parse, and for one that reads itself.
/// In a cycle of several views Spark 4.0.0 named the one read twice and 4.1.0 another; this names the one read twice.
fn invalid_view(ident: &TableIdent) -> KrishivError {
    LegacyErrorTemp1321 {
        view_name: ident
            .parts()
            .iter()
            .map(|p| quote_if_needed(p, NameRule::Spark4))
            .collect::<Vec<_>>()
            .join("."),
    }
    .into()
}
