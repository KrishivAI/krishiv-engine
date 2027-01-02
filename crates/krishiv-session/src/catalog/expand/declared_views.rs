// SPDX-License-Identifier: Apache-2.0
//! Reads of a metric view of a declared catalog. The catalog says what a name is only when it is
//! asked, so a query is analyzed first; each metric view that analysis met is recorded in the
//! query's [`DeclaredLoads`], and the next expansion inlines it here (`session/declared_views.rs`).
//!
//! The view's source is read with the names it had where the view was created (ADR 0008, Update
//! 2026-12-23), by the caller of the query: the catalog's grants, row filters and column masks on
//! the source hold for the caller.

use super::*;
use crate::catalog_registry::{DeclaredLoads, RecordedView};
use crate::metric_view::{MetricViewColumn, MetricViewSpec};
use krishiv_common::secret::OptionValue;
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::{LoadedMetricView, MetricViewContent, ResolvedIn};
use krishiv_sql::ParserOptions;

/// The metric views of declared catalogs a query found, and where its bare names resolve.
pub(crate) struct DeclaredViews {
    loads: Arc<DeclaredLoads>,
    /// The current catalog.
    catalog: String,
}

/// The stored columns of a metric view: name, type and nullability.
pub(super) type StoredColumn = (String, krishiv_types::DataType, bool);

/// Where the names of a declared view's source resolve: where the view was created, to one of the
/// tables and views it read then.
#[derive(Clone)]
pub(super) struct SourceScope {
    resolved: ResolvedIn,
    sources: Vec<TableIdent>,
}

impl QueryCatalog {
    /// The metric views of declared catalogs this query found so far.
    pub(crate) fn declared_views(&self) -> DeclaredViews {
        DeclaredViews {
            loads: Arc::clone(self.declared_loads()),
            catalog: self.catalog.clone(),
        }
    }
}

/// What a name in a declared view's source is.
enum SourceName {
    /// The full name of a table or view the creation read.
    Read(Vec<String>),
    /// None of them: where the creation would have found it.
    Unread(Vec<String>),
}

impl SourceScope {
    /// Where the view was created.
    pub(super) fn created_in(&self) -> &ResolvedIn {
        &self.resolved
    }

    /// The full name `name` had when the view was created. A name that is none of the view's
    /// sources is taken where the creation looked first, never in the reader's namespace: a bare
    /// name in the first schema of the captured path. A table the creation found in a later one is
    /// then missing, and no other table is read for it.
    fn full_name(&self, name: &[String], case_sensitive: bool) -> SourceName {
        let join = |head: &[String], tail: &[String]| [head, tail].concat();
        let catalog = std::slice::from_ref(&self.resolved.catalog);
        let mut candidates = vec![name.to_vec()];
        let created_in = match name {
            [_] => {
                candidates.extend(self.resolved.path.iter().map(|p| join(p, name)));
                // `system.builtin` and `system.session` hold no tables.
                let first = self
                    .resolved
                    .path
                    .iter()
                    .find(|p| p.first().is_some_and(|c| !c.eq_ignore_ascii_case("system")));
                match first {
                    Some(schema) => join(schema, name),
                    None => join(&join(catalog, &self.resolved.namespace), name),
                }
            }
            [_, _] => join(catalog, name),
            _ => name.to_vec(),
        };
        candidates.push(created_in.clone());
        let same = |a: &[String], b: &[String]| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| same_name(a, b, case_sensitive))
        };
        let found = candidates
            .into_iter()
            .find(|c| self.sources.iter().any(|s| same(&s.parts(), c)));
        match found {
            Some(found) => SourceName::Read(found),
            None => SourceName::Unread(created_in),
        }
    }
}

impl Expander<'_> {
    /// `plan` with the name of a table read replaced by the one it had when the declared view whose
    /// source holds it was created. A `WITH` definition in `scope` keeps its name. A path the
    /// source reads directly (``parquet.`data.parquet` ``) was no table then, so it is made a read
    /// of files here: a table the reader's catalog has under that name never takes it over.
    pub(super) fn source_read(&self, plan: Arc<LogicalPlan>, scope: &[String]) -> Arc<LogicalPlan> {
        let Some(source) = &self.declared_source else {
            return plan;
        };
        let PlanNode::Read(ReadSource::Table {
            name,
            options,
            time_travel,
        }) = &plan.node
        else {
            return plan;
        };
        if let [one] = name.as_slice()
            && scope.iter().any(|c| same_name(c, one, self.case_sensitive))
        {
            return plan;
        }
        let read = match (source.full_name(name, self.case_sensitive), name.as_slice()) {
            (SourceName::Unread(_), [format, path]) if self.is_file_format(format) => {
                let path = OptionValue::from_user("path", path.as_str());
                let read = ReadSource::files(format.clone(), vec![path], options.clone());
                match time_travel {
                    Some(travel) => read.with_time_travel(travel.clone()),
                    None => read,
                }
            }
            (SourceName::Read(full) | SourceName::Unread(full), _) if full != *name => {
                ReadSource::Table {
                    name: full,
                    options: options.clone(),
                    time_travel: time_travel.clone(),
                }
            }
            _ => return plan,
        };
        Arc::new(LogicalPlan::new(PlanNode::Read(read)).with_origin(plan.origin))
    }

    fn is_file_format(&self, name: &str) -> bool {
        (self.stored.and_then(|s| s.file_format)).is_some_and(|is| is(name))
    }

    /// The declared metric view a read of `name` is, in the order the analyzer looks tables up:
    /// the first name of the path that exists. `None` when that is no metric view, or not known yet.
    fn declared_view(
        &self,
        name: &[String],
        stored: &StoredViews<'_>,
        declared: &DeclaredViews,
    ) -> Option<Arc<LoadedMetricView>> {
        let candidates: Vec<Vec<String>> = match name {
            [_] => {
                // A stored view without a frozen path reads its own namespace of the session catalog.
                if self.view_namespace.is_some() && self.view_path.is_none() {
                    return None;
                }
                let path = self.view_path.as_deref().unwrap_or(&stored.path);
                path.iter()
                    .filter(|p| !matches!(p.as_slice(), [c, n] if c == "system" && (n == "builtin" || n == "session")))
                    .map(|p| [p.as_slice(), name].concat())
                    .collect()
            }
            [_, _] => vec![[std::slice::from_ref(&declared.catalog), name].concat()],
            _ => vec![name.to_vec()],
        };
        for candidate in candidates {
            if let [catalog, namespace, table] = candidate.as_slice()
                && same_name(catalog, CATALOG, self.case_sensitive)
            {
                let key = |s: &String| match self.case_sensitive {
                    true => s.clone(),
                    false => s.to_lowercase(),
                };
                if self
                    .catalog
                    .store
                    .table(&key(namespace), &key(table))
                    .is_some()
                {
                    return None;
                }
                continue;
            }
            match declared.loads.view(&candidate, self.case_sensitive) {
                RecordedView::View(view) => return Some(view),
                RecordedView::Nothing => {}
                RecordedView::Unknown => return None,
            }
        }
        None
    }

    /// `plan`, a read of a table, with the declared metric view it names inlined; `None` when it
    /// names none. A view the catalog says exists but does not show is recorded as withheld, which
    /// `Session::authorize_reads_as` refuses. One in a `SQL SECURITY DEFINER` view's text is left as
    /// a read, which fails as a missing table: a declared catalog is asked as the caller, never as
    /// another principal.
    pub(super) fn expand_declared(
        &mut self,
        plan: &Arc<LogicalPlan>,
        stored: &StoredViews<'_>,
    ) -> Result<Option<Arc<LogicalPlan>>, KrishivError> {
        let Some(declared) = stored
            .declared
            .as_ref()
            .filter(|d| self.in_definer.is_empty() && d.loads.views_found() > 0)
        else {
            return Ok(None);
        };
        let PlanNode::Read(ReadSource::Table {
            name,
            options,
            time_travel,
        }) = &plan.node
        else {
            return Ok(None);
        };
        let Some(view) = self.declared_view(name, stored, declared) else {
            return Ok(None);
        };
        // Recorded before the content is looked at: a read of a view the catalog does not show is
        // authorized and audited like any other.
        let parts = view.ident.parts();
        self.record_read(ReadCandidate {
            written: parts.clone(),
            view: None,
            declared: Some(view.ident.clone()),
            withheld: view.content.is_none(),
            connector: false,
        });
        let Some(content) = &view.content else {
            return Ok(None);
        };
        self.inlined_declared += 1;
        let relation_id = || quote_parts(&parts);
        let refused = match time_travel {
            Some(_) => Some(
                krishiv_common::error::UnsupportedFeatureTimeTravel {
                    relation_id: relation_id(),
                }
                .into(),
            ),
            None => crate::catalog::declared::option_travel_refusal(options, relation_id)
                .or_else(|| crate::catalog::declared::option_feed_refusal(options)),
        };
        let done = match refused {
            Some(error) => Err(error),
            None => self.inline_declared(plan, &parts, content, stored),
        };
        // As a stored view's: a failure is raised once the reads are authorized.
        Ok(Some(done.unwrap_or_else(|error| {
            if self.deferred.is_none() {
                self.deferred_in_definer = false;
                self.deferred = Some(error);
            }
            Arc::clone(plan)
        })))
    }

    fn inline_declared(
        &mut self,
        plan: &Arc<LogicalPlan>,
        name: &[String],
        content: &MetricViewContent,
        stored: &StoredViews<'_>,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        let key = quote_parts(name);
        if self.path.contains(&key) {
            return Err(InternalError {
                message: format!("view {key} reads itself"),
            }
            .into());
        }
        let option = |key: &str| {
            let (_, value) = content.options.iter().find(|(k, _)| k == key)?;
            Some(value.as_str())
        };
        let parser = ParserOptions::from_conf(option);
        let ansi =
            option("spark.sql.ansi.enabled").is_none_or(|v| v.trim().eq_ignore_ascii_case("true"));
        let (spec, source, id) = metric_source(&content.yaml, &parser, ansi, stored)?;
        self.metrics.push(MetricSource::new(name.to_vec(), id));
        // None of the reader's context reaches the source: not its path, namespace or temporary views.
        let scope = SourceScope {
            resolved: content.resolved_in.clone(),
            sources: content.sources.clone(),
        };
        let outer_source = self.declared_source.replace(scope);
        let namespace = content.resolved_in.namespace.join(".");
        let outer_namespace = self.view_namespace.replace(namespace);
        let outer_path = self.view_path.take();
        let outer_binding = self.binding.take();
        self.path.push(key);
        let source = self.go(source, &mut Vec::new());
        self.path.pop();
        self.binding = outer_binding;
        self.view_path = outer_path;
        self.view_namespace = outer_namespace;
        self.declared_source = outer_source;
        let source = source?;
        // Nor its temporary functions, written `session.f()`, or its variables: the analyzer refuses
        // them as in a stored view's text.
        self.source_texts.push(Arc::clone(&source));
        let columns = content
            .fields
            .iter()
            .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable));
        metric_read(
            &spec,
            source,
            columns,
            name.to_vec(),
            &parser,
            ansi,
            stored,
            plan,
        )
    }
}

/// The YAML of a metric view read again, its source with its filter as a plan, and the number that
/// source was lowered under.
pub(super) fn metric_source(
    yaml: &str,
    parser: &ParserOptions,
    ansi: bool,
    stored: &StoredViews<'_>,
) -> Result<(MetricViewSpec, Arc<LogicalPlan>, SourceId), KrishivError> {
    let mut spec = crate::metric_view::parse_metric_view_yaml(yaml, parser)?;
    crate::metric_view::bare_expressions(&mut spec, parser);
    let mut text = String::from("SELECT *");
    spec.push_from(&mut text);
    let query = krishiv_sql::parse_query(&text, parser).map_err(|e| e.error)?;
    let id = (stored.next_source)();
    let lowered = krishiv_sql::lower_identified(&query, id, parser.case_sensitive, &[])
        .map_err(|e| e.error)?;
    // The source with its filter: below the `SELECT *`.
    let source = match &lowered.root().node {
        PlanNode::Project { input, .. } => Arc::clone(input),
        _ => Arc::clone(lowered.root()),
    };
    Ok((spec, with_cast_modes(&source, ansi), id))
}

/// The read, in place of `read`, of the metric view `spec` named `name` over its expanded `source`.
#[expect(
    clippy::too_many_arguments,
    reason = "the parts of one node, from two kinds of catalog"
)]
pub(super) fn metric_read(
    spec: &MetricViewSpec,
    source: Arc<LogicalPlan>,
    mut columns: impl Iterator<Item = StoredColumn>,
    name: Vec<String>,
    parser: &ParserOptions,
    ansi: bool,
    stored: &StoredViews<'_>,
    read: &LogicalPlan,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let mut parsed = |c: &MetricViewColumn| {
        let item = krishiv_sql::parse_named_expression(&c.expr, parser).map_err(|e| e.error)?;
        let expr = krishiv_sql::lower_expression(&item.expr, (stored.next_source)())
            .map_err(|e| e.error)?;
        let (name, data_type, nullable) = columns
            .next()
            .unwrap_or_else(|| (c.name.clone(), krishiv_types::DataType::Null, true));
        Ok::<_, KrishivError>(krishiv_plan::MetricColumn {
            name,
            expr: cast_modes(Arc::new(expr), ansi),
            data_type,
            nullable,
        })
    };
    let dimensions = spec
        .dimensions
        .iter()
        .map(&mut parsed)
        .collect::<Result<Vec<_>, _>>()?;
    let measures = spec
        .measures
        .iter()
        .map(&mut parsed)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(
        LogicalPlan::new(PlanNode::MetricViewRead {
            input: source,
            name,
            dimensions,
            measures,
            output: Vec::new(),
            ansi: Some(ansi),
        })
        .with_origin(read.origin),
    ))
}
