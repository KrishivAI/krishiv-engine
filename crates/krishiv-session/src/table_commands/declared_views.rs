// SPDX-License-Identifier: Apache-2.0
//! The metric views of a declared catalog: `CREATE [OR REPLACE] VIEW ... WITH METRICS`, `DROP VIEW`
//! and the refusals of `DROP TABLE` and `ALTER VIEW` on one (design note
//! `0.4-MV-E1-metric-view-ddl.md`). Spark's v2 commands are the reference, whose errors differ from
//! the session catalog's v1 ones: they name three parts and `OR REPLACE` replaces.

use krishiv_common::error::{
    CreateViewWithIfNotExistsAndReplace, ExpectViewNotTableNoAlternative, InternalError,
    KrishivError, KrishivMetricViewAlterAs, TableOrViewAlreadyExists, ViewNotFound,
    WrongCommandForObjectType,
};
use krishiv_common::names::quote_parts;
use krishiv_plan::analyzer::{
    Catalog, CatalogViews, CreateMetricViewOutcome, CreateMetricViewRequest, ExistingKind,
    MetricField, MetricFieldKind, MetricViewContent, NameForm, ResolvedIn, Securable, TableIdent,
};
use krishiv_sql::ast::{AlterView, AlterViewAction, CreateMetricView};

use super::declared_ddl::ident;
use super::metric_view::{MetricViewParts, PreparedMetricView, whole_statement};
use super::unsupported;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::store::MetricColumnKind;

impl Session {
    /// Creates the metric view `name` (canonical catalog first) in its declared catalog. The view is
    /// analyzed first: a failure there leaves the catalog untouched, an existing view included.
    pub(super) async fn create_declared_metric_view(
        &self,
        v: &CreateMetricView,
        original: &str,
        name: &[String],
        parts: MetricViewParts,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        if v.or_replace && v.if_not_exists {
            let statement = original.get(v.span.start..v.span.end).unwrap_or(original);
            return Err(whole_statement(
                CreateViewWithIfNotExistsAndReplace {
                    view_name: name.join("."),
                }
                .into(),
                statement,
            ));
        }
        let (id, catalog) = self.declared_view_catalog(name)?;
        let views = views_of(&*catalog, &id)?;
        let shown = quote_parts(name);
        let PreparedMetricView {
            columns,
            properties,
            analysis,
        } = self
            .prepare_metric_view(v, original, &shown, &parts, env)
            .await?;
        let mut fields = Vec::with_capacity(columns.len());
        for c in columns {
            let Some(metric) = c.metric else {
                return Err(InternalError {
                    message: format!("the metric view column `{}` has no kind", c.name),
                }
                .into());
            };
            fields.push(MetricField {
                name: c.name,
                kind: match metric.kind {
                    MetricColumnKind::Dimension => MetricFieldKind::Dimension,
                    MetricColumnKind::Measure => MetricFieldKind::Measure,
                },
                expr: metric.expr,
                data_type: c.data_type,
                nullable: c.nullable,
                char_varchar: c.char_varchar,
                comment: c.comment,
            });
        }
        // The catalog objects the view reads, once each. A name that was only checked (a miss on the
        // SQL path, a file path) is none; a view inlined before the analysis always is one.
        let analyzed = &analysis.analyzed;
        let mut sources: Vec<TableIdent> = Vec::new();
        for used in &analyzed.securables {
            let read = match &used.securable {
                Securable::Table(t) if analyzed.found.contains(t) => t,
                Securable::View(t) => t,
                _ => continue,
            };
            if !sources.contains(read) {
                sources.push(read.clone());
            }
        }
        let resolver = &env.analysis.catalogs;
        let request = CreateMetricViewRequest {
            ident: id,
            content: MetricViewContent {
                yaml: v.body.clone(),
                options: metric_view_options(env),
                fields,
                sources,
                resolved_in: ResolvedIn {
                    catalog: resolver.current_catalog().to_owned(),
                    namespace: resolver.current_namespace().to_vec(),
                    path: resolver.sql_path(),
                },
                properties: properties.into_iter().collect(),
                comment: v.comment.clone(),
            },
            or_replace: v.or_replace,
            if_not_exists: v.if_not_exists,
            if_version: None,
            statement_id: crate::session::job_uuid(),
        };
        match views.create_metric_view(&request).await? {
            CreateMetricViewOutcome::Done => {}
            CreateMetricViewOutcome::Exists(_) if v.if_not_exists => {}
            CreateMetricViewOutcome::Exists(Some(ExistingKind::Table)) if v.or_replace => {
                return Err(ExpectViewNotTableNoAlternative {
                    table_name: shown,
                    operation: "CREATE OR REPLACE VIEW".to_owned(),
                }
                .into());
            }
            _ => {
                return Err(TableOrViewAlreadyExists {
                    relation_name: shown,
                }
                .into());
            }
        }
        self.empty_frame().await
    }

    /// `DROP VIEW [IF EXISTS]` of `name` (canonical catalog first) in a declared catalog.
    pub(crate) async fn drop_declared_view(
        &self,
        name: &[String],
        if_exists: bool,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let (id, catalog) = self.declared_view_catalog(name)?;
        let dropped = views_of(&*catalog, &id)?
            .drop_metric_view(&id, &crate::session::job_uuid())
            .await?;
        if dropped {
            return Ok(());
        }
        // `DropViewExec`: a table of that name is told before a missing view, `IF EXISTS` or not.
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        if catalog
            .load_table(&id, krishiv_plan::TableRead::Current, form)
            .await?
            .is_some()
        {
            return Err(WrongCommandForObjectType {
                operation: "DROP VIEW".to_owned(),
                required_type: "VIEW".to_owned(),
                object_name: name.join("."),
                found_type: "TABLE".to_owned(),
                alternative: "DROP TABLE".to_owned(),
            }
            .into());
        }
        if if_exists {
            return Ok(());
        }
        Err(ViewNotFound {
            relation_name: name.get(1..).unwrap_or(name).join("."),
        }
        .into())
    }

    /// Refuses `ALTER VIEW` of a view in a declared catalog. `AS query` on a metric view
    /// has its own error (Spark raises an internal one, "Unexpected ViewSchemaMode"); anything else is not
    /// supported yet.
    pub(super) async fn refuse_declared_alter_view(
        &self,
        a: &AlterView,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        // A global temporary view belongs to the session, whatever catalog is current.
        let parts = crate::access::ddl_parts(&a.name, env)?;
        if let [first, _] = parts.as_slice()
            && first.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
        {
            return Ok(());
        }
        let Some(name) = self.declared_parts(parts, env) else {
            return Ok(());
        };
        let (id, catalog) = self.declared_view_catalog(&name)?;
        // An SQL view of the catalog is altered by `declared_alter_view`.
        if super::declared_sql_views::stored_views(&*catalog).is_some() {
            let metric = match catalog.as_views() {
                Some(views) => views.load_metric_view(&id).await?.is_some(),
                None => false,
            };
            if !metric {
                return Ok(());
            }
        }
        if matches!(a.action, AlterViewAction::SetQuery { .. })
            && views_of(&*catalog, &id)?
                .load_metric_view(&id)
                .await?
                .is_some()
        {
            return Err(KrishivMetricViewAlterAs {
                view_name: quote_parts(&id.parts()),
            }
            .into());
        }
        Err(unsupported(&format!(
            "ALTER VIEW on a view of the catalog `{}`",
            id.catalog
        )))
    }

    fn declared_view_catalog(
        &self,
        name: &[String],
    ) -> Result<(TableIdent, std::sync::Arc<dyn Catalog>), KrishivError> {
        let id = ident(name)
            .ok_or_else(|| unsupported("a view of a declared catalog without a namespace"))?;
        let catalog = self
            .declared_catalogs()
            .catalog(&id.catalog)
            .ok_or_else(|| unsupported(&format!("views in the catalog `{}`", id.catalog)))?;
        Ok((id, catalog))
    }
}

/// `DROP TABLE` of a name that holds no table fails when it is a metric view, `IF EXISTS` or not.
pub(super) async fn refuse_drop_table_of_view(
    catalog: &dyn Catalog,
    id: &TableIdent,
    name: &[String],
) -> Result<(), KrishivError> {
    let Some(views) = catalog.as_views() else {
        return Ok(());
    };
    if views.load_metric_view(id).await?.is_none() {
        return Ok(());
    }
    Err(WrongCommandForObjectType {
        operation: "DROP TABLE".to_owned(),
        required_type: "TABLE".to_owned(),
        object_name: name.join("."),
        found_type: "VIEW".to_owned(),
        alternative: "DROP VIEW".to_owned(),
    }
    .into())
}

/// The metric views of `catalog`.
fn views_of<'a>(
    catalog: &'a dyn Catalog,
    id: &TableIdent,
) -> Result<&'a dyn CatalogViews, KrishivError> {
    catalog.as_views().ok_or_else(|| {
        krishiv_common::error::MissingCatalogAbilityViews {
            plugin: id.catalog.clone(),
        }
        .into()
    })
}

/// The settings the view's text is read under, as the keys `ParserOptions::from_conf` reads. What
/// follows from the Spark version of the session is not a setting and is left out.
fn metric_view_options(env: &QueryEnv) -> Vec<(String, String)> {
    let p = &env.parser;
    let flags = [
        ("spark.sql.ansi.enabled", env.analysis.conf.ansi),
        (
            "spark.sql.ansi.relationPrecedence",
            p.ansi_relation_precedence,
        ),
        (
            "spark.sql.ansi.enforceReservedKeywords",
            p.enforce_reserved_keywords,
        ),
        (
            "spark.sql.ansi.doubleQuotedIdentifiers",
            p.double_quoted_identifiers,
        ),
        (
            "spark.sql.legacy.setopsPrecedence.enabled",
            p.legacy_setops_precedence,
        ),
        (
            "spark.sql.parser.escapedStringLiterals",
            p.escaped_string_literals,
        ),
        ("spark.sql.legacy.bangEqualsNot", p.legacy_bang_equals_not),
        (
            "spark.sql.legacy.identifierClause",
            p.legacy_identifier_clause,
        ),
        ("spark.sql.legacy.interval.enabled", p.legacy_interval),
        (
            "spark.sql.legacy.consecutiveStringLiterals.enabled",
            p.consecutive_string_literals,
        ),
        (
            "spark.sql.parser.singleCharacterPipeOperator.enabled",
            p.single_character_pipe_operator,
        ),
        ("spark.sql.caseSensitive", p.case_sensitive),
        (
            "spark.sql.legacy.viewSchemaBindingMode",
            p.view_schema_binding,
        ),
        (
            "spark.sql.parser.quotedRegexColumnNames",
            p.quoted_regex_column_names,
        ),
        (
            "spark.sql.legacy.parser.havingWithoutGroupByAsWhere",
            p.having_without_group_by_as_where,
        ),
        (
            "spark.sql.collation.schemaLevel.enabled",
            p.schema_level_collations,
        ),
        (
            "spark.sql.timestampNanosTypes.enabled",
            p.timestamp_nanos_types,
        ),
        ("spark.sql.join.asofJoin.enabled", p.asof_join),
        (
            "spark.sql.timeTravel.atSyntax.enabled",
            p.time_travel_at_syntax,
        ),
        (
            "krishiv.experimental.streaming.temporalJoin.enabled",
            p.temporal_join,
        ),
        (
            "krishiv.experimental.streaming.lookupJoin.enabled",
            p.lookup_join,
        ),
        ("spark.sql.crossJoin.enabled", p.cross_join),
    ];
    let mut options: Vec<(String, String)> = flags
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.to_string()))
        .collect();
    let timestamp = if p.timestamp_ntz {
        "TIMESTAMP_NTZ"
    } else {
        "TIMESTAMP_LTZ"
    };
    options.push(("spark.sql.timestampType".to_owned(), timestamp.to_owned()));
    options.push((
        "spark.sql.sources.bucketing.maxBuckets".to_owned(),
        p.max_buckets.to_string(),
    ));
    options.sort();
    options
}

#[cfg(test)]
mod tests {
    use super::metric_view_options;

    /// Exports the options of a session with `settings` and reads them back in another session.
    fn round_trip(settings: &[(&str, &str)]) {
        let session = crate::session::Session::builder().build().unwrap();
        for (key, value) in settings {
            session.conf().set(key, value).unwrap();
        }
        let env = session.query_env();
        let options = metric_view_options(&env);
        let other = crate::session::Session::builder().build().unwrap();
        for (key, value) in &options {
            other.conf().set(key, value).unwrap();
        }
        let read = other.query_env();
        assert_eq!(read.parser, env.parser);
        assert_eq!(read.analysis.conf.ansi, env.analysis.conf.ansi);
        assert_eq!(metric_view_options(&read), options);
    }

    #[test]
    fn the_exported_options_read_back_as_the_same_parser_options() {
        round_trip(&[
            ("spark.sql.ansi.enabled", "false"),
            ("spark.sql.caseSensitive", "true"),
            ("spark.sql.timestampType", "TIMESTAMP_NTZ"),
            ("spark.sql.parser.escapedStringLiterals", "true"),
            ("spark.sql.sources.bucketing.maxBuckets", "7"),
        ]);
    }

    /// `a, b FULL OUTER JOIN c` joins in another order under this option.
    #[test]
    fn the_relation_precedence_option_reads_back() {
        let settings = [
            ("spark.sql.ansi.enabled", "true"),
            ("spark.sql.ansi.relationPrecedence", "true"),
        ];
        let session = crate::session::Session::builder().build().unwrap();
        for (key, value) in settings {
            session.conf().set(key, value).unwrap();
        }
        assert!(session.query_env().parser.ansi_relation_precedence);
        round_trip(&settings);
    }
}
