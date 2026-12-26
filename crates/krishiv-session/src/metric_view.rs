// SPDX-License-Identifier: Apache-2.0
//! Metric views (P3 4.2-MV): the YAML body of `CREATE VIEW ... WITH METRICS LANGUAGE YAML AS $$...$$`
//! read into a [`MetricViewSpec`], as Spark 4.2's `MetricViewFactory.fromYAML` reads it
//! (`yaml.rs`: Jackson's data binding over YAML events, its errors and their locations).
//!
//! Every failure is `INVALID_METRIC_VIEW_YAML` (42K0L) with Spark's message: the validation
//! messages bare (`Invalid YAML version: 0.2`, `Source cannot be empty`, `Invalid source: ...`),
//! everything else after `Failed to parse YAML: `. A malformed document (a YAML syntax error) keeps
//! that prefix, but the rest of its text is the event parser's, not SnakeYAML's: the one documented
//! difference (design note `P3-metric-views.md` §2).

mod yaml;

use krishiv_common::error::{InvalidMetricViewYaml, KrishivError};
use krishiv_sql::ParserOptions;

/// A metric view's definition, version 0.1, in the order Spark keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MetricViewSpec {
    /// `source`: a table or view name, or a query.
    pub(crate) source: MetricViewSource,
    /// `filter`: a boolean expression over the source, as written.
    pub(crate) filter: Option<String>,
    /// `dimensions`, in YAML order.
    pub(crate) dimensions: Vec<MetricViewColumn>,
    /// `measures`, in YAML order (they follow the dimensions in the view's columns).
    pub(crate) measures: Vec<MetricViewColumn>,
}

impl MetricViewSpec {
    /// Appends ` FROM source [WHERE (filter)]` to `text` and returns where the filter's text sits
    /// in it. The source and the filter each end a line of their own, so one ending in a `--`
    /// comment (an asset name parses with one after it, as Spark's `parseMultipartIdentifier`
    /// reads it) leaves the parenthesis and the clauses built after it in place.
    pub(crate) fn push_from(&self, text: &mut String) -> Option<std::ops::Range<usize>> {
        text.push_str(" FROM ");
        match &self.source {
            MetricViewSource::Asset(name) => {
                text.push_str(name);
                text.push('\n');
            }
            MetricViewSource::Sql(query) => {
                text.push('(');
                text.push_str(query);
                text.push_str("\n)");
            }
        }
        let filter = self.filter.as_ref()?;
        text.push_str(" WHERE (");
        let start = text.len();
        text.push_str(filter);
        let range = start..text.len();
        text.push_str("\n)");
        Some(range)
    }
}

/// Spark's `Source`: a name that parses as a multipart identifier is an asset, else a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MetricViewSource {
    /// `AssetSource`: a table, view or metric view, the text as written.
    Asset(String),
    /// `SQLSource`: a query, the text as written.
    Sql(String),
}

/// One dimension or measure: its name and its SQL expression, as written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MetricViewColumn {
    pub(crate) name: String,
    pub(crate) expr: String,
}

/// Reads a metric view's YAML body (the text between the dollar quotes). `options` are the parse
/// options Spark's `CatalystSqlParser` would see, used to tell a name from a query in `source`.
///
/// # Errors
/// `INVALID_METRIC_VIEW_YAML` with Spark's message.
pub(crate) fn parse_metric_view_yaml(
    text: &str,
    options: &ParserOptions,
) -> Result<MetricViewSpec, KrishivError> {
    yaml::read(text, options).map_err(|message| InvalidMetricViewYaml { message }.into())
}

/// Each column's expression without an alias of its own: Spark parses `expr` with
/// `parseExpression`, which takes a named expression, and aliases the result again with the
/// column's name, so `sum(n) AS subtotal` is the measure `sum(n)` named by the column. The text
/// built over the columns (`.. AS <name>`) must not carry the inner alias, or it would not parse.
/// An expression that does not parse is left as written for the caller's own check to report.
pub(crate) fn bare_expressions(spec: &mut MetricViewSpec, options: &ParserOptions) {
    for c in spec.dimensions.iter_mut().chain(spec.measures.iter_mut()) {
        let Ok(item) = krishiv_sql::parse_named_expression(&c.expr, options) else {
            continue;
        };
        if item.alias.is_some()
            && let Some(bare) = c.expr.get(item.expr.span.start..item.expr.span.end)
        {
            c.expr = bare.to_owned();
        }
    }
}

/// What a metric view's YAML text declares, for a catalog that stores the parts beside the text.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricViewOutline {
    /// `source`, as written.
    pub source: MetricViewOutlineSource,
    /// `filter`, as written.
    pub filter: Option<String>,
    /// `dimensions`, in YAML order.
    pub dimensions: Vec<MetricViewOutlineColumn>,
    /// `measures`, in YAML order.
    pub measures: Vec<MetricViewOutlineColumn>,
}

/// The source of a [`MetricViewOutline`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetricViewOutlineSource {
    /// A table or view name.
    Asset(String),
    /// A query.
    Sql(String),
}

/// A dimension or measure of a [`MetricViewOutline`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricViewOutlineColumn {
    /// The name the YAML gives it.
    pub name: String,
    /// Its SQL expression, without an alias of its own.
    pub expr: String,
}

/// Reads a metric view's YAML text into its parts, under the session settings it was created with
/// (`options`, the pairs of [`MetricViewContent::options`](krishiv_plan::analyzer::MetricViewContent)).
///
/// # Errors
/// `INVALID_METRIC_VIEW_YAML` with Spark's message.
pub fn metric_view_outline(
    yaml: &str,
    options: &[(String, String)],
) -> Result<MetricViewOutline, KrishivError> {
    let options = ParserOptions::from_conf(|key| {
        options
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    });
    let mut spec = parse_metric_view_yaml(yaml, &options)?;
    bare_expressions(&mut spec, &options);
    let columns = |columns: Vec<MetricViewColumn>| {
        columns
            .into_iter()
            .map(|c| MetricViewOutlineColumn {
                name: c.name,
                expr: c.expr,
            })
            .collect()
    };
    Ok(MetricViewOutline {
        source: match spec.source {
            MetricViewSource::Asset(name) => MetricViewOutlineSource::Asset(name),
            MetricViewSource::Sql(query) => MetricViewOutlineSource::Sql(query),
        },
        filter: spec.filter,
        dimensions: columns(spec.dimensions),
        measures: columns(spec.measures),
    })
}

#[cfg(test)]
mod tests;
