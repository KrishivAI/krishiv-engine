// SPDX-License-Identifier: Apache-2.0
//! Metric views in a catalog that keeps them ([`CatalogViews`]): the optional ability behind
//! `CREATE [OR REPLACE] VIEW .. WITH METRICS`, `DROP VIEW` and the read of a metric view by a
//! catalog's three-part name. A catalog without it refuses these statements with
//! `MISSING_CATALOG_ABILITY.VIEWS`.

use krishiv_common::error::KrishivError;
use krishiv_types::DataType;

use super::{BoxFuture, Catalog, TableIdent};

/// Where a metric view's names resolve: what was current when it was created.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResolvedIn {
    /// The current catalog.
    pub catalog: String,
    /// The current namespace of that catalog.
    pub namespace: Vec<String>,
    /// The SQL path, each entry a catalog and a namespace.
    pub path: Vec<Vec<String>>,
}

/// Whether a metric view's field is grouped by or aggregated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricFieldKind {
    /// A dimension.
    Dimension,
    /// A measure.
    Measure,
}

/// One field of a metric view: its output column and the YAML it comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricField {
    /// The column name.
    pub name: String,
    /// A dimension or a measure.
    pub kind: MetricFieldKind,
    /// The YAML `expr`, as written.
    pub expr: String,
    /// The column's type.
    pub data_type: DataType,
    /// Whether the column can be null.
    pub nullable: bool,
    /// The declared `CHAR(n)` / `VARCHAR(n)` type of a string column.
    pub char_varchar: Option<String>,
    /// The column's comment.
    pub comment: Option<String>,
}

/// A metric view's definition, the same when it is written and when it is read back.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetricViewContent {
    /// The YAML, as written.
    pub yaml: String,
    /// The parse options it was created under, by configuration key, the ANSI mode included.
    pub options: Vec<(String, String)>,
    /// The fields, in output order.
    pub fields: Vec<MetricField>,
    /// The tables and views it reads, by full name, each once.
    pub sources: Vec<TableIdent>,
    /// Where its names resolve.
    pub resolved_in: ResolvedIn,
    /// The table properties.
    pub properties: Vec<(String, String)>,
    /// The comment.
    pub comment: Option<String>,
}

/// A `CREATE [OR REPLACE] VIEW [IF NOT EXISTS] .. WITH METRICS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateMetricViewRequest {
    /// The view's full name.
    pub ident: TableIdent,
    /// Its definition.
    pub content: MetricViewContent,
    /// `OR REPLACE`: replaces a view of that name, never a table.
    pub or_replace: bool,
    /// `IF NOT EXISTS`: an object of that name is left as it is.
    pub if_not_exists: bool,
    /// Replace only this version; `None` replaces any.
    pub if_version: Option<String>,
    /// The statement's id, the same on every try of one statement, so a catalog can answer a
    /// repeated request with the first one's result.
    pub statement_id: String,
}

/// What a catalog did with a [`CreateMetricViewRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateMetricViewOutcome {
    /// The view was created or replaced.
    Done,
    /// Nothing was written: an object of that name exists, of this kind when the catalog tells it.
    Exists(Option<ExistingKind>),
}

/// What kind of object holds a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExistingKind {
    /// A table.
    Table,
    /// A view with a query.
    View,
    /// A metric view.
    MetricView,
}

/// A metric view as a catalog returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedMetricView {
    /// The view's name as the catalog spells it.
    pub ident: TableIdent,
    /// Its version: another one after every replace.
    pub version: String,
    /// Its definition; `None` when the caller may see that the view exists but not read it.
    pub content: Option<MetricViewContent>,
}

/// A catalog that keeps metric views ([`Catalog::as_views`]).
pub trait CatalogViews: Catalog {
    /// Creates or replaces a metric view. An object that holds the name is an outcome, not an
    /// error, so the caller can report it as the statement asks.
    fn create_metric_view<'a>(
        &'a self,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>>;

    /// The metric view `ident`; `None` when no metric view has that name.
    fn load_metric_view<'a>(
        &'a self,
        ident: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>>;

    /// Drops the metric view `ident`. Returns whether there was one.
    fn drop_metric_view<'a>(
        &'a self,
        ident: &'a TableIdent,
        statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;
}
