// SPDX-License-Identifier: Apache-2.0
//! The schema binding modes of permanent views (Spark 4.2's `ViewSchemaMode`).
//!
//! A permanent view stores its columns (names, types) and the names its query output had at creation. A read
//! inlines the view's query (`catalog.rs`) and, by the view's mode:
//! - `BINDING`: finds each stored column by its query name and up-casts it to the stored type; a type that does
//!   not up-cast is `CANNOT_UP_CAST_DATATYPE` (Spark's `UpCast`);
//! - `COMPENSATION`: finds the columns by name and casts them with ANSI casts;
//! - `TYPE EVOLUTION`: finds the columns by name and keeps the query's types, which the view then stores;
//! - `EVOLUTION`: is the query's output, whose schema (names, types, count) the view then stores.
//!
//! A stored column whose name the query no longer outputs (as often as it did) is
//! `INCOMPATIBLE_VIEW_SCHEMA_CHANGE` in every mode but `EVOLUTION`. With `spark.sql.legacy.viewSchemaBindingMode`
//! off a view has no mode: it compensates, or up-casts when `spark.sql.legacy.viewSchemaCompensation` is off.
//!
//! The checks need the types of the view query's output, which the inlining (before binding) does not know: the
//! session analyzes each inlined view query once more ([`check_read`]) before the whole query is analyzed, and
//! stores the evolved schemas once that analysis succeeded (Spark's `ViewSyncSchemaToMetaStore`).

use std::sync::Arc;

use krishiv_common::config::{
    Config, ConfigValue, ICEBERG_VIEW_SCHEMA_BINDING_MODE, LEGACY_VIEW_SCHEMA_BINDING_MODE,
    LEGACY_VIEW_SCHEMA_COMPENSATION, lookup,
};
use krishiv_common::error::{
    CannotUpCastDatatype, ColumnOrdinalOutOfBounds, IncompatibleViewSchemaChange, KrishivError,
    KrishivUnsupportedFeature,
};
use krishiv_common::names::check_column_name_duplication;
use krishiv_plan::analyzer::{
    AnalyzedPlan, CtePrecedencePolicy, MetastoreViewRules, SparkProfile, StoredView, can_up_cast,
};
use krishiv_plan::{
    AttrId, BoundColumn, ColumnRef, Expr, ExprNode, LogicalPlan, Origin, PlanNode, ReadSource,
};
use krishiv_sql::ParserOptions;
use krishiv_sql::ast::SchemaBinding;
use krishiv_types::DataType;

use crate::store::{CatalogTable, StoreColumn, ViewSchemaMode};

/// `spark.sql.legacy.viewSchemaBindingMode` (default true).
pub(crate) fn binding_enabled(config: &Config) -> bool {
    config
        .get(&LEGACY_VIEW_SCHEMA_BINDING_MODE)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(true)
}

/// `spark.sql.legacy.viewSchemaCompensation` (default true).
pub(crate) fn compensation(config: &Config) -> bool {
    config
        .get(&LEGACY_VIEW_SCHEMA_COMPENSATION)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(true)
}

/// Whether a read of a catalog's view up-casts its columns: `spark.sql.iceberg.view.schema-binding-mode` is
/// `BINDING` (the default) and not `COMPENSATION`.
fn catalog_view_up_casts(config: &Config) -> bool {
    config
        .get(&ICEBERG_VIEW_SCHEMA_BINDING_MODE)
        .and_then(ConfigValue::as_str)
        != Some("COMPENSATION")
}

/// The mode `CREATE VIEW` stores (Spark's `visitSchemaBinding` and `visitCreateView`): the written one, `EVOLUTION`
/// with a column list being `TYPE EVOLUTION`; unwritten, `COMPENSATION` or `BINDING` by
/// `viewSchemaCompensation`; none at all while the feature is off (the parser refused a written one then).
pub(crate) fn create_mode(
    written: Option<SchemaBinding>,
    has_column_list: bool,
    config: &Config,
) -> Option<ViewSchemaMode> {
    if !binding_enabled(config) {
        return None;
    }
    Some(match written {
        None if compensation(config) => ViewSchemaMode::Compensation,
        None => ViewSchemaMode::Binding,
        Some(mode) => match from_ast(mode) {
            ViewSchemaMode::Evolution if has_column_list => ViewSchemaMode::TypeEvolution,
            mode => mode,
        },
    })
}

/// The stored mode of a written `WITH SCHEMA ...`.
pub(crate) fn from_ast(mode: SchemaBinding) -> ViewSchemaMode {
    match mode {
        SchemaBinding::Compensation => ViewSchemaMode::Compensation,
        SchemaBinding::TypeEvolution => ViewSchemaMode::TypeEvolution,
        SchemaBinding::Evolution => ViewSchemaMode::Evolution,
        // `SchemaBinding` is non-exhaustive; Spark's last case is `BINDING`.
        _ => ViewSchemaMode::Binding,
    }
}

/// The mode a view reads by (`CatalogTable.viewSchemaMode`): `None` (Spark's `SchemaUnsupported`) while
/// `viewSchemaBindingMode` is off, else the stored one, `BINDING` for a view stored without one.
pub(crate) fn effective_mode(
    stored: Option<ViewSchemaMode>,
    enabled: bool,
) -> Option<ViewSchemaMode> {
    enabled.then(|| stored.unwrap_or(ViewSchemaMode::Binding))
}

/// How a read projects the stored columns from the view query's output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadProjection {
    /// By query name, cast to the stored type (an up-cast or an ANSI cast: an up-cast cannot fail).
    Cast,
    /// By query name, renamed to the stored name, in the query's type.
    Rename,
    /// The query's output as it is.
    Output,
}

/// The mode a view of a Hive metastore reads by: the stored one, `BINDING` for one Krishiv does not know. `None` for
/// other catalogs' views, which follow `spark.sql.iceberg.view.schema-binding-mode`.
pub(crate) fn catalog_view_mode(view: &StoredView, enabled: bool) -> Option<ViewSchemaMode> {
    let rules = view.metastore.as_ref()?;
    let stored = rules.schema_mode.as_deref().map(|mode| {
        [
            ViewSchemaMode::Compensation,
            ViewSchemaMode::TypeEvolution,
            ViewSchemaMode::Evolution,
        ]
        .into_iter()
        .find(|m| m.as_str().eq_ignore_ascii_case(mode))
        .unwrap_or(ViewSchemaMode::Binding)
    });
    effective_mode(stored, enabled)
}

/// The settings Spark captures with a view that change what its text gives when it runs, with Spark's default, which
/// a view that stores none has. Spark applies them to the text alone; here a text runs under the reader's, so they
/// must be the same. The settings of the parser and of `WITH` are applied instead ([`view_parser`], [`view_ctes`]), and so is the
/// ANSI mode ([`view_ansi`]).
const VIEW_SETTINGS: [(&str, Option<&str>); 3] = [
    ("spark.sql.session.timeZone", None),
    ("spark.sql.mapKeyDedupPolicy", Some("EXCEPTION")),
    ("spark.sql.legacy.timeParserPolicy", Some("CORRECTED")),
];

const ANSI: &str = "spark.sql.ansi.enabled";

/// Refuses `view`, of a Hive metastore, when it was made under a setting that changes its rows and the reader's differs.
/// The other settings it stores are ignored: a metastore is outside data and sets nothing here.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE`, with the setting to change.
pub(crate) fn check_view_settings(view: &StoredView, config: &Config) -> Result<(), KrishivError> {
    let Some(rules) = &view.metastore else {
        return Ok(());
    };
    for (key, default) in VIEW_SETTINGS {
        let Some(captured) = rules.settings.get(key).map(String::as_str).or(default) else {
            continue;
        };
        let reader = match lookup(key) {
            Some(entry) => config.text(entry),
            None => config.get_unregistered(key).map(str::to_owned),
        };
        let reader = reader.as_deref().or(default).unwrap_or_default();
        let same = captured.eq_ignore_ascii_case(reader)
            || (key == "spark.sql.session.timeZone" && is_utc(captured) && is_utc(reader));
        if !same {
            // The stored text goes to the log only: it is outside data.
            tracing::debug!(target: "krishiv::catalog", view = %view.ident, key, captured, "a view was made under another setting");
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "reading view {}, which was made with another value of `{key}` than this session's (set `{key}` \
                     to the value in the view's properties, or to Spark's default when they have none, to read it)",
                    view.ident
                ),
            }
            .into());
        }
    }
    Ok(())
}

/// The ANSI mode the text of a view runs in, `None` for one of no Hive metastore: the mode stored with it. For a view that
/// stores none it is never the reader's: Spark 3.5 has it off, its default; Spark 4 has it on for a view made by Spark 4 and
/// off for an older one or one that names no version (4.0.0 alone had it on for all; 4.0 here is as 4.0.1 and later).
pub(crate) fn view_ansi(view: &StoredView, profile: SparkProfile) -> Option<bool> {
    let rules = view.metastore.as_ref()?;
    let made_by_spark_4 = || {
        let version = view.properties.get("spark.sql.create.version");
        profile >= SparkProfile::V4_0 && version.is_some_and(|v| v.starts_with("4."))
    };
    let stored = rules.settings.get(ANSI).map(|v| is_true(v));
    Some(stored.unwrap_or_else(made_by_spark_4))
}

fn is_true(value: &str) -> bool {
    value.trim().eq_ignore_ascii_case("true")
}

/// Whether a bare `TIMESTAMP` in the text of a Hive metastore's view is `TIMESTAMP_NTZ`, as when the view was made.
pub(crate) fn view_ntz(rules: &MetastoreViewRules) -> bool {
    rules
        .settings
        .get("spark.sql.timestampType")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("TIMESTAMP_NTZ"))
}

/// How the text of a Hive metastore's view parses: the type of a bare `TIMESTAMP`, double-quoted identifiers and the
/// reserved keywords as when the view was made, Spark's default for what it does not store, and the rest as the
/// reader's. The last two hold in ANSI mode only: `ansi`, the text's own ([`view_ansi`]).
pub(crate) fn view_parser(
    rules: &MetastoreViewRules,
    reader: ParserOptions,
    ansi: bool,
) -> ParserOptions {
    let setting = |key: &str| rules.settings.get(key).map(|v| v.trim());
    let on = |key: &str| setting(key).is_some_and(is_true);
    ParserOptions {
        timestamp_ntz: view_ntz(rules),
        double_quoted_identifiers: ansi && on("spark.sql.ansi.doubleQuotedIdentifiers"),
        enforce_reserved_keywords: ansi && on("spark.sql.ansi.enforceReservedKeywords"),
        ..reader
    }
}

/// How the `WITH`s of a Hive metastore's view resolve: by the policy it was made under, `CORRECTED` when it stores none
/// or one Spark does not have.
pub(crate) fn view_ctes(rules: &MetastoreViewRules) -> CtePrecedencePolicy {
    rules
        .settings
        .get("spark.sql.legacy.ctePrecedencePolicy")
        .and_then(|v| CtePrecedencePolicy::from_value(v))
        .unwrap_or_default()
}

/// Whether `zone` is a name of UTC.
fn is_utc(zone: &str) -> bool {
    ["UTC", "Etc/UTC", "GMT", "Etc/GMT", "Z", "+00:00"]
        .iter()
        .any(|name| name.eq_ignore_ascii_case(zone))
}

/// The projection of a read by mode.
pub(crate) const fn projection(mode: Option<ViewSchemaMode>) -> ReadProjection {
    match mode {
        Some(ViewSchemaMode::TypeEvolution) => ReadProjection::Rename,
        Some(ViewSchemaMode::Evolution) => ReadProjection::Output,
        _ => ReadProjection::Cast,
    }
}

/// The names a view read finds its stored columns by in `input`, the inlined view query: the query's output names
/// (`query`). A query that repeats a name (ignoring case) is renamed by position to names of its own
/// ([`repeats_names`]), so the stored types and comments still apply; once the query is analyzed, [`check_read`]
/// finds each stored column by name and ordinal (Spark's `GetViewColumnByNameAndOrdinal`) and [`apply_renames_keeping`]
/// replaces that rename by one of the query's current width, so a base table whose columns changed order or count
/// reads as Spark reads it. Not yet for the views a SQL function's body reads (`sql_functions.rs` inlines them
/// without the checks): those are still read by position (open item in `ops/queue-opus-b2.md`).
pub(crate) fn read_names(
    input: Arc<LogicalPlan>,
    query: &[String],
    alias: &str,
    origin: Origin,
) -> (Arc<LogicalPlan>, Vec<String>) {
    if !repeats_names(query) {
        return (input, query.to_vec());
    }
    let names: Vec<String> = (0..query.len()).map(read_name).collect();
    (
        rename_by_position(input, alias, names.clone(), origin),
        names,
    )
}

/// Whether `query` repeats a name, ignoring case: a view read then renames the query's columns ([`read_names`]).
pub(crate) fn repeats_names(query: &[String]) -> bool {
    let mut seen = std::collections::HashSet::new();
    !query.iter().all(|c| seen.insert(c.to_lowercase()))
}

/// The name a renamed view read gives the query column its `i`-th stored column is read from.
pub(crate) fn read_name(i: usize) -> String {
    format!("__krishiv_view_column_{i}")
}

/// The rename of a repeated-name view read, once its query is analyzed: the `SubqueryAlias` over `query` (the
/// inlined query, by identity) takes `columns`, one name per column the query outputs now.
#[derive(Debug, Clone)]
pub(crate) struct ReadRename {
    query: Arc<LogicalPlan>,
    columns: Vec<String>,
}

/// The rename of a view read whose `query` output (`width` columns) holds the `i`-th stored column at `positions[i]`:
/// those take the names the read's projection reads, the others names it never reads.
fn read_rename(query: &Arc<LogicalPlan>, positions: &[usize], width: usize) -> ReadRename {
    let mut columns: Vec<String> = (0..width)
        .map(|i| format!("__krishiv_view_unread_{i}"))
        .collect();
    for (i, &p) in positions.iter().enumerate() {
        if let Some(c) = columns.get_mut(p) {
            *c = read_name(i);
        }
    }
    ReadRename {
        query: Arc::clone(query),
        columns,
    }
}

/// `plan` with the renames of `renames` in place: each `SubqueryAlias` whose input is a rename's query (the same
/// `Arc`, as inlined) takes the rename's columns; subquery plans included. Also each set of `texts` (queries kept by
/// node identity: the trusted definer view queries, P3-T062 review B1, and the stored views' texts, review r5 Z1)
/// mapped to the nodes that replace them in the renamed plan, one set out per set in.
pub(crate) fn apply_renames_keeping(
    plan: &Arc<LogicalPlan>,
    renames: &[ReadRename],
    texts: &[&krishiv_plan::analyzer::views::DefinerTexts],
) -> (
    Arc<LogicalPlan>,
    Vec<krishiv_plan::analyzer::views::DefinerTexts>,
) {
    if renames.is_empty() {
        return (
            Arc::clone(plan),
            texts.iter().map(|t| (*t).clone()).collect(),
        );
    }
    let mut kept = Kept {
        texts: texts.to_vec(),
        found: vec![Vec::new(); texts.len()],
    };
    let out = renamed(plan, renames, &mut kept);
    (
        out,
        kept.found
            .into_iter()
            .map(krishiv_plan::analyzer::views::DefinerTexts::new)
            .collect(),
    )
}

/// The rebuilt nodes of the queries kept by identity a rename walk passes, per set (see
/// [`apply_renames_keeping`]).
#[derive(Default)]
struct Kept<'a> {
    texts: Vec<&'a krishiv_plan::analyzer::views::DefinerTexts>,
    found: Vec<Vec<Arc<LogicalPlan>>>,
}

fn renamed(
    plan: &Arc<LogicalPlan>,
    renames: &[ReadRename],
    kept: &mut Kept<'_>,
) -> Arc<LogicalPlan> {
    let out = rename_node(plan, renames, kept);
    for (texts, found) in kept.texts.iter().zip(kept.found.iter_mut()) {
        if texts.contains(plan) {
            found.push(Arc::clone(&out));
        }
    }
    out
}

fn rename_node(
    plan: &Arc<LogicalPlan>,
    renames: &[ReadRename],
    kept: &mut Kept<'_>,
) -> Arc<LogicalPlan> {
    if renames.is_empty() {
        return Arc::clone(plan);
    }
    let found = match &plan.node {
        PlanNode::SubqueryAlias { input, .. } => {
            renames.iter().find(|r| Arc::ptr_eq(&r.query, input))
        }
        _ => None,
    };
    let rebuilt: Result<_, std::convert::Infallible> =
        Arc::clone(plan).map_children(|child| Ok(renamed(&child, renames, kept)));
    let Ok(rebuilt) =
        rebuilt.and_then(|p| p.map_expressions(|e| Ok(rename_expr(&e, renames, kept))));
    match (found, &rebuilt.node) {
        (Some(rename), PlanNode::SubqueryAlias { input, alias, .. }) => Arc::new(
            LogicalPlan::new(PlanNode::SubqueryAlias {
                input: Arc::clone(input),
                alias: alias.clone(),
                columns: rename.columns.clone(),
            })
            .with_origin(rebuilt.origin),
        ),
        _ => rebuilt,
    }
}

/// `expr` with the renames applied to the subquery plans inside it.
fn rename_expr(expr: &Arc<Expr>, renames: &[ReadRename], kept: &mut Kept<'_>) -> Arc<Expr> {
    let mapped: Result<_, std::convert::Infallible> =
        Arc::clone(expr).map_children(|child| Ok(rename_expr(&child, renames, kept)));
    let Ok(expr) = mapped;
    if let ExprNode::Subquery { kind, plan } = &expr.node {
        let renamed = renamed(plan, renames, kept);
        if !Arc::ptr_eq(&renamed, plan) {
            return Arc::new(Expr {
                node: ExprNode::Subquery {
                    kind: kind.clone(),
                    plan: renamed,
                },
                origin: expr.origin,
            });
        }
    }
    expr
}

/// `input` with its columns renamed by position to `names` (a `SubqueryAlias` with a column list).
pub(crate) fn rename_by_position(
    input: Arc<LogicalPlan>,
    alias: &str,
    names: Vec<String>,
    origin: Origin,
) -> Arc<LogicalPlan> {
    Arc::new(
        LogicalPlan::new(PlanNode::SubqueryAlias {
            input,
            alias: alias.to_owned(),
            columns: names,
        })
        .with_origin(origin),
    )
}

/// One column of a view read: the input column `name` (read as one part: `col(name)` would split a dot or read a
/// trailing `*`), ANSI-cast to `cast` when given. With `comment` (`Some`), the field metadata it holds (a comment,
/// or none) replaces what the column under it has and the column is named `output`, as Spark's view read alias with
/// `explicitMetadata` does; without, the column is read as it is.
pub(crate) fn read_column(
    name: &str,
    cast: Option<DataType>,
    comment: Option<Option<String>>,
    output: &str,
) -> Arc<Expr> {
    let column = crate::column::Column::new(Expr::new(ExprNode::Column(ColumnRef::new(vec![
        name.to_owned(),
    ]))));
    let typed = match cast {
        Some(t) => column.cast_ansi(t),
        None => column,
    };
    match comment {
        Some(comment) => {
            let field = crate::column::Column::new(Expr::new(ExprNode::StoredField {
                expr: Arc::new(typed.expr),
                comment,
            }));
            Arc::new(field.alias(output).expr)
        }
        None => Arc::new(typed.expr),
    }
}

/// An inlined read of a stored view: what [`check_read`] needs.
#[derive(Debug, Clone)]
pub(crate) struct StoredRead {
    /// The view as the read found it.
    pub(crate) entry: Arc<CatalogTable>,
    /// The view's query, its own views inlined, before the read's projection.
    pub(crate) query: Arc<LogicalPlan>,
    /// The mode the read went by.
    pub(crate) mode: Option<ViewSchemaMode>,
    /// Whether the read renamed its query's columns by position ([`read_names`]), to be replaced by a rename by
    /// name and ordinal once the query is analyzed.
    pub(crate) renamed: bool,
    /// Whether the view is a definer view or lies inside one's text (review r2 R1): a failure of its check is
    /// the definer's, told to the reader redacted (`Session::definer_failure`).
    pub(crate) in_definer: bool,
    /// The view's `DEFAULT COLLATION` (`UTF8_BINARY` when it has none): its text analyses under it.
    pub(crate) collation: krishiv_types::Collation,
    /// Whether a bare `TIMESTAMP` in the view's text is `TIMESTAMP_NTZ`, as when it was created
    /// ([`ViewDef::timestamp_ntz`](crate::store::ViewDef)): its text analyses under it, not under the reader's.
    pub(crate) timestamp_ntz: bool,
    /// The ANSI mode the view's text runs in ([`ViewDef::ansi`](crate::store::ViewDef)), `None` for the reader's.
    pub(crate) ansi: Option<bool>,
}

/// What `Session::check_stored_views` returns: the evolved view entries to store (as found, as changed) and the
/// renames of repeated-name view reads.
pub(crate) type StoredViewChecks = (Vec<(Arc<CatalogTable>, CatalogTable)>, Vec<ReadRename>);

/// What [`check_read`] found: the entry to store for the evolution modes, and the rename of a read that renamed
/// its query ([`StoredRead::renamed`]).
#[derive(Debug, Default)]
pub(crate) struct ReadCheck {
    /// The evolved entry, when its schema changed.
    pub(crate) changed: Option<CatalogTable>,
    /// The rename by name and ordinal.
    pub(crate) rename: Option<ReadRename>,
}

/// That `column` of a view query's output up-casts to `stored`, the view's type of it. `namespace` is where the
/// view's text finds the session catalog's tables.
fn check_up_cast(
    analyzed: &AnalyzedPlan,
    column: &BoundColumn,
    stored: &krishiv_types::DataType,
    namespace: &str,
) -> Result<(), KrishivError> {
    if can_up_cast(&column.data_type, stored) {
        return Ok(());
    }
    Err(CannotUpCastDatatype {
        expression: attribute_sql(analyzed.plan.root(), column.id, &column.name, namespace),
        source_type: format!("\"{}\"", column.data_type.sql()),
        target_type: format!("\"{}\"", stored.sql()),
        details: "The type path of the target object is:\n\nYou can either add an explicit cast to \
                  the input data or choose a higher precision type of the field in the target object"
            .to_owned(),
    }
    .into())
}

/// Checks a read of a catalog's view against `analyzed`, the analysis of its query, and returns the rename that
/// finds the view's columns: the `i`-th column of the view is the `i`-th of the query, whatever its name, and
/// further columns of the query are not read (Iceberg's `ResolveViews`).
///
/// # Errors
/// `COLUMN_ORDINAL_OUT_OF_BOUNDS` for a query with fewer columns than the view, and `CANNOT_UP_CAST_DATATYPE`
/// when the reader's `spark.sql.iceberg.view.schema-binding-mode` is `BINDING`.
pub(crate) fn check_catalog_read(
    read: &crate::catalog::CatalogViewRead,
    analyzed: &AnalyzedPlan,
    config: &Config,
    case_sensitive: bool,
) -> Result<Option<ReadRename>, KrishivError> {
    if let Some(rules) = &read.view.metastore {
        return check_metastore_read(read, rules, analyzed, config, case_sensitive);
    }
    let output = &analyzed.output;
    let stored = &read.view.columns;
    if output.len() < stored.len() {
        return Err(ColumnOrdinalOutOfBounds {
            attributes_length: output.len().to_string(),
            ordinal: output.len().to_string(),
            attributes: output
                .iter()
                .map(|c| krishiv_common::names::to_sql_id(&c.name))
                .collect::<Result<Vec<_>, _>>()?
                .join(", "),
        }
        .into());
    }
    if catalog_view_up_casts(config) {
        for (column, stored) in output.iter().zip(stored) {
            check_up_cast(
                analyzed,
                column,
                &stored.data_type,
                crate::store::DEFAULT_NAMESPACE,
            )?;
        }
    }
    let positions: Vec<usize> = (0..stored.len()).collect();
    Ok(Some(read_rename(&read.query, &positions, output.len())))
}

/// [`check_catalog_read`] for a view of a Hive metastore, which is checked as a view of the session catalog: columns
/// by name, up-cast by the view's own mode. An evolved schema is not stored: the metastore's views are only read.
fn check_metastore_read(
    read: &crate::catalog::CatalogViewRead,
    rules: &MetastoreViewRules,
    analyzed: &AnalyzedPlan,
    config: &Config,
    case_sensitive: bool,
) -> Result<Option<ReadRename>, KrishivError> {
    let view = &read.view;
    if read.mode == Some(ViewSchemaMode::Evolution) {
        return Ok(None);
    }
    let names = &rules.query_columns;
    let output = &analyzed.output;
    let (matched, positions) = columns_by_name(names, output, case_sensitive, || {
        let sql = view.text().map_or("", |t| t.sql.as_str());
        (
            view.ident.to_string(),
            format!("CREATE OR REPLACE VIEW {} AS {sql}", view.ident),
        )
    })?;
    if up_casts(read.mode, compensation(config)) {
        for (column, stored) in matched.iter().zip(&view.columns) {
            let namespace = crate::store::DEFAULT_NAMESPACE;
            check_up_cast(analyzed, column, &stored.data_type, namespace)?;
        }
    }
    Ok(repeats_names(names).then(|| read_rename(&read.query, &positions, output.len())))
}

/// Whether a read by `mode` requires that its columns up-cast to the stored types.
const fn up_casts(mode: Option<ViewSchemaMode>, compensation: bool) -> bool {
    match mode {
        Some(ViewSchemaMode::Binding) => true,
        None => !compensation,
        _ => false,
    }
}

/// The columns of `output` that `names` are, and their positions (Spark's `GetViewColumnByNameAndOrdinal`): the n-th
/// of the columns of that name, as many as at creation. `view` gives the view's name and the statement that would
/// make it again, for the error.
///
/// # Errors
/// `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`.
fn columns_by_name<'a>(
    names: &[String],
    output: &'a [BoundColumn],
    case_sensitive: bool,
    view: impl Fn() -> (String, String),
) -> Result<(Vec<&'a BoundColumn>, Vec<usize>), KrishivError> {
    let fold = |n: &str| {
        if case_sensitive {
            n.to_owned()
        } else {
            n.to_lowercase()
        }
    };
    let mut matched = Vec::with_capacity(names.len());
    let mut positions = Vec::with_capacity(names.len());
    let mut ordinals = std::collections::BTreeMap::<String, usize>::new();
    for name in names {
        let key = fold(name);
        let expected = names.iter().filter(|n| fold(n) == key).count();
        let candidates: Vec<(usize, &BoundColumn)> = output
            .iter()
            .enumerate()
            .filter(|(_, o)| fold(&o.name) == key)
            .collect();
        if candidates.len() != expected {
            let (view_name, suggestion) = view();
            return Err(IncompatibleViewSchemaChange {
                view_name,
                col_name: name.clone(),
                expected_num: expected.to_string(),
                actual_cols: format!(
                    "[{}]",
                    candidates
                        .iter()
                        .map(|(_, c)| c.name.as_str())
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                suggestion,
            }
            .into());
        }
        let ordinal = ordinals.entry(key).or_insert(0);
        // Unreachable: `candidates` holds `expected` columns and `ordinal` counts this name's earlier ones.
        let Some(&(position, column)) = candidates.get(*ordinal) else {
            return Err(krishiv_common::error::InternalError {
                message: format!("view column `{name}` has no ordinal {ordinal}"),
            }
            .into());
        };
        matched.push(column);
        positions.push(position);
        *ordinal += 1;
    }
    Ok((matched, positions))
}

/// Checks `read` against `analyzed`, the analysis of its query: the errors Spark raises resolving the view's
/// projection, for the evolution modes the entry to store if the schema changed, and for a renamed read the rename
/// that finds each stored column by name and ordinal.
///
/// # Errors
/// `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`, `CANNOT_UP_CAST_DATATYPE`, or `COLUMN_ALREADY_EXISTS` for an evolved schema
/// with a repeated name.
pub(crate) fn check_read(
    read: &StoredRead,
    analyzed: &AnalyzedPlan,
    case_sensitive: bool,
    compensation: bool,
) -> Result<ReadCheck, KrishivError> {
    let entry = &read.entry;
    let Some(view) = &entry.view else {
        return Ok(ReadCheck::default());
    };
    let output = &analyzed.output;
    if read.mode == Some(ViewSchemaMode::Evolution) {
        // A changed column comment is a schema change too (Spark compares the fields with their metadata).
        let comment = |i: usize| analyzed.output_comments.get(i).cloned().flatten();
        let redo = output.len() != entry.columns.len()
            || output
                .iter()
                .zip(&entry.columns)
                .enumerate()
                .any(|(i, (o, c))| {
                    o.name != c.name
                        || o.data_type != c.data_type
                        || o.nullable != c.nullable
                        || comment(i) != c.comment
                });
        if !redo {
            return Ok(ReadCheck::default());
        }
        check_column_name_duplication(output.iter().map(|o| o.name.as_str()), case_sensitive)?;
        let mut changed = (**entry).clone();
        changed.columns = output
            .iter()
            .enumerate()
            .map(|(i, o)| {
                let mut c = StoreColumn::plain(o.name.clone(), o.data_type.clone(), o.nullable);
                c.char_varchar = analyzed.output_declared.get(i).cloned().flatten();
                c.comment = analyzed.output_comments.get(i).cloned().flatten();
                c
            })
            .collect();
        if let Some(v) = &mut changed.view {
            v.query_columns = output.iter().map(|o| o.name.clone()).collect();
        }
        return Ok(ReadCheck {
            changed: Some(changed),
            rename: None,
        });
    }
    let names: Vec<String> = if view.query_columns.len() == entry.columns.len() {
        view.query_columns.clone()
    } else {
        entry.columns.iter().map(|c| c.name.clone()).collect()
    };
    let (matched, positions) = columns_by_name(&names, output, case_sensitive, || {
        let name = format!(
            "`{}`.`{}`.`{}`",
            crate::catalog::CATALOG,
            entry.namespace,
            entry.name
        );
        (name, view_ddl(entry, &names))
    })?;
    let rename = read
        .renamed
        .then(|| read_rename(&read.query, &positions, output.len()));
    if up_casts(read.mode, compensation) {
        for (column, stored) in matched.iter().zip(&entry.columns) {
            check_up_cast(analyzed, column, &stored.data_type, &view.namespace)?;
        }
    }
    if read.mode != Some(ViewSchemaMode::TypeEvolution) {
        return Ok(ReadCheck {
            changed: None,
            rename,
        });
    }
    let redo = matched
        .iter()
        .zip(&entry.columns)
        .any(|(o, c)| o.data_type != c.data_type || o.nullable != c.nullable);
    if !redo {
        return Ok(ReadCheck {
            changed: None,
            rename,
        });
    }
    let mut changed = (**entry).clone();
    for (column, o) in changed.columns.iter_mut().zip(&matched) {
        column.data_type = o.data_type.clone();
        column.nullable = o.nullable;
    }
    Ok(ReadCheck {
        changed: Some(changed),
        rename,
    })
}

/// Spark's `buildViewDDL`: the statement that would recreate the view over its current query, the column list
/// written only when the stored names are not the query's.
fn view_ddl(entry: &CatalogTable, query_names: &[String]) -> String {
    let sql = entry.view.as_ref().map_or("", |v| v.written.as_str());
    let names: Vec<&str> = entry.columns.iter().map(|c| c.name.as_str()).collect();
    let columns = if names
        .iter()
        .copied()
        .eq(query_names.iter().map(String::as_str))
    {
        " ".to_owned()
    } else {
        format!(" ({}) ", names.join(", "))
    };
    format!(
        "CREATE OR REPLACE VIEW {}.{}.{}{columns}AS {sql}",
        crate::catalog::CATALOG,
        entry.namespace,
        entry.name
    )
}

/// The attribute `id` (named `name`) as Spark's `Attribute.sql` prints it: qualified by the table or subquery it
/// was read from (a catalog table's qualifier is `spark_catalog.namespace.table`), bare when it was computed.
fn attribute_sql(root: &Arc<LogicalPlan>, id: AttrId, name: &str, namespace: &str) -> String {
    let column =
        krishiv_common::names::quote_if_needed(name, krishiv_common::names::NameRule::Spark4)
            .into_owned();
    match qualifier(root, id, namespace) {
        Some(parts) => {
            let mut out: Vec<String> = parts
                .iter()
                .map(|p| {
                    krishiv_common::names::quote_if_needed(
                        p,
                        krishiv_common::names::NameRule::Spark4,
                    )
                    .into_owned()
                })
                .collect();
            out.push(column);
            out.join(".")
        }
        None => column,
    }
}

/// The qualifier of attribute `id` in `root`: the first subquery alias or table scan (in pre-order) that outputs
/// it. Iterative, so a deep plan cannot overflow the stack.
fn qualifier(root: &Arc<LogicalPlan>, id: AttrId, namespace: &str) -> Option<Vec<String>> {
    let outputs = |p: &LogicalPlan| {
        p.resolved_output()
            .is_some_and(|o| o.iter().any(|c| c.id == id))
    };
    let mut stack = vec![Arc::clone(root)];
    let mut seen = std::collections::HashSet::new();
    while let Some(p) = stack.pop() {
        if !seen.insert(Arc::as_ptr(&p)) {
            continue;
        }
        match &p.node {
            PlanNode::SubqueryAlias { input, alias, .. } if outputs(&p) => {
                // A table read keeps its full name.
                if let PlanNode::Scan(scan) = &input.node
                    && let Some(parts) = table_parts(&scan.source, namespace)
                {
                    return Some(parts);
                }
                return Some(vec![alias.clone()]);
            }
            PlanNode::Scan(scan) if scan.output.iter().any(|c| c.id == id) => {
                return table_parts(&scan.source, namespace);
            }
            _ => {}
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        // Pre-order, first child first.
        stack.extend(children.into_iter().rev());
    }
    None
}

/// The qualifier of a catalog table read: `spark_catalog`, its namespace and its name.
fn table_parts(source: &ReadSource, namespace: &str) -> Option<Vec<String>> {
    let ReadSource::Table { name, .. } = source else {
        return None;
    };
    let catalog = crate::catalog::CATALOG.to_owned();
    match name.as_slice() {
        [table] => Some(vec![catalog, namespace.to_owned(), table.clone()]),
        [ns, table] => Some(vec![catalog, ns.clone(), table.clone()]),
        [c, ns, table] => Some(vec![c.clone(), ns.clone(), table.clone()]),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_column_list_makes_evolution_type_evolution() {
        let config = Config::new();
        assert_eq!(
            create_mode(Some(SchemaBinding::Evolution), true, &config),
            Some(ViewSchemaMode::TypeEvolution)
        );
        assert_eq!(
            create_mode(Some(SchemaBinding::Evolution), false, &config),
            Some(ViewSchemaMode::Evolution)
        );
        assert_eq!(
            create_mode(None, false, &config),
            Some(ViewSchemaMode::Compensation)
        );
    }
}
