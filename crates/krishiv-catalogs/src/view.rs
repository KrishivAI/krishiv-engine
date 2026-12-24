// SPDX-License-Identifier: Apache-2.0
//! A view as the Hive metastore and AWS Glue both hold it: a query text and, for a view Spark made, table properties
//! that say how to read the text. The rules are Spark's, read off `tests/fixtures/spark-*/hive-views.json`.

use std::collections::BTreeMap;

use krishiv_plan::analyzer::TableColumn;

/// The name Spark's session catalog has in the properties: the metastore itself, whatever it is called here.
const SESSION_CATALOG: &str = "spark_catalog";
const SETTING: &str = "view.sqlConfig.";

/// A view a metastore holds.
#[derive(Debug, Clone, PartialEq)]
pub struct MetastoreView {
    /// The query. Hive's own views have every name in it qualified and quoted.
    pub sql: String,
    /// The view's columns, in order.
    pub columns: Vec<TableColumn>,
    /// The comments of the columns that have one, by column name.
    pub column_comments: BTreeMap<String, String>,
    /// The column of the query's output each view column is, by name: the names Spark stored, else the columns' own.
    pub query_columns: Vec<String>,
    /// The catalog an unqualified name in the text is looked up in; `None` is the view's own.
    pub default_catalog: Option<String>,
    /// The namespace an unqualified name in the text is looked up in. Empty when the view stores none, as Hive's do
    /// not: Spark then takes the reader's.
    pub default_namespace: Vec<String>,
    /// The settings captured when the view was made, by their names. An outside writer can put any setting here: a
    /// reader applies only those it knows to be about the meaning of a query.
    pub settings: BTreeMap<String, String>,
    /// `view.schemaMode` (`BINDING`, `COMPENSATION`, `TYPE EVOLUTION`, `EVOLUTION`), when stored (Spark 4.0 and later).
    pub schema_mode: Option<String>,
    /// The view's properties, as stored.
    pub properties: BTreeMap<String, String>,
}

/// Why a view cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViewProblem {
    /// Something Krishiv does not read, for the user.
    Unsupported(&'static str),
    /// Properties that contradict themselves, for the log.
    Damaged(&'static str),
}

/// The values of `<prefix><0..n>`, where `n` is the value of `count`; `None` when there is no count.
fn numbered(
    properties: &BTreeMap<String, String>,
    count: &str,
    prefix: &str,
) -> Result<Option<Vec<String>>, ViewProblem> {
    let Some(n) = properties.get(count) else {
        return Ok(None);
    };
    let n: usize = n
        .parse()
        .map_err(|_| ViewProblem::Damaged("a count in the view's properties is not a number"))?;
    (0..n)
        .map(|i| properties.get(&format!("{prefix}{i}")).cloned())
        .collect::<Option<Vec<_>>>()
        .map(Some)
        .ok_or(ViewProblem::Damaged(
            "the view's properties count more parts than they hold",
        ))
}

/// The view of a metastore's `text` (the expanded one, which is what Spark runs), `properties` and columns.
pub(crate) fn metastore_view(
    text: Option<String>,
    properties: BTreeMap<String, String>,
    columns: Vec<TableColumn>,
    column_comments: BTreeMap<String, String>,
) -> Result<MetastoreView, ViewProblem> {
    // Trino's and Athena's: the text is a comment around an encoded query in another dialect.
    if properties.contains_key("presto_view")
        || text
            .as_deref()
            .is_some_and(|t| t.trim_start().starts_with("/* Presto"))
    {
        return Err(ViewProblem::Unsupported("a Presto, Trino or Athena view"));
    }
    let Some(sql) = text else {
        return Err(ViewProblem::Damaged("a view without a text"));
    };
    let names = "view.catalogAndNamespace.";
    let mut parts = match numbered(
        &properties,
        &format!("{names}numParts"),
        &format!("{names}part."),
    )? {
        Some(parts) => parts,
        // Spark 2.2 to 2.4 stored the database alone.
        None => properties
            .get("view.default.database")
            .map(|database| vec![SESSION_CATALOG.to_owned(), database.clone()])
            .unwrap_or_default(),
    }
    .into_iter();
    let default_catalog = parts
        .next()
        .filter(|catalog| !catalog.eq_ignore_ascii_case(SESSION_CATALOG));
    let default_namespace = parts.collect();
    let names = "view.query.out.";
    let query_columns = numbered(
        &properties,
        &format!("{names}numCols"),
        &format!("{names}col."),
    )?
    .unwrap_or_else(|| columns.iter().map(|c| c.name.clone()).collect());
    if query_columns.len() != columns.len() {
        return Err(ViewProblem::Damaged(
            "the view stores another number of query columns than it has columns",
        ));
    }
    let settings = properties
        .iter()
        .filter_map(|(k, v)| Some((k.strip_prefix(SETTING)?.to_owned(), v.clone())))
        .collect();
    Ok(MetastoreView {
        sql,
        columns,
        column_comments,
        query_columns,
        default_catalog,
        default_namespace,
        settings,
        schema_mode: properties.get("view.schemaMode").cloned(),
        properties,
    })
}
