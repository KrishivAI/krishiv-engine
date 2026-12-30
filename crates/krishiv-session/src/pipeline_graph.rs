// SPDX-License-Identifier: Apache-2.0
//! The dataflow graph a pipeline is built from: the tables, views, sinks and flows a client defines
//! before it runs them (Spark's `GraphRegistrationContext`).
//!
//! The graph holds definitions, never plans: a flow's query is SQL text or an encoded Spark Connect
//! relation, analysed when the pipeline is deployed. Nothing here reads data or touches the catalog, and
//! registration accepts what Spark accepts: duplicates are found by [`PipelineGraphBuilder::finish`],
//! when the pipeline starts.
//!
//! `Debug` never shows a property, option, configuration value or query.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, MultipartFlowNameNotSupported,
    PipelineDuplicateIdentifiersFlow, PipelineDuplicateIdentifiersOutput, RunEmptyPipeline,
};
use krishiv_common::names::quote_parts;
use krishiv_sql::{ParserOptions, parse_multipart_identifier};
use krishiv_types::StructType;

mod auto_cdc;
use crate::pipelines::{case_sensitivity, folded};

mod deploy;
mod nodes;
mod selection;
mod spec;
mod sql;
#[cfg(test)]
mod tests;

pub use auto_cdc::{AutoCdcSpec, CdcColumns, CdcExpr, ScdType};
pub use deploy::PipelineStart;
pub use selection::RunSelection;
pub use spec::{DefinitionFile, DefinitionLanguage, PipelineSpec, SPEC_FILE_NAMES, SpecError};
pub use sql::register_sql;

/// The parts of a dataset or flow name as a client writes it (`` `a b`.c ``).
///
/// # Errors
/// Spark's parse error for a name that is empty or no identifier.
pub fn parse_name(name: &str, parser: &ParserOptions) -> Result<Vec<String>, KrishivError> {
    parse_multipart_identifier(name, parser)
        .map(|name| name.parts.into_iter().map(|part| part.value).collect())
        .map_err(|e| e.error)
}

/// The columns of a table definition's schema written as DDL (`id BIGINT, name STRING`).
///
/// # Errors
/// Spark's parse error for text that is no column list.
pub fn parse_schema(ddl: &str, parser: &ParserOptions) -> Result<StructType, KrishivError> {
    crate::dataframe::parse_schema_ddl(ddl, parser)
}

/// The name of a dataset or flow, as its parts. Qualified names have three (catalog, schema, name);
/// temporary views and sinks keep the parts they were written with.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphName(Vec<String>);

impl GraphName {
    /// A name kept as written: a temporary view's or a sink's.
    pub fn unqualified(parts: Vec<String>) -> Self {
        Self(parts)
    }

    /// `parts` with a missing catalog or schema taken from `scope`.
    ///
    /// # Errors
    /// A name of no parts or more than three.
    pub fn qualified(parts: Vec<String>, scope: &NameScope) -> Result<Self, KrishivError> {
        let mut full = match parts.len() {
            1 => vec![scope.catalog.clone(), scope.database.clone()],
            2 => vec![scope.catalog.clone()],
            3 => Vec::new(),
            // Spark raises a classless `UnsupportedOperationException`.
            _ => {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("the {}-part name {}", parts.len(), quote_parts(&parts)),
                }
                .into());
            }
        };
        full.extend(parts);
        Ok(Self(full))
    }

    /// The parts.
    pub fn parts(&self) -> &[String] {
        &self.0
    }

    /// Every part in backquotes (Spark's `quotedString`).
    pub fn quoted(&self) -> String {
        quote_parts(&self.0)
    }

    /// The parts joined with dots (Spark's `unquotedString`).
    pub fn unquoted(&self) -> String {
        self.0.join(".")
    }
}

/// The catalog and schema an unqualified name belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameScope {
    /// The catalog.
    pub catalog: String,
    /// The schema.
    pub database: String,
}

/// Where a definition was written, for error messages.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceLocation {
    /// The file, as the client named it.
    pub file: Option<String>,
    /// The 1-based line of the definition's first token.
    pub line: Option<u32>,
}

/// The query of a flow, as the client gave it.
#[derive(Clone, PartialEq, Eq)]
pub enum FlowQuery {
    /// SQL text.
    Sql(String),
    /// An encoded Spark Connect relation. This crate does not read it.
    Connect {
        /// The `spark.connect.Relation` message.
        relation: Vec<u8>,
        /// The Spark version of the protocol it is encoded in.
        spark_version: String,
    },
    /// An Auto CDC flow: the changes of a feed, applied to the target by key.
    AutoCdc(Box<AutoCdcSpec>),
}

impl fmt::Debug for FlowQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(text) => write!(f, "Sql(<{} bytes>)", text.len()),
            Self::Connect {
                relation,
                spark_version,
            } => write!(f, "Connect(<{} bytes>, {spark_version})", relation.len()),
            Self::AutoCdc(spec) => spec.fmt(f),
        }
    }
}

/// Whether a table is refreshed whole or appended to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphTableKind {
    /// `CREATE MATERIALIZED VIEW`, `@dp.materialized_view`.
    MaterializedView,
    /// `CREATE STREAMING TABLE`, `dp.create_streaming_table`, `@dp.table`.
    StreamingTable,
}

/// A table of the graph.
#[derive(Clone, PartialEq)]
pub struct GraphTable {
    /// The qualified name.
    pub name: GraphName,
    /// Materialized view or streaming table.
    pub kind: GraphTableKind,
    /// The declared columns, if any were.
    pub schema: Option<StructType>,
    /// The table format, if one was named.
    pub format: Option<String>,
    /// The partition columns.
    pub partition_cols: Vec<String>,
    /// The clustering columns.
    pub clustering_columns: Vec<String>,
    /// The columns of the `PRIMARY KEY` maintenance clause of a materialized view; empty without one.
    pub primary_key: Vec<String>,
    /// The table properties.
    pub properties: BTreeMap<String, String>,
    /// The comment.
    pub comment: Option<String>,
    /// Where it was defined.
    pub location: SourceLocation,
}

impl fmt::Debug for GraphTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphTable")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("properties", &self.properties.keys())
            .finish_non_exhaustive()
    }
}

/// A view of the graph.
#[derive(Clone, PartialEq, Eq)]
pub struct GraphView {
    /// Qualified for a persisted view, one part for a temporary one.
    pub name: GraphName,
    /// Whether the catalog keeps it (`CREATE VIEW`), or only the graph (`CREATE TEMPORARY VIEW`).
    pub persisted: bool,
    /// The properties of a persisted view.
    pub properties: BTreeMap<String, String>,
    /// The comment.
    pub comment: Option<String>,
    /// Where it was defined.
    pub location: SourceLocation,
}

impl fmt::Debug for GraphView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphView")
            .field("name", &self.name)
            .field("persisted", &self.persisted)
            .field("properties", &self.properties.keys())
            .finish_non_exhaustive()
    }
}

/// A sink of the graph: a target outside the catalog.
#[derive(Clone, PartialEq, Eq)]
pub struct GraphSink {
    /// The name as written.
    pub name: GraphName,
    /// The format.
    pub format: String,
    /// The options.
    pub options: BTreeMap<String, String>,
    /// Where it was defined.
    pub location: SourceLocation,
}

impl fmt::Debug for GraphSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphSink")
            .field("name", &self.name)
            .field("format", &self.format)
            .field("options", &self.options.keys())
            .finish_non_exhaustive()
    }
}

/// A flow of the graph: a query and the dataset it writes.
#[derive(Clone, PartialEq, Eq)]
pub struct GraphFlow {
    /// The flow's name; its target's name for the flow a dataset's own query defines.
    pub name: GraphName,
    /// The dataset it writes.
    pub target: GraphName,
    /// The query.
    pub query: FlowQuery,
    /// Where unqualified names of the query are looked up.
    pub scope: NameScope,
    /// The configuration the query runs with: the graph's, then the flow's own.
    pub sql_conf: BTreeMap<String, String>,
    /// Where it was defined.
    pub location: SourceLocation,
}

impl fmt::Debug for GraphFlow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphFlow")
            .field("name", &self.name)
            .field("target", &self.target)
            .field("query", &self.query)
            .field("sql_conf", &self.sql_conf.keys())
            .finish_non_exhaustive()
    }
}

/// Collects the definitions of one pipeline, in the order they arrive.
#[derive(Clone)]
pub struct PipelineGraphBuilder {
    scope: NameScope,
    sql_conf: BTreeMap<String, String>,
    tables: Vec<GraphTable>,
    views: Vec<GraphView>,
    sinks: Vec<GraphSink>,
    flows: Vec<GraphFlow>,
    case_sensitive: bool,
}

impl fmt::Debug for PipelineGraphBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineGraphBuilder")
            .field("scope", &self.scope)
            .field("sql_conf", &self.sql_conf.keys())
            .field("tables", &self.tables)
            .field("views", &self.views)
            .field("sinks", &self.sinks)
            .field("flows", &self.flows)
            .finish()
    }
}

impl PipelineGraphBuilder {
    /// An empty graph whose names default to `scope` and whose flows run with `sql_conf`.
    pub fn new(scope: NameScope, sql_conf: BTreeMap<String, String>) -> Self {
        Self {
            scope,
            sql_conf,
            tables: Vec::new(),
            views: Vec::new(),
            sinks: Vec::new(),
            flows: Vec::new(),
            case_sensitive: false,
        }
    }

    /// Whether the session that registers this graph tells names apart by case; a
    /// `spark.sql.caseSensitive` of the graph's own wins.
    #[must_use]
    pub fn case_sensitive(mut self, case_sensitive: bool) -> Self {
        self.case_sensitive = case_sensitive;
        self
    }

    /// The catalog and schema unqualified names default to.
    pub fn scope(&self) -> &NameScope {
        &self.scope
    }

    /// Adds a table.
    pub fn add_table(&mut self, table: GraphTable) {
        self.tables.push(table);
    }

    /// Adds a view.
    pub fn add_view(&mut self, view: GraphView) {
        self.views.push(view);
    }

    /// Adds a sink.
    pub fn add_sink(&mut self, sink: GraphSink) {
        self.sinks.push(sink);
    }

    /// Adds a flow; `flow.sql_conf` holds only the flow's own settings, which win over the graph's.
    pub fn add_flow(&mut self, mut flow: GraphFlow) {
        let own = std::mem::take(&mut flow.sql_conf);
        flow.sql_conf = self.sql_conf.clone();
        flow.sql_conf.extend(own);
        self.flows.push(flow);
    }

    /// Whether `name` is a temporary view defined so far.
    pub fn is_temporary_view(&self, name: &GraphName) -> bool {
        self.views.iter().any(|v| !v.persisted && v.name == *name)
    }

    /// Whether `name` is a sink defined so far.
    pub fn is_sink(&self, name: &GraphName) -> bool {
        self.sinks.iter().any(|s| s.name == *name)
    }

    /// The full names of a flow and its target, both as the client wrote them. A flow named like its
    /// target is the implicit flow of that dataset; flows of temporary views and sinks keep their
    /// names as written, and every other name takes a missing catalog and schema from the scope.
    ///
    /// # Errors
    /// Spark's parse error for either name, and `MULTIPART_FLOW_NAME_NOT_SUPPORTED` for a flow with
    /// a name of its own of more than one part.
    pub fn flow_names(
        &self,
        flow: &str,
        target: &str,
        parser: &ParserOptions,
    ) -> Result<(GraphName, GraphName), KrishivError> {
        let implicit = flow == target;
        let name = parse_name(flow, parser)?;
        if !implicit && name.len() > 1 {
            return Err(MultipartFlowNameNotSupported {
                flow_name: flow.to_owned(),
            }
            .into());
        }
        let target = parse_name(target, parser)?;
        let written = GraphName::unqualified(target.clone());
        if (implicit && self.is_temporary_view(&written)) || self.is_sink(&written) {
            return Ok((GraphName::unqualified(name), written));
        }
        Ok((
            GraphName::qualified(name, &self.scope)?,
            GraphName::qualified(target, &self.scope)?,
        ))
    }

    /// The finished graph, checked in Spark's order: something to run, then outputs, then flows,
    /// and last the Auto CDC flows.
    ///
    /// # Errors
    /// `RUN_EMPTY_PIPELINE` without a table, persisted view or sink;
    /// `PIPELINE_DUPLICATE_IDENTIFIERS` for two outputs or two flows of one name;
    /// `INVALID_FLOW_QUERY_TYPE` or `AUTOCDC_MULTIPLE_FLOWS_TO_TARGET` for an Auto CDC flow into a temporary
    /// view or into a target with another flow, and `KRISHIV_UNSUPPORTED_FEATURE` for every other one.
    pub fn finish(&self) -> Result<RegisteredGraph, KrishivError> {
        if self.tables.is_empty()
            && self.sinks.is_empty()
            && !self.views.iter().any(|v| v.persisted)
        {
            return Err(RunEmptyPipeline {}.into());
        }
        self.check_outputs()?;
        check_flows(&self.flows)?;
        // Resolution gives an implicit flow its dataset's spelling, which may be another's name.
        let flows = self.resolved_flows();
        check_flows(&flows)?;
        auto_cdc::check(self, &flows)?;
        Ok(RegisteredGraph {
            tables: self.tables.clone(),
            views: self.views.clone(),
            sinks: self.sinks.clone(),
            flows,
            sql_conf: self.sql_conf.clone(),
        })
    }

    /// The flows, each target that no output has as written given the spelling of the one output
    /// that has it in another case, unless names are case sensitive. A flow may come before its
    /// dataset, so this waits for the whole graph.
    fn resolved_flows(&self) -> Vec<GraphFlow> {
        let mut flows = self.flows.clone();
        if case_sensitivity(&self.sql_conf).unwrap_or(self.case_sensitive) {
            return flows;
        }
        let key = |name: &GraphName| -> Vec<String> {
            name.0.iter().map(|part| folded(part, false)).collect()
        };
        let tables = self.tables.iter().map(|t| &t.name);
        let views = self.views.iter().map(|v| &v.name);
        let sinks = self.sinks.iter().map(|s| &s.name);
        let outputs: BTreeSet<&GraphName> = tables.chain(views).chain(sinks).collect();
        for flow in &mut flows {
            if outputs.contains(&flow.target) {
                continue;
            }
            let wanted = key(&flow.target);
            let mut found = outputs.iter().filter(|output| key(output) == wanted);
            if let (Some(&output), None) = (found.next(), found.next()) {
                if flow.name == flow.target {
                    flow.name = output.clone();
                }
                flow.target = output.clone();
            }
        }
        flows
    }

    /// Two outputs of one name. Spark looks the names of tables and views up among all outputs, so two
    /// sinks of one name pass.
    fn check_outputs(&self) -> Result<(), KrishivError> {
        let tables = self.tables.iter().map(|t| (&t.name, "TABLE"));
        let views = self.views.iter().map(|v| (&v.name, "VIEW"));
        let sinks = self.sinks.iter().map(|s| (&s.name, "SINK"));
        let mut by_name: BTreeMap<&GraphName, Vec<&str>> = BTreeMap::new();
        for (name, kind) in tables.clone().chain(views.clone()).chain(sinks) {
            by_name.entry(name).or_default().push(kind);
        }
        for (name, _) in tables.chain(views) {
            if let Some([first, second, ..]) = by_name.get(name).map(Vec::as_slice) {
                let (low, high) = if first <= second {
                    (first, second)
                } else {
                    (second, first)
                };
                return Err(PipelineDuplicateIdentifiersOutput {
                    output_type1: (*low).to_owned(),
                    output_name: name.quoted(),
                    output_type2: (*high).to_owned(),
                }
                .into());
            }
        }
        Ok(())
    }
}

/// Two flows of one name: the first flow, in definition order, whose name another one has.
fn check_flows(flows: &[GraphFlow]) -> Result<(), KrishivError> {
    let mut by_name: BTreeMap<&GraphName, Vec<&GraphFlow>> = BTreeMap::new();
    for flow in flows {
        by_name.entry(&flow.name).or_default().push(flow);
    }
    for flow in flows {
        if let Some([first, second, ..]) = by_name.get(&flow.name).map(Vec::as_slice) {
            let mut datasets = first.target.quoted();
            if first.target != second.target {
                datasets.push(',');
                datasets.push_str(&second.target.quoted());
            }
            return Err(PipelineDuplicateIdentifiersFlow {
                flow_name: flow.name.unquoted(),
                dataset_names: datasets,
            }
            .into());
        }
    }
    Ok(())
}

/// A graph whose names are unique, ready to be deployed.
#[derive(Debug, Clone)]
pub struct RegisteredGraph {
    /// The tables, in definition order.
    pub tables: Vec<GraphTable>,
    /// The views, in definition order.
    pub views: Vec<GraphView>,
    /// The sinks, in definition order.
    pub sinks: Vec<GraphSink>,
    /// The flows, in definition order.
    pub flows: Vec<GraphFlow>,
    /// The graph's own SQL configuration, which the deployment analyses it under.
    pub sql_conf: BTreeMap<String, String>,
}
