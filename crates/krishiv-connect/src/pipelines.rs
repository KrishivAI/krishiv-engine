// SPDX-License-Identifier: Apache-2.0
//! Spark Declarative Pipelines: `spark.connect.PipelineCommand` as a [`PipelineCommand`], in the
//! order of Spark 4.3's `PipelinesHandler`.
//!
//! This module only reads the message. Names stay as the client wrote them: the session's graph
//! builder parses and qualifies them against the graph's defaults, which the message does not
//! carry. A flow's relation is not part of the result either; the server translates it from the
//! message, as it does a write's input. A graph id that is not set is an empty id, which no graph
//! has, so the server answers it as Spark does an unknown graph.
//!
//! Refused as `CONNECT_INVALID_PLAN.INVALID_ONE_OF_FIELD_NOT_SUPPORTED`: the
//! query-function commands (`get_query_function_execution_signal_stream`,
//! `define_flow_query_function_result`), `execute_output_flows` and extensions.
//! `source_code_location` is not decoded here: the server reads it from the command.
//!
//! Spark throws JVM exceptions without an error class for a command that is not set, a flow
//! without details and an output type that is unspecified or unknown; Krishiv answers them with
//! the `CONNECT_INVALID_PLAN` class that names the field (a recorded difference).

mod auto_cdc;

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::error::{DefineFlowOnceOptionNotSupported, KrishivError};
use krishiv_sql::ParserOptions;
use krishiv_types::{DataType, StructType};

pub use self::auto_cdc::{AutoCdcColumns, AutoCdcDetails};
use crate::proto::v4_3 as pb;
use crate::proto::v4_3::pipeline_command::define_flow::Details as FlowDetails;
use crate::proto::v4_3::pipeline_command::define_output::Details as OutputDetails;
use crate::proto::v4_3::pipeline_command::define_output::table_details::Schema;
use crate::proto::v4_3::pipeline_command::{self as pc, CommandType};
use crate::translate::errors::{assertion, invalid_enum, not_set, unsupported_variant};
use crate::translate::{parse_table_schema, types};

const COMMAND: &str = "spark.connect.PipelineCommand";
const DEFINE_OUTPUT: &str = "spark.connect.PipelineCommand.DefineOutput";
const DEFINE_FLOW: &str = "spark.connect.PipelineCommand.DefineFlow";

type Result<T> = std::result::Result<T, KrishivError>;

/// A pipeline command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineCommand {
    /// Registers an empty dataflow graph in the session.
    CreateGraph(CreateGraph),
    /// Forgets a dataflow graph; the id may be unknown.
    DropGraph {
        /// The graph's id.
        graph_id: String,
    },
    /// Adds a dataset, a temporary view or a sink to a graph.
    DefineOutput(DefineOutput),
    /// Adds a flow to a graph.
    DefineFlow(DefineFlow),
    /// Adds the definitions of a SQL file to a graph.
    DefineSql(DefineSql),
    /// Deploys and runs a graph, or validates it.
    StartRun(StartRun),
}

impl PipelineCommand {
    /// The graph the command works on; `None` for the command that creates one.
    #[must_use]
    pub fn graph_id(&self) -> Option<&str> {
        match self {
            Self::CreateGraph(_) => None,
            Self::DropGraph { graph_id } => Some(graph_id),
            Self::DefineOutput(d) => Some(&d.graph_id),
            Self::DefineFlow(d) => Some(&d.graph_id),
            Self::DefineSql(d) => Some(&d.graph_id),
            Self::StartRun(d) => Some(&d.graph_id),
        }
    }
}

/// `CreateDataflowGraph`.
#[derive(Clone, PartialEq, Eq)]
pub struct CreateGraph {
    /// The catalog names resolve in; the session's current one when `None`.
    pub default_catalog: Option<String>,
    /// The database names resolve in; the session's current one when `None`.
    pub default_database: Option<String>,
    /// The graph's SQL configuration, sorted by key.
    pub sql_conf: Vec<(String, String)>,
}

impl fmt::Debug for CreateGraph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateGraph")
            .field("default_catalog_set", &self.default_catalog.is_some())
            .field("default_database_set", &self.default_database.is_some())
            .field("sql_conf", &self.sql_conf.len())
            .finish()
    }
}

/// `DefineOutput`.
#[derive(Clone, PartialEq, Eq)]
pub struct DefineOutput {
    /// The graph's id.
    pub graph_id: String,
    /// The output's name as written.
    pub name: String,
    /// The comment; Spark stores an unset one as the empty string.
    pub comment: String,
    /// What the output is.
    pub kind: OutputKind,
}

impl fmt::Debug for DefineOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefineOutput")
            .field("comment_set", &!self.comment.is_empty())
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

/// What a [`DefineOutput`] defines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputKind {
    /// A materialized view.
    MaterializedView(TableDetails),
    /// A streaming table.
    StreamingTable(TableDetails),
    /// A view only the graph sees.
    TemporaryView,
    /// A sink outside the catalog.
    Sink(SinkDetails),
}

/// The table properties of a dataset.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct TableDetails {
    /// The declared schema; inferred from the flows when `None`.
    pub schema: Option<StructType>,
    /// The table format; the session's default when `None`.
    pub format: Option<String>,
    /// The partition columns.
    pub partition_cols: Vec<String>,
    /// The clustering columns.
    pub clustering_columns: Vec<String>,
    /// The table properties, sorted by key.
    pub properties: Vec<(String, String)>,
}

impl fmt::Debug for TableDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableDetails")
            .field("schema_set", &self.schema.is_some())
            .field("format_set", &self.format.is_some())
            .field("partition_cols", &self.partition_cols.len())
            .field("clustering_columns", &self.clustering_columns.len())
            .field("properties", &self.properties.len())
            .finish()
    }
}

/// The properties of a sink.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct SinkDetails {
    /// The sink's format.
    pub format: Option<String>,
    /// The writer options, sorted by key.
    pub options: Vec<(String, String)>,
}

impl fmt::Debug for SinkDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkDetails")
            .field("format_set", &self.format.is_some())
            .field("options", &self.options.len())
            .finish()
    }
}

/// `DefineFlow`, without its relation.
#[derive(Clone, PartialEq, Eq)]
pub struct DefineFlow {
    /// The graph's id.
    pub graph_id: String,
    /// The flow's name as written.
    pub name: String,
    /// The output the flow writes to, as written.
    pub target: String,
    /// The flow's SQL configuration, sorted by key.
    pub sql_conf: Vec<(String, String)>,
    /// The details of an Auto CDC flow; not set for a flow with a relation.
    pub auto_cdc: Option<AutoCdcDetails>,
}

impl DefineFlow {
    /// Whether this is the flow a dataset's own definition makes: Spark compares the two names
    /// as written.
    #[must_use]
    pub fn is_implicit(&self) -> bool {
        self.name == self.target
    }
}

impl fmt::Debug for DefineFlow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefineFlow")
            .field("implicit", &self.is_implicit())
            .field("sql_conf", &self.sql_conf.len())
            .finish_non_exhaustive()
    }
}

/// `DefineSqlGraphElements`.
#[derive(Clone, PartialEq, Eq)]
pub struct DefineSql {
    /// The graph's id.
    pub graph_id: String,
    /// The file's path, for messages; the server never opens it.
    pub path: String,
    /// The file's text.
    pub text: String,
}

impl fmt::Debug for DefineSql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefineSql")
            .field("text_bytes", &self.text.len())
            .finish_non_exhaustive()
    }
}

/// `StartRun` as sent. Spark checks the selections against each other only after it has found the
/// graph, so they are not checked here.
#[derive(Clone, PartialEq, Eq)]
pub struct StartRun {
    /// The graph's id.
    pub graph_id: String,
    /// Whether every dataset is reset and recomputed.
    pub full_refresh_all: bool,
    /// The datasets to reset and recompute, as written.
    pub full_refresh_selection: Vec<String>,
    /// The datasets to update, as written.
    pub refresh_selection: Vec<String>,
    /// Whether the graph is only validated.
    pub dry: bool,
    /// The storage root of checkpoints and metadata.
    pub storage: Option<String>,
}

impl fmt::Debug for StartRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StartRun")
            .field("full_refresh_all", &self.full_refresh_all)
            .field("full_refresh_selection", &self.full_refresh_selection.len())
            .field("refresh_selection", &self.refresh_selection.len())
            .field("dry", &self.dry)
            .field("storage_set", &self.storage.is_some())
            .finish_non_exhaustive()
    }
}

/// Reads a pipeline command. `parser` holds the session settings a schema string is parsed with.
///
/// # Errors
/// `CONNECT_INVALID_PLAN.*` for a command that is not set, is not supported or is malformed,
/// `DEFINE_FLOW_ONCE_OPTION_NOT_SUPPORTED` for a flow that sets `once`, and the parser's errors
/// for a schema string.
pub fn pipeline_command(
    command: &pb::PipelineCommand,
    parser: &ParserOptions,
) -> Result<PipelineCommand> {
    let Some(command) = &command.command_type else {
        return Err(not_set(COMMAND, "COMMANDTYPE_NOT_SET"));
    };
    Ok(match command {
        CommandType::CreateDataflowGraph(c) => PipelineCommand::CreateGraph(CreateGraph {
            default_catalog: c.default_catalog.clone(),
            default_database: c.default_database.clone(),
            sql_conf: pairs(&c.sql_conf),
        }),
        CommandType::DropDataflowGraph(d) => PipelineCommand::DropGraph {
            graph_id: text(d.dataflow_graph_id.as_ref()),
        },
        CommandType::DefineOutput(d) => PipelineCommand::DefineOutput(define_output(d, parser)?),
        CommandType::DefineFlow(d) => PipelineCommand::DefineFlow(define_flow(d)?),
        CommandType::DefineSqlGraphElements(d) => PipelineCommand::DefineSql(DefineSql {
            graph_id: text(d.dataflow_graph_id.as_ref()),
            path: text(d.sql_file_path.as_ref()),
            text: text(d.sql_text.as_ref()),
        }),
        CommandType::StartRun(r) => PipelineCommand::StartRun(StartRun {
            graph_id: text(r.dataflow_graph_id.as_ref()),
            full_refresh_all: r.full_refresh_all.unwrap_or_default(),
            full_refresh_selection: r.full_refresh_selection.clone(),
            refresh_selection: r.refresh_selection.clone(),
            dry: r.dry.unwrap_or_default(),
            storage: r.storage.clone(),
        }),
        CommandType::GetQueryFunctionExecutionSignalStream(_)
        | CommandType::DefineFlowQueryFunctionResult(_)
        | CommandType::ExecuteOutputFlows(_)
        | CommandType::Extension(_) => {
            return Err(unsupported_variant(COMMAND, command.variant()));
        }
    })
}

/// `PipelinesHandler.defineOutput`. Spark reads the details its output type calls for and takes
/// other or missing ones as empty.
fn define_output(d: &pc::DefineOutput, parser: &ParserOptions) -> Result<DefineOutput> {
    if let Some(details @ OutputDetails::Extension(_)) = &d.details {
        return Err(unsupported_variant(DEFINE_OUTPUT, details.variant()));
    }
    let number = d.output_type.unwrap_or_default();
    let kind = match pb::OutputType::try_from(number) {
        Ok(pb::OutputType::MaterializedView) => {
            OutputKind::MaterializedView(table_details(d, parser)?)
        }
        Ok(pb::OutputType::Table) => OutputKind::StreamingTable(table_details(d, parser)?),
        Ok(pb::OutputType::TemporaryView) => OutputKind::TemporaryView,
        Ok(pb::OutputType::Sink) => OutputKind::Sink(match &d.details {
            Some(OutputDetails::SinkDetails(s)) => SinkDetails {
                format: s.format.clone(),
                options: pairs(&s.options),
            },
            _ => SinkDetails::default(),
        }),
        Ok(unspecified @ pb::OutputType::Unspecified) => {
            return Err(invalid_enum(
                "spark.connect.OutputType",
                unspecified.as_str_name(),
                number,
            ));
        }
        Err(_) => {
            return Err(invalid_enum(
                "spark.connect.OutputType",
                "UNRECOGNIZED",
                number,
            ));
        }
    };
    Ok(DefineOutput {
        graph_id: text(d.dataflow_graph_id.as_ref()),
        name: text(d.output_name.as_ref()),
        comment: text(d.comment.as_ref()),
        kind,
    })
}

fn table_details(d: &pc::DefineOutput, parser: &ParserOptions) -> Result<TableDetails> {
    let Some(OutputDetails::TableDetails(t)) = &d.details else {
        return Ok(TableDetails::default());
    };
    let schema = match &t.schema {
        None => None,
        Some(Schema::SchemaDataType(proto)) => match types::data_type(proto)? {
            DataType::Struct(fields) => Some(fields),
            _ => return Err(assertion("the schema of a table must be a struct")),
        },
        Some(Schema::SchemaString(ddl)) => Some(parse_table_schema(ddl, parser)?),
    };
    Ok(TableDetails {
        schema,
        format: t.format.clone(),
        partition_cols: t.partition_cols.clone(),
        clustering_columns: t.clustering_columns.clone(),
        properties: pairs(&t.table_properties),
    })
}

/// `PipelinesHandler.defineFlow`. Spark refuses `once` before anything else, also when it is false.
fn define_flow(d: &pc::DefineFlow) -> Result<DefineFlow> {
    let name = text(d.flow_name.as_ref());
    if d.once.is_some() {
        return Err(DefineFlowOnceOptionNotSupported { flow_name: name }.into());
    }
    let auto_cdc = match &d.details {
        None => return Err(not_set(DEFINE_FLOW, "DETAILS_NOT_SET")),
        Some(FlowDetails::RelationFlowDetails(_)) => None,
        Some(FlowDetails::AutoCdcFlowDetails(details)) => Some(auto_cdc::details(details)?),
        Some(other @ FlowDetails::Extension(_)) => {
            return Err(unsupported_variant(DEFINE_FLOW, other.variant()));
        }
    };
    Ok(DefineFlow {
        graph_id: text(d.dataflow_graph_id.as_ref()),
        name,
        target: text(d.target_dataset_name.as_ref()),
        sql_conf: pairs(&d.sql_conf),
        auto_cdc,
    })
}

fn text(field: Option<&String>) -> String {
    field.cloned().unwrap_or_default()
}

fn pairs(map: &BTreeMap<String, String>) -> Vec<(String, String)> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

#[cfg(test)]
mod tests;
