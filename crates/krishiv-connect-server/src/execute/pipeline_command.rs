// SPDX-License-Identifier: Apache-2.0
//! `pipeline_command`: the commands `pyspark.pipelines` and `spark-pipelines` register a dataflow
//! graph with (Spark's `PipelinesHandler`, v4.2.0 and v4.3.0). A graph lives in its session under
//! a server-made id ([`SessionEntry::add_pipeline`]) until the client drops it or the session ends.
//!
//! Each define command only registers: nothing is analyzed, written or run. As in Spark the graph
//! is looked up before the rest of the command is read, except the refusal of a flow's `once`.
//! `start_run` looks its graph up and is refused until the deploy and run path lands (P4-T044).
//!
//! The answers are one `pipeline_command_result` for a created graph, an output and a flow, and
//! nothing but the end of the stream for a dropped graph and a SQL file.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::{
    DataflowGraphNotFound, KrishivError, MultipartFlowNameNotSupported,
    TempViewNameTooManyNameParts,
};
use krishiv_connect::pipelines::{
    CreateGraph, DefineFlow, DefineOutput, OutputKind, PipelineCommand,
};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::pipeline_command::CommandType;
use krishiv_connect::proto::v4_3::pipeline_command::define_flow::Details;
use krishiv_connect::proto::v4_3::pipeline_command_result::{
    CreateDataflowGraphResult, DefineFlowResult, DefineOutputResult, ResultType,
};
use krishiv_connect::translate::Command as RunCommand;
use krishiv_session::pipeline_graph::{
    FlowQuery, GraphFlow, GraphName, GraphSink, GraphTable, GraphTableKind, GraphView, NameScope,
    PipelineGraphBuilder, SourceLocation, parse_name, register_sql,
};
use prost::Message;

use super::{Sender, Stop, complete, deep};
use crate::manager::SessionEntry;
use crate::operation::{random_uuid, replay::uuid_text};

/// The type of the extension `spark.sql()` carries when a flow's query function calls it.
const ANALYSIS_CONTEXT: &str = "spark.connect.PipelineAnalysisContext";

/// What a pipeline command needs from the message itself, next to its decoded form: the graph it
/// names even when the rest of it does not decode, and a flow's relation as the client sent it.
pub(super) struct Wire {
    graph_id: Option<String>,
    /// The bytes of the flow's `Relation`.
    relation: Option<Vec<u8>>,
    location: SourceLocation,
    /// The flow sets `once`, which is refused before its graph is looked up.
    once: bool,
}

impl Wire {
    /// The parts of `command`; `None` when it is not a pipeline command Krishiv registers or runs.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the thread that encodes a deep relation cannot be started.
    pub(super) fn of(command: &pb::Command) -> Result<Option<Self>, KrishivError> {
        let Some(command) = pipeline(command) else {
            return Ok(None);
        };
        let id = |id: &Option<String>| Some(id.clone().unwrap_or_default());
        let (graph_id, location) = match command {
            CommandType::CreateDataflowGraph(_) => (None, None),
            CommandType::DropDataflowGraph(c) => (id(&c.dataflow_graph_id), None),
            CommandType::DefineOutput(c) => {
                (id(&c.dataflow_graph_id), c.source_code_location.as_ref())
            }
            CommandType::DefineFlow(c) => {
                (id(&c.dataflow_graph_id), c.source_code_location.as_ref())
            }
            CommandType::StartRun(c) => (id(&c.dataflow_graph_id), None),
            CommandType::DefineSqlGraphElements(c) => (id(&c.dataflow_graph_id), None),
            _ => return Ok(None),
        };
        let relation = match flow_relation(command).flatten() {
            Some(relation) => Some(deep(|| relation.encode_to_vec())?),
            None => None,
        };
        Ok(Some(Self {
            graph_id,
            relation,
            location: location.map(source_location).unwrap_or_default(),
            once: matches!(command, CommandType::DefineFlow(f) if f.once.is_some()),
        }))
    }
}

fn pipeline(command: &pb::Command) -> Option<&CommandType> {
    match &command.command_type {
        Some(pb::command::CommandType::PipelineCommand(c)) => c.command_type.as_ref(),
        _ => None,
    }
}

fn flow_relation(command: &CommandType) -> Option<Option<&pb::Relation>> {
    match command {
        CommandType::DefineFlow(flow) => match &flow.details {
            Some(Details::RelationFlowDetails(details)) => Some(details.relation.as_ref()),
            _ => None,
        },
        _ => None,
    }
}

/// The relation a `define_flow` command holds: the inner `None` is a flow without one.
pub(super) fn relation(command: &pb::Command) -> Option<Option<&pb::Relation>> {
    pipeline(command).and_then(flow_relation)
}

fn source_location(location: &pb::SourceCodeLocation) -> SourceLocation {
    SourceLocation {
        file: location.file_name.clone(),
        line: location.line_number.and_then(|n| u32::try_from(n).ok()),
    }
}

/// Whether the request is `spark.sql()` called while a flow's query function runs. Its tables may
/// be datasets of the graph, so the server answers the query unanalyzed.
pub(super) fn in_query_function(request: &pb::ExecutePlanRequest) -> bool {
    request.user_context.as_ref().is_some_and(|user| {
        user.extensions
            .iter()
            .any(|e| e.type_url.rsplit('/').next() == Some(ANALYSIS_CONTEXT))
    })
}

/// Runs a pipeline command: the result it answers, when it has one. `run` is the decoded command
/// and `input` its flow's relation, each with the error that waited for the graph's lookup;
/// `client_code` says the relation holds Python functions; `refusal` answers `start_run`.
///
/// # Errors
/// `DATAFLOW_GRAPH_NOT_FOUND`; the decoder's and the translation's errors; an unknown catalog or
/// database of a new graph; the errors of names and of SQL files.
pub(super) async fn run(
    entry: &SessionEntry,
    run: Result<RunCommand, KrishivError>,
    wire: Wire,
    input: Option<Result<krishiv_plan::Plan, KrishivError>>,
    client_code: bool,
    refusal: KrishivError,
) -> Result<Option<ResultType>, KrishivError> {
    if wire.once {
        run?;
        return Err(refusal);
    }
    // Dropping a graph the session does not hold is not an error.
    let graph = wire.graph_id.as_deref().map(|id| {
        entry.pipeline(id).ok_or_else(|| {
            KrishivError::from(DataflowGraphNotFound {
                graph_id: id.to_owned(),
            })
        })
    });
    let (run, graph) = match (run, graph) {
        (Ok(RunCommand::Pipeline(PipelineCommand::DropGraph { graph_id })), _) => {
            entry.remove_pipeline(&graph_id);
            return Ok(None);
        }
        (run, None) => {
            return match run? {
                RunCommand::Pipeline(PipelineCommand::CreateGraph(c)) => {
                    create(entry, c).await.map(Some)
                }
                _ => Err(refusal),
            };
        }
        (run, Some(graph)) => (run, graph?),
    };
    let RunCommand::Pipeline(command) = run? else {
        return Err(refusal);
    };
    if let Some(input) = input {
        input?;
        if client_code {
            crate::auth::enforce(&crate::auth::client_code(), entry.session()).await?;
        }
    }
    let session = entry.session();
    let mut builder = graph.lock().unwrap_or_else(PoisonError::into_inner);
    match command {
        PipelineCommand::DefineOutput(output) => {
            let name = define_output(&mut builder, output, wire.location, session)?;
            Ok(Some(ResultType::DefineOutputResult(DefineOutputResult {
                resolved_identifier: Some(resolved(&name)),
            })))
        }
        PipelineCommand::DefineFlow(flow) => {
            let query = FlowQuery::Connect {
                relation: wire.relation.unwrap_or_default(),
                spark_version: session.spark_profile().line().to_owned(),
            };
            let name = define_flow(&mut builder, flow, query, wire.location, session)?;
            Ok(Some(ResultType::DefineFlowResult(DefineFlowResult {
                resolved_identifier: Some(resolved(&name)),
            })))
        }
        PipelineCommand::DefineSql(sql) => {
            register_sql(
                &mut builder,
                &sql.path,
                &sql.text,
                &session.parser_options(),
            )?;
            Ok(None)
        }
        _ => Err(refusal),
    }
}

/// `createDataflowGraph`: the graph's catalog and database become the session's current ones, as
/// in Spark, which is also what checks that they exist.
async fn create(entry: &SessionEntry, graph: CreateGraph) -> Result<ResultType, KrishivError> {
    let session = entry.session();
    let scope = NameScope {
        catalog: graph
            .default_catalog
            .unwrap_or_else(|| session.catalog().current_catalog()),
        database: graph
            .default_database
            .unwrap_or_else(|| session.catalog().current_database()),
    };
    session
        .catalog()
        .set_current_catalog(&scope.catalog)
        .await?;
    session
        .catalog()
        .set_current_database(&scope.database)
        .await?;
    let id = uuid_text(random_uuid()?);
    let builder = PipelineGraphBuilder::new(scope, graph.sql_conf.into_iter().collect());
    entry.add_pipeline(id.clone(), Arc::new(Mutex::new(builder)));
    Ok(ResultType::CreateDataflowGraphResult(
        CreateDataflowGraphResult {
            dataflow_graph_id: Some(id),
        },
    ))
}

fn define_output(
    builder: &mut PipelineGraphBuilder,
    output: DefineOutput,
    location: SourceLocation,
    session: &krishiv_session::Session,
) -> Result<GraphName, KrishivError> {
    let parts = parse_name(&output.name, &session.parser_options())?;
    let comment = Some(output.comment).filter(|c| !c.is_empty());
    let (kind, details) = match output.kind {
        OutputKind::MaterializedView(details) => (GraphTableKind::MaterializedView, details),
        OutputKind::StreamingTable(details) => (GraphTableKind::StreamingTable, details),
        OutputKind::TemporaryView => {
            // Spark's own error here is an internal one: the class it raises has no message.
            if parts.len() > 1 {
                return Err(TempViewNameTooManyNameParts {
                    actual_name: output.name,
                }
                .into());
            }
            let name = GraphName::unqualified(parts);
            builder.add_view(GraphView {
                name: name.clone(),
                persisted: false,
                properties: std::collections::BTreeMap::new(),
                comment,
                location,
            });
            return Ok(name);
        }
        OutputKind::Sink(sink) => {
            let name = GraphName::unqualified(parts);
            builder.add_sink(GraphSink {
                name: name.clone(),
                format: sink.format.unwrap_or_default(),
                options: sink.options.into_iter().collect(),
                location,
            });
            return Ok(name);
        }
    };
    let name = GraphName::qualified(parts, builder.scope())?;
    builder.add_table(GraphTable {
        name: name.clone(),
        kind,
        schema: details.schema,
        format: details.format,
        partition_cols: details.partition_cols,
        clustering_columns: details.clustering_columns,
        properties: details.properties.into_iter().collect(),
        comment,
        location,
    });
    Ok(name)
}

fn define_flow(
    builder: &mut PipelineGraphBuilder,
    flow: DefineFlow,
    query: FlowQuery,
    location: SourceLocation,
    session: &krishiv_session::Session,
) -> Result<GraphName, KrishivError> {
    let implicit = flow.is_implicit();
    let name = parse_name(&flow.name, &session.parser_options())?;
    if !implicit && name.len() > 1 {
        return Err(MultipartFlowNameNotSupported {
            flow_name: flow.name,
        }
        .into());
    }
    let target = parse_name(&flow.target, &session.parser_options())?;
    let written = GraphName::unqualified(target.clone());
    let unqualified =
        (implicit && builder.is_temporary_view(&written)) || builder.is_sink(&written);
    let (name, target) = if unqualified {
        (GraphName::unqualified(name), written)
    } else {
        (
            GraphName::qualified(name, builder.scope())?,
            GraphName::qualified(target, builder.scope())?,
        )
    };
    let scope = builder.scope().clone();
    builder.add_flow(GraphFlow {
        name: name.clone(),
        target,
        query,
        scope,
        sql_conf: flow.sql_conf.into_iter().collect(),
        location,
    });
    Ok(name)
}

/// The name as Spark answers it: a part the name does not have is left empty.
fn resolved(name: &GraphName) -> pb::ResolvedIdentifier {
    let (table, qualifier) = match name.parts() {
        [qualifier @ .., table] => (table.clone(), qualifier),
        [] => (String::new(), [].as_slice()),
    };
    let (catalog, namespace) = match qualifier {
        [catalog, namespace @ ..] if !namespace.is_empty() => (catalog.clone(), namespace),
        namespace => (String::new(), namespace),
    };
    pb::ResolvedIdentifier {
        catalog_name: catalog,
        namespace: namespace.to_vec(),
        table_name: table,
    }
}

/// Streams the command's result, when it has one, and ends the operation (`Work::Pipeline`).
pub(super) async fn produce(sender: &Sender, result: Option<ResultType>) -> Result<(), Stop> {
    sender.admit().await?;
    if let Some(result) = result {
        sender
            .send(sender.response(Some(ResponseType::PipelineCommandResult(
                pb::PipelineCommandResult {
                    result_type: Some(result),
                },
            ))))
            .await?;
    }
    complete(sender).await
}
