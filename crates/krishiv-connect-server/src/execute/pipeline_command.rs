// SPDX-License-Identifier: Apache-2.0
//! `pipeline_command`: the commands `pyspark.pipelines` and `spark-pipelines` register a dataflow
//! graph with (Spark's `PipelinesHandler`, v4.2.0 and v4.3.0). A graph lives in its session under
//! a server-made id ([`SessionEntry::add_pipeline`]) until the client drops it or the session ends.
//!
//! Each define command only registers: nothing is analyzed, written or run. As in Spark the graph
//! is looked up before the rest of the command is read, except the refusal of a flow's `once`.
//! `start_run` checks the graph and the request ([`PipelineStart`]) before it answers; the deploy and
//! the run are the operation's own work, so their events stream as they happen and an interrupt or a
//! release drops them.
//!
//! The answers are one `pipeline_command_result` for a created graph, an output and a flow, and
//! nothing but the end of the stream for a dropped graph and a SQL file. A run answers one
//! `pipeline_event_result` per event.

use std::time::SystemTime;

use krishiv_common::error::{
    DataflowGraphNotFound, KrishivError, KrishivPipelineStorageRequired,
    SparkConnectIllegalStateExecutionStateExecuteHolderAlreadyExistsGraph,
    TempViewNameTooManyNameParts,
};
use krishiv_common::names::{parse_attribute_name, quote_parts};
use krishiv_connect::pipelines::{
    AutoCdcColumns, AutoCdcDetails, CreateGraph, DefineFlow, DefineOutput, OutputKind,
    PipelineCommand, StartRun,
};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::expression::ExprType;
use krishiv_connect::proto::v4_3::pipeline_command::CommandType;
use krishiv_connect::proto::v4_3::pipeline_command::define_flow::{AutoCdcFlowDetails, Details};
use krishiv_connect::proto::v4_3::pipeline_command_result::{
    CreateDataflowGraphResult, DefineFlowResult, DefineOutputResult, ResultType,
};
use krishiv_connect::translate::Command as RunCommand;
use krishiv_session::Session;
use krishiv_session::pipeline_graph::{
    AutoCdcSpec, CdcColumns, CdcExpr, FlowQuery, GraphFlow, GraphName, GraphSink, GraphTable,
    GraphTableKind, GraphView, NameScope, PipelineGraphBuilder, PipelineStart, RunSelection,
    ScdType, SourceLocation, parse_name, register_sql,
};
use krishiv_session::pipelines::{RunEvent, RunWriter};
use prost::Message;
use tokio::sync::mpsc;

use super::{Sender, Stop, complete, deep};
use crate::manager::{HeldGraph, SessionEntry};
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
    /// An Auto CDC flow's encoded `sequence_by`.
    sequence_by: Option<Vec<u8>>,
    /// An Auto CDC flow's encoded `apply_as_deletes`.
    delete_when: Option<Vec<u8>>,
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
        let (sequence_by, delete_when) = match auto_cdc_details(command) {
            Some(d) => (
                encoded(d.sequence_by.as_ref())?,
                encoded(d.apply_as_deletes.as_ref())?,
            ),
            None => (None, None),
        };
        Ok(Some(Self {
            graph_id,
            relation,
            sequence_by,
            delete_when,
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

fn auto_cdc_details(command: &CommandType) -> Option<&AutoCdcFlowDetails> {
    match command {
        CommandType::DefineFlow(flow) => match &flow.details {
            Some(Details::AutoCdcFlowDetails(details)) => Some(details),
            _ => None,
        },
        _ => None,
    }
}

fn encoded(expression: Option<&pb::Expression>) -> Result<Option<Vec<u8>>, KrishivError> {
    expression.map(|e| deep(|| e.encode_to_vec())).transpose()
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

/// The definition an Auto CDC flow of a client has, the same as the one of its SQL statement.
fn auto_cdc_spec(
    details: &AutoCdcDetails,
    sequence_by: Vec<u8>,
    delete_when: Option<Vec<u8>>,
    session: &Session,
) -> Result<AutoCdcSpec, KrishivError> {
    Ok(AutoCdcSpec {
        source: format!("STREAM {}", quote_parts(&details.source)),
        keys: details.keys.clone(),
        sequence_by: cdc_expression(sequence_by, session)?,
        delete_when: delete_when
            .map(|expression| cdc_expression(expression, session))
            .transpose()?,
        columns: details.columns.as_ref().map(cdc_columns),
        scd_type: if details.scd_type_2 {
            ScdType::Type2
        } else {
            ScdType::Type1
        },
        track_history: details.track_history.as_ref().map(cdc_columns),
        case_sensitive: session.parser_options().case_sensitive,
    })
}

/// An expression of an Auto CDC flow. A column and SQL text are kept as SQL text, which a flow applies; any other
/// expression stays encoded, and the graph refuses it.
///
/// # Errors
/// Spark's error of a column name that is none.
fn cdc_expression(expression: Vec<u8>, session: &Session) -> Result<CdcExpr, KrishivError> {
    let decoded = pb::Expression::decode(expression.as_slice())
        .ok()
        .and_then(|e| e.expr_type);
    match decoded {
        Some(ExprType::UnresolvedAttribute(column))
            if column.plan_id.is_none() && !column.is_metadata_column.unwrap_or_default() =>
        {
            let parts = parse_attribute_name(&column.unparsed_identifier)?;
            Ok(CdcExpr::Sql(quote_parts(&parts)))
        }
        Some(ExprType::ExpressionString(text)) => Ok(CdcExpr::Sql(text.expression)),
        _ => Ok(CdcExpr::Connect {
            expression,
            spark_version: session.spark_profile().line().to_owned(),
        }),
    }
}

fn cdc_columns(columns: &AutoCdcColumns) -> CdcColumns {
    match columns {
        AutoCdcColumns::Only(names) => CdcColumns::Only(names.clone()),
        AutoCdcColumns::Except(names) => CdcColumns::Except(names.clone()),
    }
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

/// Runs a pipeline command up to its answer; a `start_run` is only checked here. `run` is the decoded command
/// and `input` its flow's relation, each with the error that waited for the graph's lookup;
/// `client_code` says the relation holds Python functions; `named` is the run an impersonating caller says a
/// `start_run` starts; `refusal` answers a
/// command this server does not run.
///
/// # Errors
/// `DATAFLOW_GRAPH_NOT_FOUND`; the decoder's and the translation's errors; an unknown catalog or
/// database of a new graph; the errors of names and of SQL files; those of
/// [`start_run`].
pub(super) async fn run(
    entry: &SessionEntry,
    run: Result<RunCommand, KrishivError>,
    wire: Wire,
    input: Option<Result<krishiv_plan::Plan, KrishivError>>,
    client_code: bool,
    named: Option<&str>,
    refusal: KrishivError,
) -> Result<Answer, KrishivError> {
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
            return Ok(Answer::Result(None));
        }
        (run, None) => {
            return match run? {
                RunCommand::Pipeline(PipelineCommand::CreateGraph(c)) => {
                    Ok(Answer::Result(Some(create(entry, c).await?)))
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
    let mut builder = graph.builder();
    let result = match command {
        PipelineCommand::DefineOutput(output) => {
            let name = define_output(&mut builder, output, wire.location, session)?;
            Some(ResultType::DefineOutputResult(DefineOutputResult {
                resolved_identifier: Some(resolved(&name)),
            }))
        }
        PipelineCommand::DefineFlow(flow) => {
            let query = match &flow.auto_cdc {
                Some(details) => FlowQuery::AutoCdc(Box::new(auto_cdc_spec(
                    details,
                    wire.sequence_by.unwrap_or_default(),
                    wire.delete_when,
                    session,
                )?)),
                None => FlowQuery::Connect {
                    relation: wire.relation.unwrap_or_default(),
                    spark_version: session.spark_profile().line().to_owned(),
                },
            };
            let name = define_flow(&mut builder, flow, query, wire.location, session)?;
            Some(ResultType::DefineFlowResult(DefineFlowResult {
                resolved_identifier: Some(resolved(&name)),
            }))
        }
        PipelineCommand::DefineSql(sql) => {
            register_sql(
                &mut builder,
                &sql.path,
                &sql.text,
                &session.parser_options(),
            )?;
            None
        }
        PipelineCommand::StartRun(run) => {
            let start = start_run(session, &graph, &builder, run, named)?;
            return Ok(Answer::Run(Box::new(CheckedRun {
                session: session.clone(),
                start,
            })));
        }
        _ => return Err(refusal),
    };
    Ok(Answer::Result(result))
}

/// Checks a `start_run` and marks its graph as started. A refused start leaves the graph as it was, so
/// the client can define what is missing and start it again. `named` must be the run the session's settings name.
fn start_run(
    session: &Session,
    graph: &HeldGraph,
    builder: &PipelineGraphBuilder,
    run: StartRun,
    named: Option<&str>,
) -> Result<PipelineStart, KrishivError> {
    let storage = run.storage.ok_or(KrishivPipelineStorageRequired {})?;
    let selection = RunSelection::new(
        run.full_refresh_all,
        &run.refresh_selection,
        &run.full_refresh_selection,
        builder.scope(),
        &session.parser_options(),
    )?;
    let writer = RunWriter::of_session(session)?;
    // A dry run records no run that a repeat could join.
    let repeatable = writer.clone().filter(|_| !run.dry);
    let start = PipelineStart::new(&builder.finish()?, storage, selection, run.dry)?;
    let start = match named {
        Some(named) => start.written_by_named(writer, named)?,
        None => start.written_by(writer),
    }
    .sent_again(&graph.first_sent);
    if !graph.start(repeatable.as_ref()) {
        return Err(
            SparkConnectIllegalStateExecutionStateExecuteHolderAlreadyExistsGraph {
                graph_id: run.graph_id,
            }
            .into(),
        );
    }
    Ok(start)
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
    let builder = PipelineGraphBuilder::new(scope, graph.sql_conf.into_iter().collect())
        .case_sensitive(session.parser_options().case_sensitive);
    entry.add_pipeline(id.clone(), builder);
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
        primary_key: Vec::new(),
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
    let (name, target) = builder.flow_names(&flow.name, &flow.target, &session.parser_options())?;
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

/// What a pipeline command answers.
pub(super) enum Answer {
    /// The command is done; the result it answers, when it has one.
    Result(Option<ResultType>),
    /// A checked run, still to be deployed and run.
    Run(Box<CheckedRun>),
}

/// A run whose graph and request passed their checks, and the session it runs in.
pub(super) struct CheckedRun {
    session: Session,
    start: PipelineStart,
}

/// The responses of a pipeline command.
pub(super) async fn produce(sender: &Sender, answer: Answer) -> Result<(), Stop> {
    sender.admit().await?;
    match answer {
        Answer::Result(None) => {}
        Answer::Result(Some(result)) => {
            let result = pb::PipelineCommandResult {
                result_type: Some(result),
            };
            sender
                .send(sender.response(Some(ResponseType::PipelineCommandResult(result))))
                .await?;
        }
        Answer::Run(run) => Box::pin(run_events(sender, *run)).await?,
    }
    complete(sender).await
}

/// Runs `start`, sending each event as it comes. The events of a run that fails are sent before its
/// error.
async fn run_events(sender: &Sender, run: CheckedRun) -> Result<(), Stop> {
    let CheckedRun { session, start } = run;
    // A run reports a few events per flow, so the queue behind a slow client stays small.
    let (events, mut received) = mpsc::unbounded_channel();
    let run = async move {
        let mut report = |event: RunEvent| {
            // The receiver outlives the run.
            let _ = events.send((SystemTime::now(), event.message));
        };
        start.execute(&session, &mut report).await
    };
    let send = async {
        while let Some((time, message)) = received.recv().await {
            let event = pb::PipelineEventResult {
                event: Some(pb::PipelineEvent {
                    timestamp: Some(time.into()),
                    message: Some(message),
                }),
            };
            sender
                .send(sender.response(Some(ResponseType::PipelineEventResult(event))))
                .await?;
        }
        Ok::<(), Stop>(())
    };
    // The run drops its end of the queue when it is done, which ends `send`; a client that is gone
    // ends both.
    let (ran, ()) = tokio::try_join!(async { Ok(run.await) }, send)?;
    ran.map_err(Stop::from)
}
