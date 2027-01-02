// SPDX-License-Identifier: Apache-2.0
//! `pipeline_command` over Spark Connect (P4-T044), end to end over a raw tonic client: creating
//! and dropping a dataflow graph, defining outputs, flows and SQL files, the names they answer,
//! the errors and their order. The expected answers are Spark's, recorded in
//! `tests/spark-golden/pipelines/spark-4.2.0-wire.txt`.
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]
#![expect(
    clippy::disallowed_methods,
    reason = "the tests read back the server's status details and Arrow data"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::expression::literal::LiteralType;
use krishiv_connect::proto::v4_3::expression::{
    ExprType, ExpressionString, Literal, UnresolvedAttribute, UnresolvedFunction,
};
use krishiv_connect::proto::v4_3::pipeline_command::define_flow::{
    AutoCdcFlowDetails, Details, WriteRelationFlowDetails,
};
use krishiv_connect::proto::v4_3::pipeline_command::{self as wire, CommandType};
use krishiv_connect::proto::v4_3::pipeline_command_result::ResultType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_plan::FunctionId;
use krishiv_plan::analyzer::{BuiltinFunctions, FunctionLookup, FunctionRegistry, SparkProfile};
use krishiv_session::Session;
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";
const OTHER_SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d11";

struct Running {
    channel: Channel,
    _stop: oneshot::Sender<()>,
}

async fn start() -> Running {
    start_with(Session::new).await
}

/// A server whose sessions `session` makes.
async fn start_with(
    session: impl Fn() -> Result<Session, KrishivError> + Send + Sync + 'static,
) -> Running {
    let factory = move |_: &krishiv_session::auth::Authenticated,
                        _: krishiv_session::Transport,
                        _: Option<SparkProfile>| session();
    let manager = Arc::new(SessionManager::new(
        Box::new(factory),
        SessionLimits::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(manager, ConnectServerConfig::default());
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    Running {
        channel,
        _stop: stop,
    }
}

fn path(rpc: &str) -> tonic::codegen::http::uri::PathAndQuery {
    format!("/spark.connect.SparkConnectService/{rpc}")
        .parse()
        .expect("path")
}

fn relation(rel: RelType) -> pb::Relation {
    pb::Relation {
        common: None,
        rel_type: Some(rel),
    }
}

fn range(end: i64) -> pb::Relation {
    relation(RelType::Range(pb::Range {
        start: Some(0),
        end,
        step: 1,
        num_partitions: Some(1),
    }))
}

async fn send(
    run: &Running,
    session: &str,
    request: pb::ExecutePlanRequest,
) -> Result<Vec<ResponseType>, tonic::Status> {
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut live = grpc
        .server_streaming(
            tonic::Request::new(pb::ExecutePlanRequest {
                session_id: session.to_owned(),
                ..request
            }),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(m) = live.message().await? {
        out.extend(m.response_type);
    }
    Ok(out)
}

/// Runs a pipeline command in `session`: all its responses.
async fn responses_in(
    run: &Running,
    session: &str,
    c: CommandType,
) -> Result<Vec<ResponseType>, tonic::Status> {
    let plan = pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(pb::command::CommandType::PipelineCommand(Box::new(
                pb::PipelineCommand {
                    command_type: Some(c),
                },
            ))),
        }))),
    };
    let request = pb::ExecutePlanRequest {
        plan: Some(plan),
        ..Default::default()
    };
    send(run, session, request).await
}

/// Runs a pipeline command in `session`: its results.
async fn pipeline_in(
    run: &Running,
    session: &str,
    c: CommandType,
) -> Result<Vec<ResultType>, tonic::Status> {
    let responses = responses_in(run, session, c).await?;
    Ok(responses
        .into_iter()
        .map(|r| match r {
            ResponseType::PipelineCommandResult(r) => r.result_type.expect("a result"),
            other => panic!("{other:?}"),
        })
        .collect())
}

async fn pipeline(run: &Running, c: CommandType) -> Result<Vec<ResultType>, tonic::Status> {
    pipeline_in(run, SESSION, c).await
}

/// The error class of a pipeline command that must fail.
async fn refused(run: &Running, c: CommandType) -> String {
    error_class(&pipeline(run, c).await.expect_err("refused"))
}

async fn create(run: &Running) -> String {
    let results = pipeline(run, CommandType::CreateDataflowGraph(Default::default()))
        .await
        .expect("create");
    match results.as_slice() {
        [ResultType::CreateDataflowGraphResult(r)] => r.dataflow_graph_id.clone().expect("an id"),
        other => panic!("{other:?}"),
    }
}

fn output(graph: &str, name: &str, kind: pb::OutputType) -> CommandType {
    CommandType::DefineOutput(Box::new(wire::DefineOutput {
        dataflow_graph_id: Some(graph.to_owned()),
        output_name: Some(name.to_owned()),
        output_type: Some(kind as i32),
        ..Default::default()
    }))
}

fn flow(graph: &str, name: &str, target: &str) -> wire::DefineFlow {
    wire::DefineFlow {
        dataflow_graph_id: Some(graph.to_owned()),
        flow_name: Some(name.to_owned()),
        target_dataset_name: Some(target.to_owned()),
        details: Some(Details::RelationFlowDetails(Box::new(
            WriteRelationFlowDetails {
                relation: Some(range(3)),
            },
        ))),
        ..Default::default()
    }
}

fn define(f: wire::DefineFlow) -> CommandType {
    CommandType::DefineFlow(Box::new(f))
}

fn sql(graph: &str, text: &str) -> CommandType {
    CommandType::DefineSqlGraphElements(Box::new(wire::DefineSqlGraphElements {
        dataflow_graph_id: Some(graph.to_owned()),
        sql_file_path: Some("f.sql".to_owned()),
        sql_text: Some(text.to_owned()),
    }))
}

fn start_run(graph: &str) -> CommandType {
    CommandType::StartRun(Box::new(wire::StartRun {
        dataflow_graph_id: Some(graph.to_owned()),
        ..Default::default()
    }))
}

/// The name an output or a flow was answered with: catalog, namespace, table.
fn name(results: &[ResultType]) -> (String, Vec<String>, String) {
    let id = match results {
        [ResultType::DefineOutputResult(r)] => r.resolved_identifier.clone(),
        [ResultType::DefineFlowResult(r)] => r.resolved_identifier.clone(),
        other => panic!("{other:?}"),
    }
    .expect("a name");
    (id.catalog_name, id.namespace, id.table_name)
}

fn full(table: &str) -> (String, Vec<String>, String) {
    (
        "spark_catalog".to_owned(),
        vec!["default".to_owned()],
        table.to_owned(),
    )
}

fn bare(table: &str) -> (String, Vec<String>, String) {
    (String::new(), Vec::new(), table.to_owned())
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(btree_map = "string, string", tag = "3")]
    metadata: BTreeMap<String, String>,
}

fn error_info(status: &tonic::Status) -> BTreeMap<String, String> {
    let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
    let info = ErrorInfo::decode(rpc.details[0].value.as_slice()).expect("ErrorInfo");
    let params = info
        .metadata
        .get("messageParameters")
        .cloned()
        .unwrap_or_default();
    serde_json::from_str(&params).expect("messageParameters is a JSON object")
}

fn error_class(status: &tonic::Status) -> String {
    let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
    ErrorInfo::decode(rpc.details[0].value.as_slice())
        .expect("ErrorInfo")
        .metadata
        .get("errorClass")
        .cloned()
        .unwrap_or_default()
}

/// The Java classes PySpark picks its exception from.
fn error_classes(status: &tonic::Status) -> String {
    let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
    ErrorInfo::decode(rpc.details[0].value.as_slice())
        .expect("ErrorInfo")
        .metadata
        .get("classes")
        .cloned()
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outputs_and_flows_answer_their_resolved_names() {
    use pb::OutputType::{MaterializedView, Sink, Table, TemporaryView};
    let run = start().await;
    let g = create(&run).await;
    for (written, kind, expected) in [
        ("mv", MaterializedView, full("mv")),
        ("default.st", Table, full("st")),
        ("tv", TemporaryView, bare("tv")),
        ("snk", Sink, bare("snk")),
        (
            "a.snk",
            Sink,
            (String::new(), vec!["a".to_owned()], "snk".to_owned()),
        ),
    ] {
        let results = pipeline(&run, output(&g, written, kind)).await;
        assert_eq!(name(&results.expect(written)), expected, "{written}");
    }
    for (flow_name, target, expected) in [
        ("mv", "mv", full("mv")),
        ("extra", "st", full("extra")),
        ("tv", "tv", bare("tv")),
        ("to_sink", "snk", bare("to_sink")),
        // The target is looked for when the pipeline starts.
        ("nowhere", "missing", full("nowhere")),
    ] {
        let results = pipeline(&run, define(flow(&g, flow_name, target))).await;
        assert_eq!(name(&results.expect(flow_name)), expected, "{flow_name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_belongs_to_its_session_until_it_is_dropped() {
    let run = start().await;
    let g = create(&run).await;
    let other = pipeline_in(&run, OTHER_SESSION, sql(&g, "")).await;
    let status = other.expect_err("another session's graph");
    assert_eq!(error_class(&status), "DATAFLOW_GRAPH_NOT_FOUND");
    assert_eq!(error_info(&status).get("graphId"), Some(&g));

    assert_eq!(pipeline(&run, sql(&g, "")).await.expect("own"), []);
    let drop = |id: &str| {
        CommandType::DropDataflowGraph(Box::new(wire::DropDataflowGraph {
            dataflow_graph_id: Some(id.to_owned()),
        }))
    };
    assert_eq!(pipeline(&run, drop(&g)).await.expect("drop"), []);
    assert_eq!(pipeline(&run, drop(&g)).await.expect("drop again"), []);
    for c in [
        sql(&g, ""),
        start_run(&g),
        define(flow(&g, "f", "t")),
        // The graph is looked up before the output's type is read.
        output(&g, "t", pb::OutputType::Unspecified),
        define(wire::DefineFlow {
            details: None,
            ..flow(&g, "f", "t")
        }),
    ] {
        assert_eq!(refused(&run, c).await, "DATAFLOW_GRAPH_NOT_FOUND");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_definitions_name_sparks_errors() {
    let run = start().await;
    let g = create(&run).await;
    let once = wire::DefineFlow {
        once: Some(false),
        ..flow("no such graph", "f", "t")
    };
    assert_eq!(
        refused(&run, define(once)).await,
        "DEFINE_FLOW_ONCE_OPTION_NOT_SUPPORTED",
        "checked before the graph is looked up"
    );
    assert_eq!(
        refused(&run, define(flow(&g, "default.f", "t"))).await,
        "MULTIPART_FLOW_NAME_NOT_SUPPORTED"
    );
    assert_eq!(
        refused(&run, output(&g, "a.tv", pb::OutputType::TemporaryView)).await,
        "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS"
    );
    assert_eq!(
        refused(&run, output(&g, "", pb::OutputType::Table)).await,
        "PARSE_EMPTY_STATEMENT"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_graph_sets_the_sessions_catalog_and_database() {
    let run = start().await;
    let with = |catalog: Option<&str>, database: Option<&str>| {
        CommandType::CreateDataflowGraph(Box::new(wire::CreateDataflowGraph {
            default_catalog: catalog.map(str::to_owned),
            default_database: database.map(str::to_owned),
            ..Default::default()
        }))
    };
    assert_eq!(
        refused(&run, with(Some("nope"), None)).await,
        "CATALOG_NOT_FOUND"
    );
    assert_eq!(
        refused(&run, with(None, Some("nope"))).await,
        "SCHEMA_NOT_FOUND"
    );
    pipeline(&run, with(Some("spark_catalog"), Some("default")))
        .await
        .expect("a catalog and a database that exist");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sql_file_registers_its_datasets_and_names_the_refused_statement() {
    let run = start().await;
    let g = create(&run).await;
    let text = "CREATE TEMPORARY VIEW tv AS SELECT 1 AS id;\nSELECT 1";
    let status = pipeline(&run, sql(&g, text)).await.expect_err("a query");
    assert_eq!(
        error_class(&status),
        "PIPELINE_SQL_GRAPH_ELEMENT_REGISTRATION_ERROR"
    );
    // The view before the refused statement stays: an implicit flow into it is not qualified.
    let results = pipeline(&run, define(flow(&g, "tv", "tv"))).await;
    assert_eq!(name(&results.expect("flow")), bare("tv"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spark_sql_in_a_query_function_is_answered_without_analysis() {
    let run = start().await;
    let request = |extensions: Vec<prost_types::Any>| pb::ExecutePlanRequest {
        user_context: Some(pb::UserContext {
            extensions,
            ..Default::default()
        }),
        plan: Some(pb::Plan {
            op_type: Some(OpType::Command(Box::new(pb::Command {
                command_type: Some(pb::command::CommandType::SqlCommand(Box::new(
                    pb::SqlCommand {
                        input: Some(relation(RelType::Sql(pb::Sql {
                            query: "SELECT * FROM a_dataset_of_the_graph".to_owned(),
                            ..Default::default()
                        }))),
                        ..Default::default()
                    },
                ))),
            }))),
        }),
        ..Default::default()
    };
    let context = prost_types::Any {
        type_url: "type.googleapis.com/spark.connect.PipelineAnalysisContext".to_owned(),
        value: Vec::new(),
    };
    let responses = send(&run, SESSION, request(vec![context]))
        .await
        .expect("unanalyzed");
    assert!(
        responses
            .iter()
            .any(|r| matches!(r, ResponseType::SqlCommandResult(r) if r.relation.is_some())),
        "{responses:?}"
    );
    let status = send(&run, SESSION, request(Vec::new()))
        .await
        .expect_err("analyzed outside a query function");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
}

const VIEW: &str = "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a";

/// A run of `graph` with a storage root, changed by `change`.
fn run_of(graph: &str, change: impl FnOnce(&mut wire::StartRun)) -> CommandType {
    let mut start = wire::StartRun {
        dataflow_graph_id: Some(graph.to_owned()),
        storage: Some("file:///tmp/krishiv-pipelines-test".to_owned()),
        ..Default::default()
    };
    change(&mut start);
    CommandType::StartRun(Box::new(start))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_needs_an_absolute_storage_root() {
    let run = start().await;
    let g = create(&run).await;
    pipeline(&run, sql(&g, VIEW)).await.expect("sql");
    assert_eq!(
        refused(&run, start_run(&g)).await,
        "KRISHIV_PIPELINE_STORAGE_REQUIRED"
    );
    let relative = run_of(&g, |r| r.storage = Some("some/dir".to_owned()));
    assert_eq!(
        refused(&run, relative).await,
        "PIPELINE_STORAGE_ROOT_INVALID"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_refuses_a_contradictory_selection() {
    let run = start().await;
    let g = create(&run).await;
    pipeline(&run, sql(&g, VIEW)).await.expect("sql");
    let all_and_one = run_of(&g, |r| {
        r.full_refresh_all = Some(true);
        r.refresh_selection = vec!["mv".to_owned()];
    });
    let both_lists = run_of(&g, |r| {
        r.full_refresh_selection = vec!["mv".to_owned()];
        r.refresh_selection = vec!["mv".to_owned()];
    });
    for refusal in [all_and_one, both_lists] {
        assert_eq!(
            refused(&run, refusal).await,
            "KRISHIV_PIPELINE_SELECTION_INVALID"
        );
    }
}

fn column(name: &str) -> pb::Expression {
    pb::Expression {
        expr_type: Some(ExprType::UnresolvedAttribute(UnresolvedAttribute {
            unparsed_identifier: name.to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// A type 1 Auto CDC flow into `target` with key `id`, after `change`.
fn auto_cdc(
    graph: &str,
    target: &str,
    change: impl FnOnce(&mut AutoCdcFlowDetails),
) -> CommandType {
    let mut details = AutoCdcFlowDetails {
        source: Some("changes".to_owned()),
        keys: vec![column("id")],
        sequence_by: Some(column("id")),
        ..Default::default()
    };
    change(&mut details);
    define(wire::DefineFlow {
        details: Some(Details::AutoCdcFlowDetails(Box::new(details))),
        ..flow(graph, "f", target)
    })
}

/// `name = 'd'`, built from functions as `col(name) == 'd'` is.
fn equals_d(name: &str) -> pb::Expression {
    let literal = pb::Expression {
        expr_type: Some(ExprType::Literal(Literal {
            literal_type: Some(LiteralType::String("d".to_owned())),
            ..Default::default()
        })),
        ..Default::default()
    };
    pb::Expression {
        expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: "==".to_owned(),
            arguments: vec![column(name), literal],
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// An Auto CDC flow is part of the graph, with Spark's errors for its definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auto_cdc_flow_is_defined_with_sparks_errors() {
    let run = start().await;
    let g = create(&run).await;
    assert_eq!(
        refused(&run, auto_cdc(&g, "t", |d| d.source = None)).await,
        "AUTOCDC_MISSING_SOURCE"
    );
    assert_eq!(
        refused(&run, auto_cdc(&g, "t", |d| d.keys.clear())).await,
        "AUTOCDC_EMPTY_KEYS"
    );
    pipeline(&run, auto_cdc(&g, "t", |_| ()))
        .await
        .expect("the flow is accepted");
}

/// The status a run of one Auto CDC flow fails with, after `change` to the flow.
async fn run_failure(change: impl FnOnce(&mut AutoCdcFlowDetails)) -> tonic::Status {
    let run = start().await;
    let g = create(&run).await;
    pipeline(&run, output(&g, "t", pb::OutputType::Table))
        .await
        .expect("output");
    pipeline(&run, auto_cdc(&g, "t", change))
        .await
        .expect("the flow is accepted");
    pipeline(&run, run_of(&g, |_| ()))
        .await
        .expect_err("the run fails")
}

/// A flow applies expressions that are columns or SQL text; one built from functions is refused, never left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auto_cdc_expression_is_a_column_or_sql_text() {
    let status = run_failure(|d| d.apply_as_deletes = Some(equals_d("op"))).await;
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        status.message().contains("AUTO CDC flows"),
        "{}",
        status.message()
    );
    if !cfg!(feature = "streaming") {
        return;
    }
    // The source does not exist, so the run still fails, but no longer for its expressions.
    let status = run_failure(|d| {
        d.apply_as_deletes = Some(pb::Expression {
            expr_type: Some(ExprType::ExpressionString(ExpressionString {
                expression: "op = 'd'".to_owned(),
            })),
            ..Default::default()
        });
    })
    .await;
    assert!(
        !status.message().contains("AUTO CDC flows"),
        "{}",
        status.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_needs_datasets_and_their_flows() {
    let run = start().await;
    let g = create(&run).await;
    assert_eq!(
        refused(&run, run_of(&g, |_| ())).await,
        "RUN_EMPTY_PIPELINE"
    );
    pipeline(&run, output(&g, "t", pb::OutputType::Table))
        .await
        .expect("output");
    assert_eq!(
        refused(&run, run_of(&g, |_| ())).await,
        "PIPELINE_DATASET_WITHOUT_FLOW"
    );
}

/// A refused start leaves the graph startable; a started graph is not started again, dry run or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_is_started_once() {
    let run = start().await;
    let g = create(&run).await;
    pipeline(&run, sql(&g, VIEW)).await.expect("sql");
    refused(&run, start_run(&g)).await;
    let dry = responses_in(&run, SESSION, run_of(&g, |r| r.dry = Some(true)))
        .await
        .expect("a dry run");
    let messages: Vec<_> = dry
        .iter()
        .map(|response| match response {
            ResponseType::PipelineEventResult(r) => r
                .event
                .as_ref()
                .and_then(|e| e.message.as_deref())
                .expect("a message"),
            other => panic!("{other:?}"),
        })
        .collect();
    let [plan, completed] = messages[..] else {
        panic!("{messages:?}");
    };
    assert_eq!(completed, "Run is COMPLETED.");
    let plan: serde_json::Value =
        serde_json::from_str(plan.strip_prefix("Plan: ").expect("a plan")).expect("JSON");
    assert_eq!(plan["change"], "added", "{plan}");
    assert_eq!(plan["kind"], "materialized_view", "{plan}");
    assert_eq!(plan["reads"], serde_json::json!([]), "{plan}");
    let fingerprint = plan["graph_fingerprint"].as_str().expect("a fingerprint");
    assert!(
        fingerprint.len() == 32 && fingerprint.bytes().all(|b| b.is_ascii_hexdigit()),
        "{plan}"
    );
    assert_eq!(
        plan.get("compared_version"),
        Some(&serde_json::Value::Null),
        "{plan}"
    );
    assert_eq!(plan["effect"], "initial", "{plan}");
    assert_eq!(plan["schema"]["type"], "struct", "{plan}");
    let again = pipeline(&run, run_of(&g, |_| ()))
        .await
        .expect_err("started already");
    assert_eq!(
        error_class(&again),
        "SPARK_CONNECT_ILLEGAL_STATE.EXECUTION_STATE_EXECUTE_HOLDER_ALREADY_EXISTS_GRAPH"
    );
    assert!(
        error_classes(&again).starts_with(r#"["org.apache.spark.SparkIllegalStateException""#),
        "{}",
        error_classes(&again)
    );
}

/// Sets `pairs` on the test session through the `Config` RPC.
async fn set_conf(run: &Running, pairs: &[(&str, &str)]) {
    use pb::config_request::operation::OpType as ConfOp;
    let request = pb::ConfigRequest {
        session_id: SESSION.to_owned(),
        operation: Some(pb::config_request::Operation {
            op_type: Some(ConfOp::Set(pb::config_request::Set {
                pairs: pairs
                    .iter()
                    .map(|(key, value)| pb::KeyValue {
                        key: (*key).to_owned(),
                        value: Some((*value).to_owned()),
                    })
                    .collect(),
                silent: None,
            })),
        }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        tonic::Request::new(request),
        path("Config"),
        tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
    )
    .await
    .expect("config set");
}

/// The session's settings name the writer of a run: all three or none, with a scope a new pipeline can have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_reads_its_writer_from_the_session() {
    let run = start().await;
    let g = create(&run).await;
    pipeline(&run, sql(&g, VIEW)).await.expect("sql");
    set_conf(&run, &[("krishiv.stream.writerToken", "3")]).await;
    assert_eq!(
        refused(&run, run_of(&g, |_| ())).await,
        "KRISHIV_PIPELINE_WRITER_INVALID.INCOMPLETE"
    );
    set_conf(
        &run,
        &[
            ("krishiv.stream.writerScope", "p"),
            ("krishiv.pipelines.requestId", "q1"),
        ],
    )
    .await;
    assert_eq!(
        refused(&run, run_of(&g, |_| ())).await,
        "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_NOT_USABLE"
    );
}

/// The plan of a dry run of `graph`, by the last part of each member's name.
async fn dry_run(run: &Running, graph: &str) -> BTreeMap<String, serde_json::Value> {
    let responses = responses_in(run, SESSION, run_of(graph, |r| r.dry = Some(true)))
        .await
        .expect("a dry run");
    responses
        .iter()
        .filter_map(|response| match response {
            ResponseType::PipelineEventResult(r) => r.event.as_ref()?.message.as_deref(),
            other => panic!("{other:?}"),
        })
        .filter_map(|message| message.strip_prefix("Plan: "))
        .map(|plan| {
            let plan: serde_json::Value = serde_json::from_str(plan).expect("JSON");
            let name = plan["name"].as_str().expect("a name");
            let last = name.rsplit('.').next().expect("a part").to_owned();
            (last, plan)
        })
        .collect()
}

/// The four fields of a member, each of which must be there.
fn fields(plan: &serde_json::Value) -> serde_json::Value {
    let field = |name: &str| plan.get(name).expect(name).clone();
    let flow = field("auto_cdc_flow");
    assert_eq!(flow.is_object(), field("auto_cdc") == true, "{flow}");
    serde_json::json!([
        field("user_code"),
        field("auto_cdc"),
        field("check_actions"),
        field("connections")
    ])
}

/// The built-ins and `my_udf`, a function a user wrote.
struct WithUserFunction(BuiltinFunctions);

impl FunctionRegistry for WithUserFunction {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        if let [only] = name
            && only.eq_ignore_ascii_case("my_udf")
            && let FunctionLookup::Found(mut entry) = self.0.lookup(&["abs".to_owned()], profile)
        {
            entry.id = FunctionId::Udf {
                name: "my_udf".to_owned(),
                version: 1,
            };
            return FunctionLookup::Found(entry);
        }
        self.0.lookup(name, profile)
    }

    fn version(&self) -> u64 {
        1
    }
}

/// Every member of a dry run says whether it runs user code, whether an Auto CDC flow writes it, which checks it
/// declares and what it uses outside the catalog. No member here has an Auto CDC flow, so `auto_cdc` is false on each.
/// No flow of a client can write a sink yet either: what a sink reports is tested in `krishiv-session`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dry_run_says_what_each_member_runs_and_uses() {
    let run = start_with(|| {
        Session::builder()
            .functions(Arc::new(WithUserFunction(BuiltinFunctions::new())))
            .build()
    })
    .await;
    let dir = tempfile::tempdir().expect("a folder");
    let file = dir.path().join("rows.json");
    std::fs::write(&file, "{\"a\": 1}\n").expect("a file");
    let g = create(&run).await;
    let text = format!(
        "CREATE MATERIALIZED VIEW plain AS SELECT 1 AS a;
         CREATE MATERIALIZED VIEW coded AS SELECT my_udf(1) AS a;
         CREATE MATERIALIZED VIEW checked
           TBLPROPERTIES ('krishiv.check.known.expr' = 'a > 0', 'krishiv.check.known.action' = 'warn')
           AS SELECT 1 AS a;
         CREATE MATERIALIZED VIEW loaded AS SELECT a FROM json.`{0}`;
         CREATE TEMPORARY VIEW whole AS FROM json.`{0}`;
         CREATE MATERIALIZED VIEW through AS SELECT a FROM whole",
        file.display()
    );
    pipeline(&run, sql(&g, &text)).await.expect("sql");
    let plans = dry_run(&run, &g).await;
    let got: BTreeMap<_, _> = plans
        .iter()
        .map(|(name, plan)| (name.as_str(), fields(plan)))
        .collect();
    let expected = BTreeMap::from([
        ("plain", serde_json::json!([false, false, [], []])),
        ("coded", serde_json::json!([true, false, [], []])),
        ("checked", serde_json::json!([false, false, ["warn"], []])),
        ("loaded", serde_json::json!([false, false, [], ["json"]])),
        ("whole", serde_json::json!([false, false, [], ["json"]])),
        ("through", serde_json::json!([false, false, [], ["json"]])),
    ]);
    assert_eq!(got, expected);
}
