// SPDX-License-Identifier: Apache-2.0
//! WR-1: a caller that sends `x-krishiv-no-paths: true` gets a Spark Connect session that reads,
//! writes and runs DDL under its grants, and uses no path and no client code. A path, a setting, a
//! temporary view and any other change of the session are refused with
//! `KRISHIV_SESSION_MODE_NOT_ALLOWED`, naming the mode; a request that also sends
//! `x-krishiv-read-only: true` gets the read-only session. End to end over a raw tonic client,
//! under the production factory (`role_sessions`) and an admin token.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::command::CommandType;
use krishiv_connect::proto::v4_3::config_request::operation::OpType as ConfOp;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::pipeline_command::{
    self as wire, CommandType as PipelineCommandType,
};
use krishiv_connect::proto::v4_3::pipeline_command_result::ResultType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{
    ConnectAuth, ConnectServer, ConnectServerConfig, SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ServerAuth};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const SESSION: &str = "1d7e0f3a-9c2b-4e61-8a5d-0b3c4d5e6f70";
/// The ids of the other two kinds of session of one caller: an id belongs to one owner, and the
/// headers are part of the owner.
const PLAIN: &str = "5a6b7c8d-1e2f-4a3b-9c4d-5e6f7a8b9c0d";
const STRICT: &str = "2b3c4d5e-6f70-4812-9a3b-4c5d6e7f8091";

/// The session id of a request that sends `headers`.
fn session_of(headers: &[(&str, &str)]) -> &'static str {
    match headers.len() {
        0 => PLAIN,
        1 => SESSION,
        _ => STRICT,
    }
}
const ADMIN: &str = "admin-token-0123456789abcdefghijklmnopqrstuvw";
const MODE: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";
const READ_ONLY_REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

struct Running {
    channel: Channel,
    data: std::path::PathBuf,
    _stop: oneshot::Sender<()>,
    _dir: tempfile::TempDir,
}

fn secret(dir: &Path, token: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("a");
    std::fs::write(&path, token).expect("write secret");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    format!("file:{}", path.display())
}

/// A server with one admin token (`dana`), sessions from `role_sessions`, local paths confined
/// to `<dir>/data` and a warehouse of its own.
async fn start() -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    // The warehouse is inside the server's allowed local root, as a server's own is.
    let warehouse = dir.path().join("data").join("warehouse");
    let base = Session::builder()
        .config("spark.sql.warehouse.dir", warehouse.display().to_string())
        .build()
        .expect("session");
    let principal = "dana";
    let a = secret(dir.path(), ADMIN);
    let auth = AuthConfig::from_settings([
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", principal),
        ("krishiv.auth.tokens.a.role", "admin"),
    ])
    .expect("auth config");
    let auth = Arc::new(ServerAuth::new(&auth).expect("auth"));
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).expect("data dir");
    let data = data.canonicalize().expect("canonical");
    let mut config = Config::new();
    config
        .set("krishiv.io.local.allowedRoots", &data.display().to_string())
        .expect("allowed roots");
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory = role_sessions(base, &config, denials).expect("factory");
    let manager = SessionManager::new(factory, SessionLimits::default());
    let manager = Arc::new(manager);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(manager, ConnectServerConfig::default())
        .with_auth(ConnectAuth::new(auth));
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
        data,
        _stop: stop,
        _dir: dir,
    }
}

/// The headers of a request: the no-paths one, the read-only one, or both.
const NO_PATHS: &[(&str, &str)] = &[("x-krishiv-no-paths", "true")];
const BOTH: &[(&str, &str)] = &[
    ("x-krishiv-no-paths", "true"),
    ("x-krishiv-read-only", "true"),
];

fn request<T>(body: T, headers: &[(&str, &str)]) -> tonic::Request<T> {
    let mut r = tonic::Request::new(body);
    r.metadata_mut().insert(
        "authorization",
        format!("Bearer {ADMIN}").parse().expect("ascii"),
    );
    for (name, value) in headers {
        let key = tonic::metadata::MetadataKey::from_bytes(name.as_bytes()).expect("header name");
        r.metadata_mut().insert(key, value.parse().expect("ascii"));
    }
    r
}

fn path(rpc: &str) -> tonic::codegen::http::uri::PathAndQuery {
    format!("/spark.connect.SparkConnectService/{rpc}")
        .parse()
        .expect("path")
}

/// Every response of an `ExecutePlan` of `plan`, or the status it ended with.
async fn execute(
    run: &Running,
    plan: pb::Plan,
    headers: &[(&str, &str)],
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let body = pb::ExecutePlanRequest {
        session_id: session_of(headers).to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "dana".to_owned(),
            ..Default::default()
        }),
        plan: Some(plan),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let response = grpc
        .server_streaming(
            request(body, headers),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?;
    let mut s = response.into_inner();
    let mut out = Vec::new();
    while let Some(r) = s.message().await? {
        out.push(r);
    }
    Ok(out)
}

/// A `Config` request of `op`, with the response's headers.
async fn config(
    run: &Running,
    op: ConfOp,
    headers: &[(&str, &str)],
) -> Result<tonic::Response<pb::ConfigResponse>, tonic::Status> {
    let body = pb::ConfigRequest {
        session_id: session_of(headers).to_owned(),
        operation: Some(pb::config_request::Operation { op_type: Some(op) }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        request(body, headers),
        path("Config"),
        tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
    )
    .await
}

fn sql_relation(text: &str) -> pb::Relation {
    pb::Relation {
        common: None,
        rel_type: Some(RelType::Sql(pb::Sql {
            query: text.to_owned(),
            ..Default::default()
        })),
    }
}

/// `spark.sql(text)` as PySpark sends it: a `sql_command`.
fn sql_command(text: &str) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(CommandType::SqlCommand(Box::new(pb::SqlCommand {
                input: Some(sql_relation(text)),
                ..Default::default()
            }))),
        }))),
    }
}

/// A query relation of `text` (`ROOT`).
fn sql_root(text: &str) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(sql_relation(text)))),
    }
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

fn error_class(status: &tonic::Status) -> String {
    let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
    ErrorInfo::decode(rpc.details[0].value.as_slice())
        .expect("ErrorInfo")
        .metadata
        .get("errorClass")
        .cloned()
        .unwrap_or_default()
}

/// The rows of the Arrow batches of a result.
fn rows(responses: &[pb::ExecutePlanResponse]) -> i64 {
    responses
        .iter()
        .filter_map(|r| match &r.response_type {
            Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) => Some(b.row_count),
            _ => None,
        })
        .sum()
}

/// The error class `plan` ends with under `headers`; panics when it ran.
async fn refusal(
    run: &Running,
    plan: pb::Plan,
    headers: &[(&str, &str)],
    what: &str,
) -> tonic::Status {
    match execute(run, plan, headers).await {
        Ok(_) => panic!("{what}: ran"),
        Err(status) => status,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_no_paths_session_reads_and_writes_under_its_grants() {
    let run = start().await;
    for sql in [
        "CREATE TABLE t (a INT) USING parquet",
        "INSERT INTO t VALUES (1), (2), (3)",
        "CREATE TABLE u USING parquet AS SELECT a FROM t WHERE a > 1",
    ] {
        execute(&run, sql_command(sql), NO_PATHS)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    // The CTAS wrote exactly the rows 2 and 3 (one each, not 2 twice), before the truncation
    // empties the table.
    for (value, want) in [(2, 1), (3, 1)] {
        let sql = format!("SELECT * FROM u WHERE a = {value}");
        assert_eq!(
            rows(&execute(&run, sql_root(&sql), NO_PATHS).await.expect("u")),
            want,
            "{sql}"
        );
    }
    assert_eq!(
        rows(
            &execute(&run, sql_root("SELECT * FROM u"), NO_PATHS)
                .await
                .expect("u")
        ),
        2
    );
    execute(&run, sql_command("TRUNCATE TABLE u"), NO_PATHS)
        .await
        .expect("truncate");
    assert_eq!(
        rows(
            &execute(&run, sql_root("SELECT * FROM t"), NO_PATHS)
                .await
                .expect("t")
        ),
        3
    );
    assert_eq!(
        rows(
            &execute(&run, sql_root("SELECT * FROM u"), NO_PATHS)
                .await
                .expect("u")
        ),
        0
    );
    // The same caller without the header is another session, writable too.
    execute(&run, sql_command("DROP TABLE u"), &[])
        .await
        .expect("drop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_and_a_change_of_the_session_are_refused_naming_the_mode() {
    let run = start().await;
    let data = run.data.display().to_string();
    for sql in [
        format!("SELECT * FROM parquet.`{data}/x`"),
        format!("CREATE TABLE p (a INT) USING parquet LOCATION '{data}/p'"),
        format!("INSERT OVERWRITE DIRECTORY '{data}/out' USING parquet SELECT 1 AS a"),
        "SET spark.sql.shuffle.partitions = 7".to_owned(),
        "CREATE TEMPORARY VIEW v AS SELECT 1 AS a".to_owned(),
        "ADD JAR '/tmp/a.jar'".to_owned(),
    ] {
        let status = refusal(&run, sql_command(&sql), NO_PATHS, &sql).await;
        assert_eq!(error_class(&status), MODE, "{sql}: {status:?}");
        assert!(
            status.message().contains("no-paths"),
            "{sql}: {}",
            status.message()
        );
        assert!(
            !status.message().contains("MCP server"),
            "{sql}: {}",
            status.message()
        );
    }
    assert!(!run.data.join("out").exists());
    // `Config` set: a change of the session.
    let set = ConfOp::Set(pb::config_request::Set {
        pairs: vec![pb::KeyValue {
            key: "spark.sql.shuffle.partitions".to_owned(),
            value: Some("9".to_owned()),
        }],
        silent: None,
    });
    let status = config(&run, set, NO_PATHS).await.expect_err("set");
    assert_eq!(error_class(&status), MODE, "{status:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_header_is_confirmed_and_read_strictly() {
    let run = start().await;
    let get = || {
        ConfOp::Get(pb::config_request::Get {
            keys: vec!["spark.sql.shuffle.partitions".to_owned()],
        })
    };
    let confirmed = |r: &tonic::Response<pb::ConfigResponse>| {
        r.metadata()
            .get("x-krishiv-no-paths")
            .map(|v| v.to_str().expect("ascii").to_owned())
    };
    let r = config(&run, get(), NO_PATHS).await.expect("get");
    assert_eq!(confirmed(&r).as_deref(), Some("applied"));
    let r = config(&run, get(), &[]).await.expect("get");
    assert_eq!(confirmed(&r), None);
    for bad in ["false", "TRUE", "1", ""] {
        let status = config(&run, get(), &[("x-krishiv-no-paths", bad)])
            .await
            .expect_err(bad);
        assert_eq!(error_class(&status), MODE, "{bad}: {status:?}");
        assert!(
            status.message().contains("x-krishiv-no-paths"),
            "{bad}: {}",
            status.message()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_wins_when_both_headers_are_sent() {
    let run = start().await;
    let status = refusal(
        &run,
        sql_command("CREATE TABLE both (a INT) USING parquet"),
        BOTH,
        "write",
    )
    .await;
    assert_eq!(error_class(&status), READ_ONLY_REFUSED, "{status:?}");
    // The two modes are two sessions of one caller: the id belongs to the first that asked.
    assert_eq!(
        rows(
            &execute(&run, sql_root("SELECT 1"), BOTH)
                .await
                .expect("read")
        ),
        1
    );
}

/// `StartRun` passes a no-paths session's mode check and is refused in a read-only one. A dry run
/// with a storage still needs write access to that folder, which the session's policy refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_run_is_allowed_by_the_mode_in_a_no_paths_session() {
    let run = start().await;
    for (headers, class) in [
        (NO_PATHS, "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED"),
        (BOTH, READ_ONLY_REFUSED),
    ] {
        let graph = execute(
            &run,
            pipeline(PipelineCommandType::CreateDataflowGraph(Default::default())),
            headers,
        )
        .await;
        // A read-only session cannot define a graph either: name one that does not exist.
        let graph = graph.ok().and_then(|answers| {
            answers.into_iter().find_map(|a| match a.response_type {
                Some(ResponseType::PipelineCommandResult(r)) => match r.result_type {
                    Some(ResultType::CreateDataflowGraphResult(g)) => g.dataflow_graph_id,
                    _ => None,
                },
                _ => None,
            })
        });
        let graph = graph.unwrap_or_else(|| "none".to_owned());
        // A read-only session is refused here too; only the no-paths one needs the dataset.
        let define =
            PipelineCommandType::DefineSqlGraphElements(Box::new(wire::DefineSqlGraphElements {
                dataflow_graph_id: Some(graph.clone()),
                sql_file_path: Some("f.sql".to_owned()),
                sql_text: Some("CREATE MATERIALIZED VIEW m AS SELECT 1 AS a".to_owned()),
            }));
        drop(execute(&run, pipeline(define), headers).await);
        let start_run = PipelineCommandType::StartRun(Box::new(wire::StartRun {
            dataflow_graph_id: Some(graph),
            dry: Some(true),
            storage: Some(format!("file://{}", run.data.join("state").display())),
            ..Default::default()
        }));
        let status = refusal(&run, pipeline(start_run), headers, "StartRun").await;
        assert_eq!(error_class(&status), class, "{headers:?}: {status:?}");
    }
}

fn pipeline(command_type: PipelineCommandType) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(CommandType::PipelineCommand(Box::new(
                pb::PipelineCommand {
                    command_type: Some(command_type),
                },
            ))),
        }))),
    }
}
