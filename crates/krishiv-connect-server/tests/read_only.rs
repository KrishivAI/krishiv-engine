// SPDX-License-Identifier: Apache-2.0
//! ON-E1: a caller that sends `x-krishiv-read-only: true` gets a
//! Spark Connect session that only reads, whatever its role. Every write a Connect client can send
//! (SQL, commands, `Config` set) is refused with `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` and changes
//! nothing; a read passes; the same session id without the header is another session. End to end
//! over a raw tonic client, under the production factory (`role_sessions`) and an admin token.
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
const ADMIN: &str = "admin-token-0123456789abcdefghijklmnopqrstuvw";
const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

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
/// to `<dir>/data`.
async fn start() -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = secret(dir.path(), ADMIN);
    let auth = AuthConfig::from_settings([
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", "dana"),
        ("krishiv.auth.tokens.a.role", "admin"),
    ])
    .expect("auth config");
    let auth = Arc::new(ServerAuth::new(&auth).expect("auth"));
    let data = dir.path().join("data");
    std::fs::create_dir(&data).expect("data dir");
    let data = data.canonicalize().expect("canonical");
    let mut config = Config::new();
    config
        .set("krishiv.io.local.allowedRoots", &data.display().to_string())
        .expect("allowed roots");
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory =
        role_sessions(Session::new().expect("session"), &config, denials).expect("factory");
    let manager = Arc::new(SessionManager::new(factory, SessionLimits::default()));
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

/// How a request asks: `None` sends no read-only header, `Some(v)` sends `v`.
fn request<T>(body: T, read_only: Option<&str>) -> tonic::Request<T> {
    let mut r = tonic::Request::new(body);
    r.metadata_mut().insert(
        "authorization",
        format!("Bearer {ADMIN}").parse().expect("ascii"),
    );
    if let Some(v) = read_only {
        r.metadata_mut()
            .insert("x-krishiv-read-only", v.parse().expect("ascii"));
    }
    r
}

fn path(rpc: &str) -> tonic::codegen::http::uri::PathAndQuery {
    format!("/spark.connect.SparkConnectService/{rpc}")
        .parse()
        .expect("path")
}

/// Every response of an `ExecutePlan` of `plan` in [`SESSION`], or the status it ended with.
async fn execute(
    run: &Running,
    plan: pb::Plan,
    read_only: Option<&str>,
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let body = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "dana".to_owned(),
            ..Default::default()
        }),
        plan: Some(plan),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut s = grpc
        .server_streaming(
            request(body, read_only),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(r) = s.message().await? {
        out.push(r);
    }
    Ok(out)
}

/// A `Config` request of `op` in [`SESSION`].
async fn config(
    run: &Running,
    op: ConfOp,
    read_only: Option<&str>,
) -> Result<pb::ConfigResponse, tonic::Status> {
    let body = pb::ConfigRequest {
        session_id: SESSION.to_owned(),
        operation: Some(pb::config_request::Operation { op_type: Some(op) }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        request(body, read_only),
        path("Config"),
        tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
    )
    .await
    .map(tonic::Response::into_inner)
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
    command(CommandType::SqlCommand(Box::new(pb::SqlCommand {
        input: Some(sql_relation(text)),
        ..Default::default()
    })))
}

/// A query relation of `text` (`ROOT`).
fn sql_root(text: &str) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(sql_relation(text)))),
    }
}

fn command(c: CommandType) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(c),
        }))),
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

/// The rows of a one-column `BIGINT` count answer, from its Arrow batches.
fn rows(responses: &[pb::ExecutePlanResponse]) -> i64 {
    responses
        .iter()
        .filter_map(|r| match &r.response_type {
            Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) => Some(b.row_count),
            _ => None,
        })
        .sum()
}

fn refused(result: Result<Vec<pb::ExecutePlanResponse>, tonic::Status>, what: &str) {
    match result {
        Ok(_) => panic!("{what}: a read-only session ran it"),
        Err(status) => assert_eq!(error_class(&status), REFUSED, "{what}: {status:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_header_is_refused_never_read_as_writable() {
    let run = start().await;
    for bad in ["false", "TRUE", "1", ""] {
        let status = execute(&run, sql_root("SELECT 1"), Some(bad))
            .await
            .expect_err(bad);
        assert_eq!(error_class(&status), REFUSED, "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_passes_in_a_read_only_session() {
    let run = start().await;
    let out = execute(&run, sql_root("SELECT * FROM range(3)"), Some("true"))
        .await
        .expect("read");
    assert_eq!(rows(&out), 3);
    let out = execute(&run, sql_command("SELECT * FROM range(2)"), Some("true"))
        .await
        .expect("read as a sql command");
    assert!(!out.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_sql_write_is_refused_and_changes_nothing() {
    let run = start().await;
    let target = run.data.join("out");
    let statements = [
        "CREATE TABLE t (x INT)".to_owned(),
        "CREATE TEMPORARY VIEW v AS SELECT 1 AS x".to_owned(),
        "SET spark.sql.shuffle.partitions=7".to_owned(),
        "CACHE TABLE c AS SELECT 1".to_owned(),
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1".to_owned(),
        format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT 1",
            target.display()
        ),
    ];
    for text in &statements {
        refused(execute(&run, sql_command(text), Some("true")).await, text);
        // A ROOT `sql` relation is lowered as a query only (the analyzer's Bind), so a statement
        // sent that way never runs, read-only or not; it must still fail, never succeed.
        let root = execute(&run, sql_root(text), Some("true")).await;
        assert!(root.is_err(), "{text} as a ROOT relation ran");
    }
    assert!(!target.exists(), "the path write wrote");
    let status = execute(&run, sql_root("SELECT * FROM v"), Some("true"))
        .await
        .expect_err("the refused view exists");
    assert_ne!(error_class(&status), REFUSED);
    let got = config(
        &run,
        ConfOp::GetAll(pb::config_request::GetAll::default()),
        Some("true"),
    )
    .await
    .expect("a config get reads");
    assert!(
        got.pairs
            .iter()
            .all(|p| !(p.key == "spark.sql.shuffle.partitions" && p.value.as_deref() == Some("7"))),
        "the refused SET changed the setting"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_set_and_unset_are_refused_and_gets_pass() {
    let run = start().await;
    let kv = pb::KeyValue {
        key: "spark.sql.shuffle.partitions".to_owned(),
        value: Some("9".to_owned()),
    };
    for op in [
        ConfOp::Set(pb::config_request::Set {
            pairs: vec![kv.clone()],
            ..Default::default()
        }),
        ConfOp::Unset(pb::config_request::Unset {
            keys: vec![kv.key.clone()],
        }),
    ] {
        let status = config(&run, op, Some("true"))
            .await
            .expect_err("a read-only session changed its config");
        assert_eq!(error_class(&status), REFUSED);
    }
    let got = config(
        &run,
        ConfOp::GetAll(pb::config_request::GetAll::default()),
        Some("true"),
    )
    .await
    .expect("get all");
    assert!(got.pairs.iter().all(|p| p.value.as_deref() != Some("9")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_and_register_commands_are_refused() {
    let run = start().await;
    let target = run.data.join("w");
    let write = CommandType::WriteOperation(Box::new(pb::WriteOperation {
        input: Some(sql_relation("SELECT 1 AS x")),
        source: Some("parquet".to_owned()),
        save_type: Some(pb::write_operation::SaveType::Path(
            target.display().to_string(),
        )),
        ..Default::default()
    }));
    refused(
        execute(&run, command(write), Some("true")).await,
        "write_operation",
    );
    assert!(!target.exists());
    let register = CommandType::RegisterFunction(Box::new(pb::CommonInlineUserDefinedFunction {
        function_name: "f".to_owned(),
        ..Default::default()
    }));
    refused(
        execute(&run, command(register), Some("true")).await,
        "register_function",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_same_session_id_without_the_header_is_another_session() {
    let run = start().await;
    execute(
        &run,
        sql_command("CREATE TEMPORARY VIEW mine AS SELECT 1 AS x"),
        None,
    )
    .await
    .expect("the writable session makes a view");
    let status = execute(&run, sql_root("SELECT * FROM mine"), Some("true"))
        .await
        .expect_err("the read-only session sees the writable one's view");
    assert_ne!(error_class(&status), REFUSED);
    let out = execute(&run, sql_root("SELECT * FROM mine"), None)
        .await
        .expect("the writable session still has it");
    assert_eq!(rows(&out), 1);
}

/// A side effect (a checkpoint, `Operate` on the cache) is refused in a read-only session before the
/// policy is asked, though the admin's own session may run it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_is_refused() {
    let run = start().await;
    let checkpoint = CommandType::CheckpointCommand(Box::new(pb::CheckpointCommand {
        relation: Some(sql_relation("SELECT 1 AS x")),
        local: true,
        eager: true,
        storage_level: None,
    }));
    refused(
        execute(&run, command(checkpoint), Some("true")).await,
        "checkpoint_command",
    );
}

/// `SessionManager::from_base` (the embedded server of `krishiv.start_local()`) gives a caller that asks
/// for it a read-only session over the base session's rights; its id is not the writable owner's.
#[test]
fn the_embedded_manager_builds_a_read_only_session() {
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::auth::{Authenticated, Method, Role};

    let m = SessionManager::from_base(Session::new().expect("session"), SessionLimits::default());
    let caller = Authenticated::new(
        Principal::new("local", PrincipalKind::User),
        Some(Role::Admin),
        Method::Token,
    );
    let read_only = m
        .get_or_create(&caller.clone().with_read_only(true), SESSION, None, "u")
        .expect("read-only session");
    assert!(read_only.session().is_read_only());
    // The id is the read-only session's: the same caller without the header is another owner.
    let e = m.get_or_create(&caller, SESSION, None, "u").unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_NOT_FOUND");
    let writable = m
        .get_or_create(&caller, "2e8f1a4b-0d3c-4f72-9b6e-1c4d5e6f7a81", None, "u")
        .expect("writable session");
    assert!(!writable.session().is_read_only());
}
