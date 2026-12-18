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
/// The writable session of the tests that compare both (its own id: an id belongs to one owner).
const WRITABLE: &str = "5a6b7c8d-1e2f-4a3b-9c4d-5e6f7a8b9c0d";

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
    start_as("dana", None).await
}

/// [`start`] with the admin token's principal `principal` and the persisted-function catalog
/// `store`, if any. The audit tests take a principal no other test uses, so the records they read
/// are their own whatever runs beside them in the process.
async fn start_as(
    principal: &str,
    store: Option<Arc<dyn krishiv_connect_server::FunctionStore>>,
) -> Running {
    start_on(principal, store, Session::new().expect("session")).await
}

/// [`start_as`] with sessions made from `base` (its settings are every session's starting ones).
async fn start_on(
    principal: &str,
    store: Option<Arc<dyn krishiv_connect_server::FunctionStore>>,
    base: Session,
) -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = secret(dir.path(), ADMIN);
    let auth = AuthConfig::from_settings([
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", principal),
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
    let factory = role_sessions(base, &config, denials).expect("factory");
    let mut manager = SessionManager::new(factory, SessionLimits::default());
    if let Some(store) = store {
        manager = manager.with_function_store(store);
    }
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
    execute_in(run, SESSION, plan, read_only).await
}

/// [`execute`] in session `session`.
async fn execute_in(
    run: &Running,
    session: &str,
    plan: pb::Plan,
    read_only: Option<&str>,
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let body = pb::ExecutePlanRequest {
        session_id: session.to_owned(),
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
        assert!(
            status.message().contains(
                "is of class unknown: the x-krishiv-read-only header must be exactly true."
            ),
            "{bad}: {}",
            status.message()
        );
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
    // A query as a command is answered with its relation, to be run by the client's next request.
    let answered: Vec<_> = out
        .iter()
        .filter_map(|r| match &r.response_type {
            Some(pb::execute_plan_response::ResponseType::SqlCommandResult(c)) => {
                c.relation.clone()
            }
            _ => None,
        })
        .collect();
    assert_eq!(answered, [sql_relation("SELECT * FROM range(2)")]);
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
        // A ROOT `sql` relation runs a command as `session.sql` does (Spark 4.2.0), so a
        // read-only session refuses it the same way.
        refused(
            execute_in(&run, SESSION, sql_root(text), Some("true")).await,
            text,
        );
    }
    assert!(!target.exists(), "the path write wrote");
    let status = execute(&run, sql_root("SELECT * FROM v"), Some("true"))
        .await
        .expect_err("the refused view exists");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
    let got = config(
        &run,
        ConfOp::Get(pb::config_request::Get {
            keys: vec!["spark.sql.shuffle.partitions".to_owned()],
        }),
        Some("true"),
    )
    .await
    .expect("a config get reads");
    // No seed in this fixture: the refused SET leaves Spark's default.
    assert_eq!(
        got.pairs,
        [pb::KeyValue {
            key: "spark.sql.shuffle.partitions".to_owned(),
            value: Some("200".to_owned()),
        }],
        "the refused SET changed the setting"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_set_and_unset_are_refused_and_gets_pass() {
    // A non-default starting value, so an applied `Set` shows. An applied `Unset` cannot show in a
    // read-only session: `unset` restores the value the session was built with, and nothing can
    // move the setting away from it first (every change is refused). The `Unset` half checks the
    // refusal class and that the value stays the seeded one.
    let base = Session::builder()
        .config("spark.sql.shuffle.partitions", "3")
        .build()
        .expect("session");
    let run = start_on("dana", None, base).await;
    let kv = pb::KeyValue {
        key: "spark.sql.shuffle.partitions".to_owned(),
        value: Some("9".to_owned()),
    };
    let current = async || {
        config(
            &run,
            ConfOp::Get(pb::config_request::Get {
                keys: vec![kv.key.clone()],
            }),
            Some("true"),
        )
        .await
        .expect("a config get reads")
        .pairs
    };
    let seeded = vec![pb::KeyValue {
        key: kv.key.clone(),
        value: Some("3".to_owned()),
    }];
    assert_eq!(current().await, seeded);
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
        assert_eq!(
            current().await,
            seeded,
            "a refused change changed the setting"
        );
    }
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
        .expect_err("the read-only caller reached the writable session");
    // The id is held by the writable owner, so the read-only one gets the answer of an unknown id.
    assert_eq!(error_class(&status), "INVALID_HANDLE.SESSION_NOT_FOUND");
    let out = execute(&run, sql_root("SELECT * FROM mine"), None)
        .await
        .expect("the writable session still has it");
    assert_eq!(rows(&out), 1);
}

/// The session `CloneSession` makes of a read-only session only reads, and it is the read-only
/// caller's: the writable caller cannot reach it by its id (review of f6f3f692e, nit 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clone_of_a_read_only_session_only_reads() {
    const CLONE: &str = "7f8e9d0c-2b3a-4c5d-8e6f-1a2b3c4d5e6f";
    let run = start().await;
    let out = execute(&run, sql_root("SELECT 1 AS x"), Some("true"))
        .await
        .expect("the read-only session reads");
    assert_eq!(rows(&out), 1);
    let body = pb::CloneSessionRequest {
        session_id: SESSION.to_owned(),
        new_session_id: Some(CLONE.to_owned()),
        user_context: Some(pb::UserContext {
            user_id: "dana".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let cloned = grpc
        .unary(
            request(body, Some("true")),
            path("CloneSession"),
            tonic_prost::ProstCodec::<pb::CloneSessionRequest, pb::CloneSessionResponse>::default(),
        )
        .await
        .expect("the read-only caller clones its session")
        .into_inner();
    assert_eq!(cloned.new_session_id, CLONE);
    let out = execute_in(&run, CLONE, sql_root("SELECT 1 AS x"), Some("true"))
        .await
        .expect("the clone reads");
    assert_eq!(rows(&out), 1);
    refused(
        execute_in(
            &run,
            CLONE,
            sql_command("CREATE TEMPORARY VIEW mine AS SELECT 1 AS x"),
            Some("true"),
        )
        .await,
        "a write in the clone",
    );
    let status = execute_in(&run, CLONE, sql_root("SELECT 1 AS x"), None)
        .await
        .expect_err("the writable caller reached the read-only clone");
    assert_eq!(error_class(&status), "INVALID_HANDLE.SESSION_NOT_FOUND");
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

fn root(rel: RelType) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(pb::Relation {
            common: None,
            rel_type: Some(rel),
        }))),
    }
}

fn catalog(c: pb::catalog::CatType) -> pb::Plan {
    root(RelType::Catalog(pb::Catalog { cat_type: Some(c) }))
}

/// The rows of `SELECT count(*) FROM <from>` in the writable session.
async fn count(run: &Running, from: &str) -> i64 {
    let out = execute_in(
        run,
        WRITABLE,
        sql_root(&format!("SELECT * FROM {from}")),
        None,
    )
    .await
    .expect("the writable session reads it");
    rows(&out)
}

/// A read by path is refused in a read-only session (the ON-E1 row's "a path read"), though the same
/// caller's writable session reads the files: the read-only rule refuses it, not the caller's rights.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_read_is_refused() {
    let run = start().await;
    let dir = run.data.join("p");
    execute_in(
        &run,
        WRITABLE,
        sql_command(&format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT 1 AS x",
            dir.display()
        )),
        None,
    )
    .await
    .expect("the writable session writes the files");
    let by_sql = format!("parquet.`{}`", dir.display());
    assert_eq!(count(&run, &by_sql).await, 1);
    let by_sql_answer = execute(
        &run,
        sql_root(&format!("SELECT * FROM {by_sql}")),
        Some("true"),
    )
    .await;
    let message = by_sql_answer
        .as_ref()
        .err()
        .map(|s| s.message().to_owned())
        .unwrap_or_default();
    refused(by_sql_answer, "a SQL read by path");
    assert!(
        message.contains("is of class READ, but it reads by path."),
        "{message}"
    );
    let by_reader = root(RelType::Read(pb::Read {
        is_streaming: false,
        read_type: Some(pb::read::ReadType::DataSource(pb::read::DataSource {
            format: Some("parquet".to_owned()),
            paths: vec![dir.display().to_string()],
            ..Default::default()
        })),
    }));
    refused(
        execute(&run, by_reader, Some("true")).await,
        "spark.read.parquet(path)",
    );
}

/// `spark.catalog.dropGlobalTempView` reaches the session's checks through the catalog API, not
/// `Session::sql`: refused with the read-only class (not 42501), and the view is still there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_global_temp_view_is_refused_and_the_view_stays() {
    let run = start().await;
    execute_in(
        &run,
        WRITABLE,
        sql_command("CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS x"),
        None,
    )
    .await
    .expect("the writable session makes a global view");
    refused(
        execute(
            &run,
            catalog(pb::catalog::CatType::DropGlobalTempView(
                pb::DropGlobalTempView {
                    view_name: "g".to_owned(),
                },
            )),
            Some("true"),
        )
        .await,
        "dropGlobalTempView",
    );
    assert_eq!(count(&run, "global_temp.g").await, 1);
}

/// Each catalog call that changes state is refused (the layers differ: `ran.rs`/`authorize_statement`
/// for the statements they stand for, `enforce` for the cache calls) and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_calls_that_change_state_are_refused() {
    let run = start().await;
    let calls = [
        (
            "createTable",
            pb::catalog::CatType::CreateTable(pb::CreateTable {
                table_name: "made".to_owned(),
                source: Some("parquet".to_owned()),
                schema: Some(pb::DataType {
                    kind: Some(pb::data_type::Kind::Struct(pb::data_type::Struct {
                        fields: vec![pb::data_type::StructField {
                            name: "x".to_owned(),
                            data_type: Some(pb::DataType {
                                kind: Some(pb::data_type::Kind::Integer(
                                    pb::data_type::Integer::default(),
                                )),
                            }),
                            nullable: true,
                            metadata: None,
                        }],
                        type_variation_reference: 0,
                    })),
                }),
                ..Default::default()
            }),
        ),
        (
            "cacheTable",
            pb::catalog::CatType::CacheTable(pb::CacheTable {
                table_name: "range10".to_owned(),
                storage_level: None,
            }),
        ),
        (
            "refreshByPath",
            pb::catalog::CatType::RefreshByPath(pb::RefreshByPath {
                path: run.data.display().to_string(),
            }),
        ),
    ];
    for (what, call) in calls {
        refused(execute(&run, catalog(call), Some("true")).await, what);
    }
    let status = execute_in(&run, WRITABLE, sql_root("SELECT * FROM made"), None)
        .await
        .expect_err("the refused createTable made a table");
    assert_eq!(
        error_class(&status),
        "TABLE_OR_VIEW_NOT_FOUND",
        "{status:?}"
    );
}

/// The session's own position is the one thing it may change, by SQL (as a command and as a relation)
/// and by the catalog calls; a schema that does not exist answers as ever, and `SET` stays refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_current_catalog_and_schema_can_be_changed() {
    let run = start().await;
    execute_in(&run, WRITABLE, sql_command("CREATE DATABASE sales"), None)
        .await
        .expect("the writable session makes the schema");
    let database = |db: &str| {
        catalog(pb::catalog::CatType::SetCurrentDatabase(
            pb::SetCurrentDatabase {
                db_name: db.to_owned(),
            },
        ))
    };
    let to_catalog = |name: &str| {
        catalog(pb::catalog::CatType::SetCurrentCatalog(
            pb::SetCurrentCatalog {
                catalog_name: name.to_owned(),
            },
        ))
    };
    // A read that fails unless the session is where it should be.
    let there = async |what: &str, position: &str| {
        let check = format!(
            "SELECT assert_true(concat(current_catalog(), '.', current_schema()) = '{position}')"
        );
        execute(&run, sql_root(&check), Some("true"))
            .await
            .unwrap_or_else(|e| panic!("{what}: not at {position}: {e:?}"));
    };
    for (what, plan) in [
        ("USE, a command", sql_command("USE sales")),
        ("USE, a relation", sql_root("USE SCHEMA sales")),
        ("USE catalog.schema", sql_command("USE spark_catalog.sales")),
        ("setCurrentDatabase", database("sales")),
    ] {
        execute(&run, plan, Some("true"))
            .await
            .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        there(what, "spark_catalog.sales").await;
        execute(&run, sql_command("USE default"), Some("true"))
            .await
            .expect("back");
        there(what, "spark_catalog.default").await;
    }
    execute(&run, to_catalog("spark_catalog"), Some("true"))
        .await
        .expect("setCurrentCatalog");
    for (what, plan, class) in [
        ("a missing schema", database("gone"), "SCHEMA_NOT_FOUND"),
        ("a missing catalog", to_catalog("gone"), "CATALOG_NOT_FOUND"),
    ] {
        let status = execute(&run, plan, Some("true")).await.expect_err(what);
        assert_eq!(error_class(&status), class, "{what}: {status:?}");
    }
    let set = execute(&run, sql_command("SET a.b=1"), Some("true")).await;
    let message = set
        .as_ref()
        .err()
        .map(|s| s.message().to_owned())
        .unwrap_or_default();
    refused(set, "SET");
    assert!(
        message.contains("A read-only session runs read statements only"),
        "{message}"
    );
}

/// `df.createOrReplaceTempView` (the `CreateDataframeView` command) is refused by the frame's
/// `temp_view`, and the view is not made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dataframe_view_is_refused() {
    let run = start().await;
    let view = CommandType::CreateDataframeView(Box::new(pb::CreateDataFrameViewCommand {
        input: Some(sql_relation("SELECT 1 AS x")),
        name: "dv".to_owned(),
        is_global: false,
        replace: true,
    }));
    refused(
        execute(&run, command(view), Some("true")).await,
        "createOrReplaceTempView",
    );
    let status = execute(&run, sql_root("SELECT * FROM dv"), Some("true"))
        .await
        .expect_err("the refused view exists");
    assert_eq!(
        error_class(&status),
        "TABLE_OR_VIEW_NOT_FOUND",
        "{status:?}"
    );
}

/// A plan with an inline Python UDF is client code (`enforce`), refused before a worker starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_with_an_inline_python_udf_is_refused() {
    let run = start().await;
    let udf = pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::CommonInlineUserDefinedFunction(
            pb::CommonInlineUserDefinedFunction {
                function_name: "f".to_owned(),
                deterministic: true,
                arguments: Vec::new(),
                is_distinct: false,
                function: Some(
                    pb::common_inline_user_defined_function::Function::PythonUdf(pb::PythonUdf {
                        output_type: Some(pb::DataType {
                            kind: Some(pb::data_type::Kind::Integer(
                                pb::data_type::Integer::default(),
                            )),
                        }),
                        eval_type: 100,
                        command: vec![0],
                        python_ver: "3.12".to_owned(),
                        additional_includes: Vec::new(),
                    }),
                ),
            },
        )),
    };
    let plan = root(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(sql_relation("SELECT 1 AS x"))),
        expressions: vec![udf],
    })));
    refused(
        execute(&run, plan, Some("true")).await,
        "an inline Python UDF",
    );
}

/// `AnalyzePlan(persist)` is a side effect on the session's cache: refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analyze_persist_is_refused() {
    let run = start().await;
    let body = pb::AnalyzePlanRequest {
        session_id: SESSION.to_owned(),
        analyze: Some(pb::analyze_plan_request::Analyze::Persist(Box::new(
            pb::analyze_plan_request::Persist {
                relation: Some(sql_relation("SELECT 1 AS x")),
                storage_level: None,
            },
        ))),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let status = grpc
        .unary(
            request(body, Some("true")),
            path("AnalyzePlan"),
            tonic_prost::ProstCodec::<pb::AnalyzePlanRequest, pb::AnalyzePlanResponse>::default(),
        )
        .await
        .expect_err("persist in a read-only session");
    assert_eq!(error_class(&status), REFUSED, "{status:?}");
}

/// `AddArtifacts` stages client code: refused before anything is staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn add_artifacts_is_refused() {
    let run = start().await;
    let body = pb::AddArtifactsRequest {
        session_id: SESSION.to_owned(),
        payload: Some(pb::add_artifacts_request::Payload::Batch(
            pb::add_artifacts_request::Batch {
                artifacts: vec![pb::add_artifacts_request::SingleChunkArtifact {
                    name: "pyfiles/a.py".to_owned(),
                    data: Some(pb::add_artifacts_request::ArtifactChunk {
                        data: b"x = 1\n".to_vec(),
                        crc: 0,
                    }),
                }],
            },
        )),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let status = grpc
        .client_streaming(
            request(futures::stream::iter([body]), Some("true")),
            path("AddArtifacts"),
            tonic_prost::ProstCodec::<pb::AddArtifactsRequest, pb::AddArtifactsResponse>::default(),
        )
        .await
        .expect_err("an artifact in a read-only session");
    assert_eq!(error_class(&status), REFUSED, "{status:?}");
}

/// The `x-krishiv-read-only` value in `metadata`, if any.
fn confirmation(metadata: &tonic::metadata::MetadataMap) -> Option<String> {
    metadata
        .get("x-krishiv-read-only")
        .map(|v| v.to_str().expect("ascii").to_owned())
}

/// The session a request asking `read_only` uses: [`WRITABLE`] without the header (an id
/// belongs to one owner).
fn session_for(read_only: Option<&str>) -> &'static str {
    if read_only.is_some() {
        SESSION
    } else {
        WRITABLE
    }
}

/// The confirmation of an `ExecutePlan` of `plan`: the stream's headers, or the refusal's.
async fn execute_confirmation(
    run: &Running,
    plan: pb::Plan,
    read_only: Option<&str>,
) -> Option<String> {
    let body = pb::ExecutePlanRequest {
        session_id: session_for(read_only).to_owned(),
        plan: Some(plan),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let answer = grpc
        .server_streaming(
            request(body, read_only),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await;
    match answer {
        Ok(response) => {
            // The confirmation is in the initial metadata; a refusal that comes later in the
            // stream is built from the trailers, which do not repeat it.
            let seen = confirmation(response.metadata());
            let mut s = response.into_inner();
            while s.message().await.is_ok_and(|m| m.is_some()) {}
            seen
        }
        Err(status) => confirmation(status.metadata()),
    }
}

/// The confirmation of a unary `Config` get, or of its refusal.
async fn config_confirmation(run: &Running, op: ConfOp, read_only: Option<&str>) -> Option<String> {
    let body = pb::ConfigRequest {
        session_id: session_for(read_only).to_owned(),
        operation: Some(pb::config_request::Operation { op_type: Some(op) }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    match grpc
        .unary(
            request(body, read_only),
            path("Config"),
            tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
        )
        .await
    {
        Ok(response) => confirmation(response.metadata()),
        Err(status) => confirmation(status.metadata()),
    }
}

fn get_keys() -> ConfOp {
    ConfOp::Get(pb::config_request::Get {
        keys: vec!["spark.sql.ansi.enabled".to_owned()],
    })
}

fn set_key() -> ConfOp {
    ConfOp::Set(pb::config_request::Set {
        pairs: vec![pb::KeyValue {
            key: "spark.sql.ansi.enabled".to_owned(),
            value: Some("false".to_owned()),
        }],
        ..Default::default()
    })
}

/// Every response to a request whose header was applied confirms it (`applied`): a stream, a
/// unary reply and a refusal; a request without the header, or with one that is refused, gets
/// no confirmation, so a client that needs read-only can refuse an engine that ignored it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_response_confirms_the_header_was_applied() {
    let run = start().await;
    let applied = Some("applied".to_owned());
    assert_eq!(
        execute_confirmation(&run, sql_root("SELECT 1"), Some("true")).await,
        applied
    );
    assert_eq!(
        execute_confirmation(&run, sql_command("CREATE TABLE t (a INT)"), Some("true")).await,
        applied,
        "a refused write is confirmed too"
    );
    assert_eq!(
        config_confirmation(&run, get_keys(), Some("true")).await,
        applied
    );
    assert_eq!(
        config_confirmation(&run, set_key(), Some("true")).await,
        applied
    );
    assert_eq!(
        execute_confirmation(&run, sql_root("SELECT 1"), None).await,
        None
    );
    assert_eq!(config_confirmation(&run, get_keys(), None).await, None);
    assert_eq!(
        execute_confirmation(&run, sql_root("SELECT 1"), Some("TRUE")).await,
        None,
        "an unreadable header is refused unconfirmed"
    );
}

/// `spark.catalog.dropTempView` / `dropGlobalTempView` in a read-only session are refused, never
/// answered `false` as if the view were missing (CodeRabbit review of #1162).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalog_drop_of_a_view_is_refused() {
    use krishiv_connect::proto::v4_3::catalog::CatType;

    let run = start().await;
    for (what, kind) in [
        (
            "dropTempView",
            CatType::DropTempView(pb::DropTempView {
                view_name: "v".to_owned(),
            }),
        ),
        (
            "dropGlobalTempView",
            CatType::DropGlobalTempView(pb::DropGlobalTempView {
                view_name: "v".to_owned(),
            }),
        ),
    ] {
        refused(execute(&run, catalog(kind), Some("true")).await, what);
    }
}

/// The `krishiv::audit` records written in this test process, as `field=value` lines. The
/// subscriber is global to the process (under `cargo test` the other tests' refusals land here
/// too), so [`audit_records`] keeps only one principal's. The first `set_global_default` of the
/// process wins: a test in this binary that installs another global subscriber first would leave
/// these tests seeing no record (the "no record" assertions would then pass vacuously).
static AUDIT: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

struct AuditCapture;

struct AuditFields(String);

impl tracing::field::Visit for AuditFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value} ", field.name());
    }
}

impl tracing::Subscriber for AuditCapture {
    fn enabled(&self, m: &tracing::Metadata<'_>) -> bool {
        m.target() == "krishiv::audit"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "krishiv::audit" {
            let mut f = AuditFields(String::new());
            event.record(&mut f);
            AUDIT.lock().expect("records").push(f.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The audit records of `principal` written since the last call; those of other principals are
/// left in place.
fn audit_records(principal: &str) -> Vec<String> {
    let own = format!("principal={principal} ");
    let mut all = AUDIT.lock().expect("records");
    let (mine, others) = std::mem::take(&mut *all)
        .into_iter()
        .partition(|r: &String| r.contains(&own));
    *all = others;
    mine
}

/// The principal of [`each_connect_read_only_refusal_leaves_one_audit_record`]; no other test uses it.
const AUDITED: &str = "erin";

/// The principal of [`a_read_only_session_loads_no_persisted_functions_and_audits_no_probe`].
const LOADER: &str = "frank";

/// Asserts `records` is one read-only refusal of `class` (provider `read_only`).
fn one_read_only_record(records: &[String], class: &str, what: &str) {
    assert_eq!(records.len(), 1, "{what}: {records:?}");
    let r = &records[0];
    assert!(
        r.contains(&format!("statement_class={class} ")),
        "{what}: {r}"
    );
    assert!(
        r.contains(&format!("error_class={REFUSED} ")),
        "{what}: {r}"
    );
    assert!(r.contains("provider=read_only "), "{what}: {r}");
}

/// Each refusal Connect makes for a read-only session leaves exactly one `krishiv::audit` record
/// (provider `read_only`): a write command, a side effect, client code, a `Config` set and a catalog
/// drop. A read leaves none (Fable review of 5024b9d68, finding 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_connect_read_only_refusal_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(AuditCapture);
    let run = start_as(AUDITED, None).await;
    execute(&run, sql_command("SELECT 1"), Some("true"))
        .await
        .expect("a read");
    assert_eq!(audit_records(AUDITED), Vec::<String>::new(), "a read");

    refused(
        execute(&run, sql_command("CREATE TABLE t (x INT)"), Some("true")).await,
        "CREATE TABLE",
    );
    one_read_only_record(&audit_records(AUDITED), "DDL", "CREATE TABLE");

    let cache = pb::catalog::CatType::CacheTable(pb::CacheTable {
        table_name: "t".to_owned(),
        storage_level: None,
    });
    refused(
        execute(&run, catalog(cache), Some("true")).await,
        "cacheTable",
    );
    one_read_only_record(&audit_records(AUDITED), "SESSION", "cacheTable");

    let register = CommandType::RegisterFunction(Box::new(pb::CommonInlineUserDefinedFunction {
        function_name: "f".to_owned(),
        ..Default::default()
    }));
    refused(
        execute(&run, command(register), Some("true")).await,
        "register_function",
    );
    one_read_only_record(&audit_records(AUDITED), "SESSION", "register_function");

    let status = config(&run, set_key(), Some("true"))
        .await
        .expect_err("a config set");
    assert_eq!(error_class(&status), REFUSED);
    one_read_only_record(&audit_records(AUDITED), "SESSION", "Config set");

    let drop = pb::catalog::CatType::DropTempView(pb::DropTempView {
        view_name: "v".to_owned(),
    });
    refused(
        execute(&run, catalog(drop), Some("true")).await,
        "dropTempView",
    );
    one_read_only_record(&audit_records(AUDITED), "DDL", "dropTempView");
}

/// A persisted-function catalog that lists nothing and counts its listings.
#[derive(Debug, Default)]
struct CountingStore {
    lists: std::sync::atomic::AtomicUsize,
}

impl krishiv_connect_server::FunctionStore for CountingStore {
    fn list(
        &self,
        _: Option<&str>,
    ) -> Result<Vec<krishiv_connect::translate::PythonUdf>, krishiv_common::error::KrishivError>
    {
        self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Vec::new())
    }
    fn put(
        &self,
        _: Option<&str>,
        _: &str,
        _: &krishiv_connect::translate::PythonUdf,
        _: bool,
    ) -> Result<krishiv_connect_server::StoreChange, krishiv_common::error::KrishivError> {
        Ok(krishiv_connect_server::StoreChange::Done)
    }
    fn owner(
        &self,
        _: Option<&str>,
        _: &str,
    ) -> Result<Option<String>, krishiv_common::error::KrishivError> {
        Ok(None)
    }
    fn remove(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
        _: bool,
    ) -> Result<krishiv_connect_server::StoreChange, krishiv_common::error::KrishivError> {
        Ok(krishiv_connect_server::StoreChange::Done)
    }
}

/// On a server with a persisted-function catalog, a read-only session's first request loads no
/// function and asks no client-code check, so a read writes no audit refusal (Fable review of
/// 5024b9d68, finding 1). A writable session of the same caller still loads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_session_loads_no_persisted_functions_and_audits_no_probe() {
    let _ = tracing::subscriber::set_global_default(AuditCapture);
    let store = Arc::new(CountingStore::default());
    let run = start_as(LOADER, Some(Arc::<CountingStore>::clone(&store))).await;
    // The first request is an `AnalyzePlan` (its own entry to the load), then an `ExecutePlan`.
    let body = pb::AnalyzePlanRequest {
        session_id: SESSION.to_owned(),
        analyze: Some(pb::analyze_plan_request::Analyze::Schema(Box::new(
            pb::analyze_plan_request::Schema {
                plan: Some(sql_root("SELECT 1")),
            },
        ))),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        request(body, Some("true")),
        path("AnalyzePlan"),
        tonic_prost::ProstCodec::<pb::AnalyzePlanRequest, pb::AnalyzePlanResponse>::default(),
    )
    .await
    .expect("a read-only analysis");
    execute(&run, sql_root("SELECT 2"), Some("true"))
        .await
        .expect("a read");
    assert_eq!(audit_records(LOADER), Vec::<String>::new());
    assert_eq!(store.lists.load(std::sync::atomic::Ordering::SeqCst), 0);
    execute_in(&run, WRITABLE, sql_root("SELECT 1"), None)
        .await
        .expect("a writable read");
    assert_eq!(store.lists.load(std::sync::atomic::Ordering::SeqCst), 1);
}
