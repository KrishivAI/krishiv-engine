// SPDX-License-Identifier: Apache-2.0

//! A declared Iceberg REST catalog's table written from a no-paths session, end to end through
//! Connect: an admin's `INSERT` commits through the catalog and writes its files with the key the
//! catalog vended, an operator's is refused, and so is any write without the catalog's
//! `option.write`. The same admin session cannot create a `spark_catalog` table: the server's
//! default warehouse is outside its allowed local root.

#![expect(clippy::expect_used, reason = "test assertions")]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use krishiv_catalogs::declared::IcebergRestFactory;
use krishiv_common::config::Config;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_common::secret::SecretString;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::command::CommandType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{
    ConnectAuth, ConnectServer, ConnectServerConfig, SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::auth::{
    AuthFailure, Authenticated, Authenticator, CredentialKind, Credentials, ExchangeClaims,
    InboundCredential, Method, Role,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{BoxFuture, EngineRuntime, Session};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const COMMIT: (&str, &str) = ("POST", "/v1/namespaces/db/tables/t");

/// Method, path and `Authorization` of each catalog request.
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

/// [`fake_catalog`]'s IdP and `/v1/config`, with `route(path, authorization)` answering every other request
/// (`None`: 404 `NoSuchTableException`).
fn fake_catalog_with(
    route: impl Fn(&str, &str, &str, &str) -> Option<(u16, String)> + Send + 'static,
) -> (String, Seen) {
    let listener = StdListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    let seen: Seen = Arc::default();
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut line = String::new();
            if reader.read_line(&mut line).is_err() {
                continue;
            }
            let method = line.split_whitespace().next().unwrap_or("").to_owned();
            let target = line.split_whitespace().nth(1).unwrap_or("").to_owned();
            let path = target.split('?').next().unwrap_or("").to_owned();
            let (mut auth, mut len) = (String::new(), 0_usize);
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).is_err() || h.trim_end().is_empty() {
                    break;
                }
                let (k, v) = h.trim_end().split_once(':').unwrap_or(("", ""));
                match k.to_ascii_lowercase().as_str() {
                    "authorization" => auth = v.trim().to_owned(),
                    "content-length" => len = v.trim().parse().unwrap_or(0),
                    _ => {}
                }
            }
            let mut body = vec![0; len];
            let _ = reader.read_exact(&mut body);
            let body = String::from_utf8_lossy(&body).into_owned();
            log.lock()
                .expect("log")
                .push((method.clone(), path.clone(), auth.clone()));
            let (status, json) = match path.as_str() {
                "/token" => {
                    let subject = body
                        .split('&')
                        .find_map(|p| p.strip_prefix("subject_token="))
                        .unwrap_or("");
                    (
                        200,
                        format!(r#"{{"access_token": "x-{subject}", "token_type": "bearer"}}"#),
                    )
                }
                "/v1/config" => (200, r#"{"defaults": {}, "overrides": {}}"#.to_owned()),
                other => route(&method, other, &auth, &body).unwrap_or_else(|| {
                    (
                        404,
                        r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                            .to_owned(),
                    )
                }),
            };
            let head = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                json.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(json.as_bytes());
        }
    });
    (base, seen)
}

/// `<user>-jwt` is that user's OIDC token: `root` is an admin, everyone else an operator.
struct TestAuth;

impl Authenticator for TestAuth {
    fn authenticate<'a>(
        &'a self,
        credentials: &'a Credentials<'a>,
    ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
        Box::pin(async move {
            let token = credentials.bearer.ok_or(AuthFailure::Missing)?;
            Ok(match token.strip_suffix("-jwt") {
                Some(user) => Authenticated::new(
                    Principal::new(user, PrincipalKind::User),
                    Some(if user == "root" {
                        Role::Admin
                    } else {
                        Role::Operator
                    }),
                    Method::Oidc,
                )
                .with_credential(Some(InboundCredential::new(
                    CredentialKind::Oidc,
                    SecretString::new(token),
                    ExchangeClaims::with_audiences(vec!["krishiv".to_owned()]),
                    SystemTime::now() + Duration::from_secs(3600),
                ))),
                None => Authenticated::new(
                    Principal::new("svc", PrincipalKind::Service),
                    Some(Role::Operator),
                    Method::Token,
                ),
            })
        })
    }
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

/// The `(id, name)` rows of the Arrow batches of a result, sorted.
fn id_names(responses: &[pb::ExecutePlanResponse]) -> Vec<(i64, String)> {
    let mut out = Vec::new();
    for response in responses {
        let Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) = &response.response_type
        else {
            continue;
        };
        let reader = arrow_ipc::reader::StreamReader::try_new(&b.data[..], None);
        for batch in reader.expect("an Arrow IPC stream") {
            let batch = batch.expect("a batch");
            let ids = batch.column(0).as_primitive::<Int64Type>();
            let names = batch.column(1).as_string::<i32>();
            for row in 0..batch.num_rows() {
                out.push((ids.value(row), names.value(row).to_owned()));
            }
        }
    }
    out.sort();
    out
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

/// A `loadTable` body of `table` vending `key_id` for `s3://bucket/wh` for an hour.
fn vended_body(table: &krishiv_connectors_iceberg::testing::WrittenTable, key_id: &str) -> String {
    let expires = (SystemTime::now() + Duration::from_secs(3600))
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("epoch")
        .as_millis();
    format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {{}},
            "storage-credentials": [{{"prefix": "s3://bucket/wh", "config": {{
                "s3.access-key-id": "{key_id}", "s3.secret-access-key": "secret-of-{key_id}",
                "s3.session-token-expires-at-ms": "{expires}"}}}}]}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata
    )
}
/// The table `lake.db.t` (rows 1, 2 and 3) on a loopback S3 stand-in, written with a key every
/// later request is denied, and a delegated catalog that commits to it and vends each user
/// `AKIA<USER>`.
async fn lake() -> (krishiv_catalogs::testing::S3Server, String, Seen) {
    let s3 = krishiv_catalogs::testing::serve_s3();
    let writer = s3.clone();
    let table = tokio::task::spawn_blocking(move || {
        krishiv_catalogs::testing::write_s3_table(&writer, "s3://bucket/wh", "AKIAWRITER")
    })
    .await
    .expect("join");
    s3.deny("AKIAWRITER");
    let store = s3.clone();
    let dir = tempfile::tempdir().expect("tempdir");
    let current = Mutex::new((table, 0_u32));
    let (base, seen) = fake_catalog_with(move |method, path, auth, body| {
        let user = auth.strip_prefix("Bearer x-")?.strip_suffix("-jwt")?;
        if path != COMMIT.1 {
            return None;
        }
        let mut current = current.lock().expect("table");
        let (table, version) = &mut *current;
        if method == COMMIT.0 {
            *version += 1;
            let name = format!("wh/metadata/next-{version}.metadata.json");
            let local = dir.path().join("next.json");
            let next = krishiv_connectors_iceberg::testing::apply_commit(
                &table.metadata,
                &table.metadata_location,
                body.as_bytes(),
                &local.display().to_string(),
            );
            let next = match next {
                Ok(next) => next,
                Err(refusal) => return Some((refusal.status, refusal.body())),
            };
            store.put(
                &format!("bucket/{name}"),
                std::fs::read(&local).expect("metadata"),
            );
            table.metadata_location = format!("s3://bucket/{name}");
            table.metadata = next;
        }
        let key = format!("AKIA{}", user.to_ascii_uppercase());
        Some((200, vended_body(table, &key)))
    });
    (s3, base, seen)
}

struct Running {
    channel: Channel,
    _stop: oneshot::Sender<()>,
    _dir: tempfile::TempDir,
}

/// The server `krishiv server` builds over the catalog at `base`, with or without the catalog's
/// `option.write`. Local paths are confined to `<dir>/data`; the default warehouse is outside it.
async fn start(base: &str, s3_endpoint: &str, write: bool) -> Running {
    let token_endpoint = format!("{base}/token");
    let setup = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", base),
        ("krishiv.catalog.lake.allowInsecure", "true"),
        ("krishiv.catalog.lake.auth", "delegated"),
        ("krishiv.catalog.lake.audience", "lake"),
        ("krishiv.catalog.lake.actorToken", "none"),
        (
            "krishiv.catalog.lake.tokenEndpoint",
            token_endpoint.as_str(),
        ),
    ]
    .into_iter()
    .chain(write.then_some(("krishiv.catalog.lake.option.write", "true")))
    .fold(
        CatalogSetup::new(DeclMode::Server).factory(Arc::new(IcebergRestFactory)),
        |s, (k, v)| s.setting(k, v),
    );
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("fs.s3a.endpoint", s3_endpoint)
        .config("fs.s3a.region", "us-east-1")
        .build()
        .expect("runtime");
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).expect("data dir");
    let data = data.canonicalize().expect("canonical");
    let base_session = Session::builder()
        .runtime(runtime)
        .build()
        .expect("session");
    let mut config = Config::new();
    config
        .set("krishiv.io.local.allowedRoots", &data.display().to_string())
        .expect("allowed roots");
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory = role_sessions(base_session, &config, Arc::clone(&denials)).expect("factory");
    let manager = Arc::new(SessionManager::new(factory, SessionLimits::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(manager, ConnectServerConfig::default())
        .with_auth(ConnectAuth::new(Arc::new(TestAuth)).with_denials(denials));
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
        _dir: dir,
    }
}

/// `ExecutePlan` of `plan` in `user`'s no-paths session.
async fn execute(
    run: &Running,
    user: &str,
    plan: pb::Plan,
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let session = if user == "root" {
        "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10"
    } else {
        "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d11"
    };
    let mut request = tonic::Request::new(pb::ExecutePlanRequest {
        session_id: session.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: user.to_owned(),
            ..Default::default()
        }),
        plan: Some(plan),
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {user}-jwt").parse().expect("header"),
    );
    request
        .metadata_mut()
        .insert("x-krishiv-no-paths", "true".parse().expect("header"));
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let path = tonic::codegen::http::uri::PathAndQuery::from_static(
        "/spark.connect.SparkConnectService/ExecutePlan",
    );
    let mut stream = grpc
        .server_streaming(request, path, tonic_prost::ProstCodec::default())
        .await?
        .into_inner();
    let mut responses = Vec::new();
    while let Some(response) = stream.message().await? {
        responses.push(response);
    }
    Ok(responses)
}

fn commits(seen: &Seen) -> usize {
    seen.lock()
        .expect("log")
        .iter()
        .filter(|(method, path, _)| (method.as_str(), path.as_str()) == COMMIT)
        .count()
}

const INSERT: &str = "INSERT INTO lake.db.t VALUES (4, 'd')";
const SELECT: &str = "SELECT * FROM lake.db.t";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admin_without_paths_inserts_into_a_declared_catalog_with_vended_credentials() {
    let (s3, base, seen) = lake().await;
    let run = start(&base, &s3.endpoint, true).await;

    let refused = execute(&run, "alice", sql_command(INSERT))
        .await
        .expect_err("an operator cannot write");
    assert_eq!(error_class(&refused), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(commits(&seen), 0);

    s3.clear_seen();
    execute(&run, "root", sql_command(INSERT))
        .await
        .expect("insert");
    assert_eq!(commits(&seen), 1);
    let writes: Vec<_> = s3
        .seen()
        .into_iter()
        .filter(|r| r.method == "PUT" || r.method == "POST")
        .collect();
    assert!(!writes.is_empty(), "the insert wrote files");
    assert!(
        writes
            .iter()
            .all(|r| r.key_id.as_deref() == Some("AKIAROOT")),
        "written only with the vended key: {writes:?}"
    );
    let read = execute(&run, "root", sql_root(SELECT)).await.expect("read");
    assert_eq!(
        id_names(&read),
        [(1, "a"), (2, "b"), (3, "c"), (4, "d")].map(|(i, n)| (i, n.to_owned()))
    );

    let refused = execute(
        &run,
        "root",
        sql_command("CREATE TABLE t (a INT) USING parquet"),
    )
    .await
    .expect_err("the warehouse is outside the allowed local root");
    assert_eq!(error_class(&refused), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert!(refused.message().contains("CREATE privilege on path"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalog_without_option_write_takes_no_insert() {
    let (s3, base, seen) = lake().await;
    let run = start(&base, &s3.endpoint, false).await;
    let read = execute(&run, "root", sql_root(SELECT)).await.expect("read");
    assert_eq!(rows(&read), 3);
    s3.clear_seen();
    let refused = execute(&run, "root", sql_command(INSERT))
        .await
        .expect_err("the catalog is not writable");
    assert_eq!(error_class(&refused), "UNSUPPORTED_FEATURE.TABLE_OPERATION");
    assert_eq!(commits(&seen), 0);
    assert!(s3.seen().iter().all(|r| r.method != "PUT"));
}
