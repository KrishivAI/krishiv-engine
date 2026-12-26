// SPDX-License-Identifier: Apache-2.0
//! The platform's session-open check on the Connect listener (MCP-E3 PR 1, SES-E1a) over a raw
//! tonic client: a new session opens only when the check allows its caller, a denial is
//! `PERMISSION_DENIED` `KRISHIV_COMPUTE_RUN_REQUIRED` with no session built, `platformd` away is
//! `UNAVAILABLE` `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE`, and an existing session is not asked
//! again.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, DenyReason, PlatformAway,
};
use krishiv_connect_server::auth::{SessionOpenCheck, SessionOpenGate};
use krishiv_connect_server::{
    ConnectAuth, ConnectServer, ConnectServerConfig, SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ServerAuth};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Code;
use tonic::transport::Channel;

const SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";
const OLGA: &str = "operator-token-0123456789abcdefghijklmnopqrstu";
const CAROL: &str = "viewer-token-0123456789abcdefghijklmnopqrstuv";

/// A stub `platformd`: denies the names in `deny`, is away while `away` is set, records whom it
/// was asked about.
#[derive(Debug, Default)]
struct Platform {
    deny: Mutex<Vec<String>>,
    away: AtomicBool,
    calls: AtomicUsize,
    asked: Mutex<Vec<(String, String)>>,
}

impl SessionOpenCheck for Platform {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.asked
            .lock()
            .expect("lock")
            .push((request.subject.name.clone(), request.session_id.clone()));
        let answer = if self.away.load(Ordering::SeqCst) {
            Err(PlatformAway::new("stub away"))
        } else if self
            .deny
            .lock()
            .expect("lock")
            .contains(&request.subject.name)
        {
            Ok(AccessCheckAnswer::Denied(DenyReason::NoRun))
        } else {
            Ok(AccessCheckAnswer::Allowed {
                principal: None,
                actor: None,
                delegated_by: None,
                acting_app: None,
                grant: None,
            })
        };
        Box::pin(async move { answer })
    }
}

struct Running {
    manager: Arc<SessionManager>,
    platform: Arc<Platform>,
    channel: Channel,
    _stop: oneshot::Sender<()>,
    _dir: tempfile::TempDir,
}

fn secret(dir: &Path, name: &str, token: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    std::fs::write(&path, token).expect("write secret");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    format!("file:{}", path.display())
}

/// A token server (`olga` operator, `carol` viewer) whose manager asks `platform` with no cache,
/// so every new session reaches the stub.
async fn start() -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    let o = secret(dir.path(), "o", OLGA);
    let v = secret(dir.path(), "v", CAROL);
    let config = AuthConfig::from_settings([
        ("krishiv.auth.tokens.o.secret", o.as_str()),
        ("krishiv.auth.tokens.o.principal", "olga"),
        ("krishiv.auth.tokens.o.role", "operator"),
        ("krishiv.auth.tokens.v.secret", v.as_str()),
        ("krishiv.auth.tokens.v.principal", "carol"),
        ("krishiv.auth.tokens.v.role", "viewer"),
    ])
    .expect("auth config");
    let auth = Arc::new(ServerAuth::new(&config).expect("auth"));
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory = role_sessions(
        Session::new().expect("session"),
        &Config::new(),
        Arc::clone(&denials),
    )
    .expect("factory");
    let platform = Arc::new(Platform::default());
    let gate = SessionOpenGate::new(Arc::clone(&platform) as Arc<dyn SessionOpenCheck>, "cmp-1")
        .with_cache_capacity(0);
    let manager = Arc::new(
        SessionManager::new(factory, SessionLimits::default()).with_open_gate(Arc::new(gate)),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(Arc::clone(&manager), ConnectServerConfig::default())
        .with_auth(ConnectAuth::new(auth).with_denials(denials));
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
        manager,
        platform,
        channel,
        _stop: stop,
        _dir: dir,
    }
}

fn range(end: i64) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(pb::Relation {
            common: None,
            rel_type: Some(RelType::Range(pb::Range {
                start: Some(0),
                end,
                step: 1,
                num_partitions: None,
            })),
        }))),
    }
}

async fn execute(channel: &Channel, token: &str) -> Result<usize, tonic::Status> {
    let request = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "u".to_owned(),
            ..Default::default()
        }),
        plan: Some(range(3)),
        ..Default::default()
    };
    let mut r = tonic::Request::new(request);
    r.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let mut s = grpc
        .server_streaming(
            r,
            "/spark.connect.SparkConnectService/ExecutePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut n = 0;
    while s.message().await?.is_some() {
        n += 1;
    }
    Ok(n)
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

#[tokio::test]
async fn an_allowed_caller_opens_once_and_reuses_its_session_unasked() {
    let run = start().await;
    assert!(execute(&run.channel, OLGA).await.expect("first") > 0);
    assert!(execute(&run.channel, OLGA).await.expect("second") > 0);
    assert_eq!(run.platform.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        run.platform.asked.lock().expect("lock")[0],
        ("olga".to_owned(), SESSION.to_owned())
    );
    assert_eq!(run.manager.counts().live, 1);
}

#[tokio::test]
async fn a_denied_caller_gets_permission_denied_and_no_session() {
    let run = start().await;
    run.platform
        .deny
        .lock()
        .expect("lock")
        .push("carol".to_owned());
    let s = execute(&run.channel, CAROL).await.expect_err("denied");
    assert_eq!(s.code(), Code::PermissionDenied, "{s:?}");
    assert_eq!(error_class(&s), "KRISHIV_COMPUTE_RUN_REQUIRED");
    assert!(s.message().contains("cmp-1"), "{}", s.message());
    assert!(
        !s.message().contains("no_run"),
        "the reason stays in the log"
    );
    assert_eq!(run.manager.counts().live, 0);
    // Olga is not affected.
    execute(&run.channel, OLGA).await.expect("olga");
}

#[tokio::test]
async fn platformd_away_is_unavailable_and_builds_no_session() {
    let run = start().await;
    run.platform.away.store(true, Ordering::SeqCst);
    let s = execute(&run.channel, OLGA).await.expect_err("away");
    assert_eq!(s.code(), Code::Unavailable, "{s:?}");
    assert_eq!(error_class(&s), "KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE");
    assert_eq!(run.manager.counts().live, 0);
    // Back: the retry opens.
    run.platform.away.store(false, Ordering::SeqCst);
    execute(&run.channel, OLGA).await.expect("retry");
    assert_eq!(run.manager.counts().live, 1);
}
