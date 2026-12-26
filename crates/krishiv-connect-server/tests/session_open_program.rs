// SPDX-License-Identifier: Apache-2.0
//! The program case of the platform's session-open check, end to end over mutual TLS (MCP-E3
//! PR 2, design `0.3.3-MCP-E3-certificate-session-open.md` F2 to F4): a confirmed program's
//! certificate opens a session as the person it names only when the platform's answer agrees,
//! straight to the listener and through a proxy that copies bytes; the statement API refuses it.
//! Fixtures: `crates/krishiv-session/tests/fixtures/tls/README.md` (`program.*`, `ca3.pem`).
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use hyper_util::rt::TokioIo;
use krishiv_common::config::Config;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, CheckKind, DenyReason, PlatformAway,
};
use krishiv_connect_server::auth::{SessionOpenCheck, SessionOpenGate};
use krishiv_connect_server::{
    ConnectAuth, ConnectServer, ConnectServerConfig, SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ServerAuth, ServerTls, Surface, TlsConfig};
use prost::Message;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tonic::Code;
use tonic::codegen::http::{HeaderMap, HeaderValue};
use tonic::transport::{Channel, Endpoint};

const S1: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";
const S2: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d11";
/// `program.pem`'s URI SAN and the SHA-256 of its DER.
const PROGRAM: &str = "spiffe://acme-install/krishiv-dataplane/platform-mcp";
const PROGRAM_SHA256: &str = "d1841425f2113edc1b2718836540605e79ccf9925b4fa21bcd039ba14e1dddaf";
/// What the program names on every request.
const NAMED: [(&str, &str); 3] = [
    ("x-krishiv-act-as-user", "alice"),
    ("x-krishiv-act-as-actor", "agent-7"),
    ("x-krishiv-token-id", "jti-1"),
];
const WHO: &str = "SELECT current_user()";

/// A stub `platformd` that gives one answer and records every request.
#[derive(Debug)]
struct Platform {
    answer: Mutex<AccessCheckAnswer>,
    asked: Mutex<Vec<AccessCheckRequest>>,
}

impl Platform {
    fn answers(&self, answer: AccessCheckAnswer) {
        *self.answer.lock().expect("lock") = answer;
    }

    fn asked(&self) -> Vec<AccessCheckRequest> {
        self.asked.lock().expect("lock").clone()
    }
}

impl SessionOpenCheck for Platform {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        self.asked.lock().expect("lock").push(request.clone());
        let answer = self.answer.lock().expect("lock").clone();
        Box::pin(async move { Ok(answer) })
    }
}

fn allowed(name: &str, actor: Option<&str>) -> AccessCheckAnswer {
    AccessCheckAnswer::Allowed {
        principal: Some(AnsweredPrincipal {
            name: name.to_owned(),
            tenant: Some("acme".to_owned()),
            groups: vec!["analysts".to_owned()],
            role: "user".to_owned(),
        }),
        actor: actor.map(str::to_owned),
        delegated_by: None,
        acting_app: None,
        grant: None,
    }
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../krishiv-session/tests/fixtures/tls/{name}"))
}

/// `src` copied into `dir` with mode 0600 (git keeps no modes).
fn private_copy(dir: &Path, src: &Path, name: &str) -> String {
    let path = dir.join(name);
    std::fs::copy(src, &path).expect("copy");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    path.to_str().expect("utf-8 path").to_owned()
}

struct Running {
    addr: SocketAddr,
    auth: ConnectAuth,
    manager: Arc<SessionManager>,
    platform: Arc<Platform>,
    _stop: oneshot::Sender<()>,
    _dir: tempfile::TempDir,
}

/// A TLS server that confirms `krishiv-dataplane/platform-mcp` certificates of `ca3.pem` and asks
/// a stub platform, which allows alice through agent-7, with the gate's cache on.
async fn start() -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = private_copy(dir.path(), &fixture("server.key"), "server.key");
    let cert = fixture("server.pem");
    let ca = format!("file:{}", fixture("ca3.pem").display());
    let settings = [
        ("krishiv.auth.clientCertificates", "optional"),
        ("krishiv.auth.clientCa", ca.as_str()),
        (
            "krishiv.auth.program.confirmedRoles",
            "krishiv-dataplane/platform-mcp",
        ),
        ("krishiv.server.tls.certFile", cert.to_str().expect("utf-8")),
        ("krishiv.server.tls.keyFile", key.as_str()),
    ];
    let auth_config = AuthConfig::from_settings(settings).expect("auth config");
    let tls_config = TlsConfig::from_settings(settings).expect("tls config");
    let tls = ServerTls::new(&tls_config, &auth_config.mtls)
        .expect("server tls")
        .expect("tls on");
    let server_auth = Arc::new(ServerAuth::new(&auth_config).expect("auth"));
    let factory = role_sessions(
        Session::new().expect("session"),
        &Config::new(),
        server_auth.denials(),
    )
    .expect("factory");
    let platform = Arc::new(Platform {
        answer: Mutex::new(allowed("alice", Some("agent-7"))),
        asked: Mutex::default(),
    });
    let gate = SessionOpenGate::new(Arc::clone(&platform) as Arc<dyn SessionOpenCheck>, "cmp-1");
    let manager = Arc::new(
        SessionManager::new(factory, SessionLimits::default()).with_open_gate(Arc::new(gate)),
    );
    let connect_auth = || {
        ConnectAuth::new(Arc::<ServerAuth>::clone(&server_auth))
            .with_impersonation(Arc::clone(&server_auth))
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(Arc::clone(&manager), ConnectServerConfig::default())
        .with_auth(connect_auth())
        .with_tls(&tls.server_config());
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    Running {
        addr,
        auth: connect_auth(),
        manager,
        platform,
        _stop: stop,
        _dir: dir,
    }
}

/// A proxy in front of `to` that copies bytes both ways and knows nothing of TLS.
async fn byte_proxy(to: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            tokio::spawn(async move {
                if let Ok(mut server) = TcpStream::connect(to).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                }
            });
        }
    });
    addr
}

/// A channel over TLS to `addr` with the program's certificate.
async fn program_channel(addr: SocketAddr) -> Channel {
    let connector = connector(Some("program"), &[b"h2"]);
    Endpoint::from_static("http://localhost")
        .connect_with_connector(tower::service_fn(move |_| {
            let connector = connector.clone();
            async move {
                let tcp = TcpStream::connect(addr).await?;
                let name = ServerName::try_from("localhost").map_err(std::io::Error::other)?;
                let tls = connector.connect(name, tcp).await?;
                Ok::<_, std::io::Error>(TokioIo::new(tls))
            }
        }))
        .await
        .expect("connect")
}

/// A TLS connector trusting the test CA, presenting the fixture `identity` and offering `alpn`.
fn connector(identity: Option<&str>, alpn: &[&[u8]]) -> TlsConnector {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(fixture("ca.pem")).expect("ca"))
        .expect("add ca");
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_root_certificates(roots);
    let mut config = match identity {
        None => builder.with_no_client_auth(),
        Some(name) => builder
            .with_client_auth_cert(
                vec![CertificateDer::from_pem_file(fixture(&format!("{name}.pem"))).expect("cert")],
                PrivateKeyDer::from_pem_file(fixture(&format!("{name}.key"))).expect("key"),
            )
            .expect("client auth"),
    };
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    TlsConnector::from(Arc::new(config))
}

fn sql(query: &str) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(pb::Relation {
            common: None,
            rel_type: Some(RelType::Sql(pb::Sql {
                query: query.to_owned(),
                ..Default::default()
            })),
        }))),
    }
}

/// The string rows of `query` in `session` with `metadata`, or the status it ended with.
async fn execute(
    channel: &Channel,
    session: &str,
    query: &str,
    metadata: &[(&'static str, &str)],
) -> Result<Vec<Vec<String>>, tonic::Status> {
    use arrow_array::Array as _;
    let mut request = tonic::Request::new(pb::ExecutePlanRequest {
        session_id: session.to_owned(),
        user_context: Some(pb::UserContext {
            // Never identity.
            user_id: "mallory".to_owned(),
            ..Default::default()
        }),
        plan: Some(sql(query)),
        ..Default::default()
    });
    for (k, v) in metadata {
        request.metadata_mut().append(*k, v.parse().expect("ascii"));
    }
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let mut stream = grpc
        .server_streaming(
            request,
            "/spark.connect.SparkConnectService/ExecutePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut rows = Vec::new();
    while let Some(r) = stream.message().await? {
        let Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) = r.response_type else {
            continue;
        };
        for batch in arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(b.data), None)
            .expect("ipc")
        {
            let batch = batch.expect("batch");
            let columns: Vec<_> = batch.columns().to_vec();
            for row in 0..batch.num_rows() {
                rows.push(
                    columns
                        .iter()
                        .map(|c| {
                            let c = c
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .expect("string column");
                            if c.is_null(row) {
                                "NULL".to_owned()
                            } else {
                                c.value(row).to_owned()
                            }
                        })
                        .collect(),
                );
            }
        }
    }
    Ok(rows)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_confirmed_program_opens_a_session_as_the_person_the_platform_answered() {
    let run = start().await;
    let channel = program_channel(run.addr).await;
    let rows = execute(&channel, S1, WHO, &NAMED).await.expect("opens");
    assert_eq!(rows, [["alice"]]);
    assert_eq!(run.manager.counts().live, 1);

    let asked = run.platform.asked();
    assert_eq!(asked.len(), 1);
    let r = &asked[0];
    assert_eq!(r.kind, CheckKind::Program);
    assert_eq!((r.compute_id.as_str(), r.verb), ("cmp-1", "RUN"));
    assert_eq!(r.session_id, S1);
    assert_eq!(r.subject.name, "alice");
    assert_eq!(r.actor.as_deref(), Some("agent-7"));
    assert_eq!(r.jti.as_deref(), Some("jti-1"));
    let program = r.program.as_ref().expect("a program");
    assert_eq!(program.name, PROGRAM);
    assert_eq!(program.sha256, PROGRAM_SHA256);

    // The session shows who acts, through what, and for which agent.
    let rows = execute(
        &channel,
        S1,
        "SELECT principal, delegated_by, actor FROM system.sessions",
        &NAMED,
    )
    .await
    .expect("sessions");
    assert_eq!(rows, [["alice", PROGRAM, "agent-7"]]);
    assert_eq!(run.platform.asked().len(), 1, "a live session is not asked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proxy_that_copies_bytes_changes_nothing() {
    let run = start().await;
    let channel = program_channel(byte_proxy(run.addr).await).await;
    let rows = execute(&channel, S1, WHO, &NAMED).await.expect("opens");
    assert_eq!(rows, [["alice"]]);
    let asked = run.platform.asked();
    assert_eq!(asked.len(), 1);
    let program = asked[0].program.as_ref().expect("a program");
    assert_eq!(program.sha256, PROGRAM_SHA256);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_new_session_of_a_program_asks_the_platform() {
    let run = start().await;
    let channel = program_channel(run.addr).await;
    execute(&channel, S1, WHO, &NAMED).await.expect("first");
    execute(&channel, S2, WHO, &NAMED).await.expect("second");
    let sessions: Vec<_> = run
        .platform
        .asked()
        .into_iter()
        .map(|r| r.session_id)
        .collect();
    assert_eq!(sessions, [S1, S2]);
    assert_eq!(run.manager.counts().live, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_denial_or_an_answer_about_someone_else_opens_nothing() {
    let run = start().await;
    let channel = program_channel(run.addr).await;
    for (what, answer) in [
        (
            "denied",
            AccessCheckAnswer::Denied(DenyReason::ProgramNotAllowed),
        ),
        ("another person", allowed("bob", Some("agent-7"))),
        ("another actor", allowed("alice", Some("agent-8"))),
        ("no actor", allowed("alice", None)),
    ] {
        run.platform.answers(answer);
        let s = execute(&channel, S1, WHO, &NAMED).await.expect_err(what);
        assert_eq!(s.code(), Code::PermissionDenied, "{what}: {s:?}");
        assert_eq!(error_class(&s), "KRISHIV_COMPUTE_RUN_REQUIRED", "{what}");
        assert_eq!(run.manager.counts().live, 0, "{what}");
    }
    assert_eq!(run.platform.asked().len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_program_that_leaves_out_a_name_is_refused_unasked() {
    let run = start().await;
    let channel = program_channel(run.addr).await;
    for missing in 0..NAMED.len() {
        let mut metadata = NAMED.to_vec();
        let (header, _) = metadata.remove(missing);
        let s = execute(&channel, S1, WHO, &metadata)
            .await
            .expect_err(header);
        assert_eq!(s.code(), Code::PermissionDenied, "{header}: {s:?}");
        assert_eq!(
            error_class(&s),
            "KRISHIV_AUTH_IMPERSONATION_DENIED",
            "{header}"
        );
    }
    assert!(run.platform.asked().is_empty());
    assert_eq!(run.manager.counts().live, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_statement_api_refuses_a_program_certificate() {
    let run = start().await;
    let leaf = CertificateDer::from_pem_file(fixture("program.pem")).expect("cert");
    let mut headers = HeaderMap::new();
    for (k, v) in NAMED {
        headers.insert(k, HeaderValue::from_static(v));
    }
    let peer = Some(SocketAddr::from(([127, 0, 0, 1], 40_000)));
    let caller = run
        .auth
        .authenticate(&headers, peer, Some(&leaf), Surface::Connect)
        .await
        .expect("Connect takes it");
    assert_eq!(caller.principal.name, "alice");
    let s = run
        .auth
        .authenticate(&headers, peer, Some(&leaf), Surface::Statement)
        .await
        .expect_err("the statement API does not");
    assert_eq!(s.code(), Code::PermissionDenied, "{s:?}");
    assert_eq!(error_class(&s), "KRISHIV_AUTH_IMPERSONATION_DENIED");
}
