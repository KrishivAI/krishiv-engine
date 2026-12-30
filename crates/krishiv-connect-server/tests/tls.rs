// SPDX-License-Identifier: Apache-2.0
//! The Connect listener over TLS (P3-T002 design §3.4, §3.5): `ConnectServer::with_tls` with the
//! server's `ServerTls`; a bearer token over TLS, a client certificate that authenticates by
//! itself with the role its name is listed under, and a client in clear refused. Fixtures:
//! `crates/krishiv-session/tests/fixtures/tls/README.md`.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use krishiv_common::config::Config;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect_server::{
    ConnectAuth, ConnectServer, ConnectServerConfig, SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ServerAuth, ServerTls, TlsConfig};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tonic::Code;
use tonic::transport::{Channel, Endpoint};

const SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";
const VIEWER: &str = "viewer-token-0123456789abcdefghijklmnopqrstuv";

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

/// A TLS server: a viewer token (`carol`), client certificates `optional` with the principal
/// from the CN, `etl-job` an operator.
async fn start() -> (SocketAddr, oneshot::Sender<()>, tempfile::TempDir) {
    start_with(|server| server).await
}

/// [`start`] with `edit` applied to the server before it serves.
async fn start_with(
    edit: impl FnOnce(ConnectServer) -> ConnectServer,
) -> (SocketAddr, oneshot::Sender<()>, tempfile::TempDir) {
    start_configured(ConnectServerConfig::default(), edit).await
}

/// [`start_with`] with the listener's `config`.
async fn start_configured(
    config: ConnectServerConfig,
    edit: impl FnOnce(ConnectServer) -> ConnectServer,
) -> (SocketAddr, oneshot::Sender<()>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let token = dir.path().join("token");
    std::fs::write(&token, VIEWER).expect("write");
    let secret = format!("file:{}", private_copy(dir.path(), &token, "v"));
    let key = private_copy(dir.path(), &fixture("server.key"), "server.key");
    let cert = fixture("server.pem");
    let ca = format!("file:{}", fixture("ca.pem").display());
    let settings = [
        ("krishiv.auth.tokens.v.secret", secret.as_str()),
        ("krishiv.auth.tokens.v.principal", "carol"),
        ("krishiv.auth.tokens.v.role", "viewer"),
        ("krishiv.auth.clientCertificates", "optional"),
        ("krishiv.auth.clientCa", ca.as_str()),
        ("krishiv.auth.mtls.principalFrom", "cn"),
        ("krishiv.auth.roles.operator", "etl-job"),
        ("krishiv.server.tls.certFile", cert.to_str().expect("utf-8")),
        ("krishiv.server.tls.keyFile", key.as_str()),
    ];
    let auth_config = AuthConfig::from_settings(settings).expect("auth config");
    let tls_config = TlsConfig::from_settings(settings).expect("tls config");
    let tls = ServerTls::new(&tls_config, &auth_config.mtls)
        .expect("server tls")
        .expect("tls on");
    let auth = Arc::new(ServerAuth::new(&auth_config).expect("auth"));
    let factory = role_sessions(
        Session::new().expect("session"),
        &Config::new(),
        auth.denials(),
    )
    .expect("factory");
    let manager = Arc::new(SessionManager::new(factory, SessionLimits::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(manager, config)
        .with_auth(ConnectAuth::new(auth))
        .with_tls(&tls.server_config());
    let server = edit(server);
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    (addr, stop, dir)
}

/// A channel over TLS to `addr`, trusting the test CA and presenting the fixture `identity`.
async fn tls_channel(addr: SocketAddr, identity: Option<&str>) -> Channel {
    let connector = connector(identity, &[b"h2"]);
    Endpoint::from_static("http://localhost")
        .connect_with_connector(tower::service_fn(move |_| {
            let connector = connector.clone();
            async move {
                let tcp = TcpStream::connect(addr).await?;
                let name = ServerName::try_from("localhost").map_err(std::io::Error::other)?;
                let tls = connector.connect(name, tcp).await?;
                // The listener and a default client agree on the post-quantum group.
                assert_eq!(
                    tls.get_ref()
                        .1
                        .negotiated_key_exchange_group()
                        .map(tokio_rustls::rustls::crypto::SupportedKxGroup::name),
                    Some(tokio_rustls::rustls::NamedGroup::X25519MLKEM768)
                );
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

async fn release(channel: &Channel, token: Option<&str>) -> Result<(), tonic::Status> {
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    let mut request = tonic::Request::new(pb::ReleaseSessionRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext::default()),
        ..Default::default()
    });
    if let Some(t) = token {
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {t}").parse().expect("ascii"),
        );
    }
    grpc.unary(
        request,
        "/spark.connect.SparkConnectService/ReleaseSession"
            .parse()
            .expect("path"),
        tonic_prost::ProstCodec::<pb::ReleaseSessionRequest, pb::ReleaseSessionResponse>::default(),
    )
    .await
    .map(|_| ())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_and_a_certificate_authenticate_over_tls() {
    let (addr, _stop, _dir) = start().await;
    let plain_tls = tls_channel(addr, None).await;
    release(&plain_tls, Some(VIEWER))
        .await
        .expect("token over TLS");
    let s = release(&plain_tls, None).await.expect_err("no credential");
    assert_eq!(s.code(), Code::Unauthenticated);
    // The certificate alone: `etl-job` holds the operator role.
    let with_cert = tls_channel(addr, Some("client")).await;
    release(&with_cert, None).await.expect("certificate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_in_clear_gets_no_answer() {
    let (addr, _stop, _dir) = start().await;
    // h2 in clear on the TLS port: the handshake fails, so no RPC gets through.
    let failed = match Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
    {
        Err(_) => true,
        Ok(channel) => release(&channel, Some(VIEWER)).await.is_err(),
    };
    assert!(failed, "an RPC in clear reached a TLS listener");
}

/// `GET /api/sql/v1/ping` over TLS offering `alpn`: the negotiated protocol and the response's
/// status line, or `None` when the handshake failed.
async fn http1_ping(addr: SocketAddr, alpn: &[&[u8]]) -> Option<(Vec<u8>, String)> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let tcp = TcpStream::connect(addr).await.expect("tcp");
    let name = ServerName::try_from("localhost").expect("name");
    let mut tls = connector(None, alpn).connect(name, tcp).await.ok()?;
    let negotiated = tls.get_ref().1.alpn_protocol().unwrap_or_default().to_vec();
    if negotiated != b"http/1.1" {
        return Some((negotiated, String::new()));
    }
    tls.write_all(b"GET /api/sql/v1/ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("write");
    let mut out = Vec::new();
    let _ = tls.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    Some((
        negotiated,
        text.lines().next().unwrap_or_default().to_owned(),
    ))
}

/// A server with the statement API's routes (ADR 0067 §1, HQ-E7) also offers `http/1.1` after
/// `h2`: an HTTP/1.1-only client reaches an added route, a client offering both gets `h2`. Without
/// `with_http1` the listener stays HTTP/2 only and an HTTP/1.1-only client gets no handshake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http1_is_offered_after_h2_only_when_asked_for() {
    let routes = || {
        tonic::service::Routes::from(
            axum::Router::new().route("/api/sql/v1/ping", axum::routing::get(|| async { "pong" })),
        )
    };
    let (addr, _stop, _dir) = start_with(|s| s.with_routes(routes()).with_http1()).await;
    let (alpn, status) = http1_ping(addr, &[b"http/1.1"]).await.expect("handshake");
    assert_eq!(alpn, b"http/1.1");
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    let (alpn, _) = http1_ping(addr, &[b"h2", b"http/1.1"])
        .await
        .expect("handshake");
    assert_eq!(alpn, b"h2");
    // gRPC over h2 still works beside it.
    let channel = tls_channel(addr, None).await;
    release(&channel, Some(VIEWER))
        .await
        .expect("release over h2");

    let (addr, _stop2, _dir2) = start_with(|s| s.with_routes(routes())).await;
    assert!(
        http1_ping(addr, &[b"http/1.1"]).await.is_none(),
        "an HTTP/2-only listener accepted an HTTP/1.1-only client"
    );
}

/// The TLS handshake is not the end of the deadline: the HTTP/2 preface must arrive within it
/// too, or the connection loses its slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tls_client_that_sends_no_preface_loses_its_slot() {
    let deadline = Duration::from_secs(2);
    let config = ConnectServerConfig {
        max_connections: 1,
        handshake_timeout: deadline,
        ..ConnectServerConfig::default()
    };
    let (addr, _stop, _dir) = start_configured(config, |s| s).await;
    let started = tokio::time::Instant::now();
    let tcp = TcpStream::connect(addr).await.expect("tcp");
    let name = ServerName::try_from("localhost").expect("name");
    let _stalled = connector(None, &[b"h2"])
        .connect(name, tcp)
        .await
        .expect("handshake");
    // The connect waits for the slot too, so it is under the timeout: a permit that is never
    // freed fails the test instead of hanging it.
    tokio::time::timeout(Duration::from_secs(20), async {
        let channel = tls_channel(addr, None).await;
        release(&channel, Some(VIEWER)).await
    })
    .await
    .expect("the slot was freed")
    .expect("release");
    assert!(
        started.elapsed() >= deadline,
        "the second client waited for the slot"
    );
}

/// An HTTP/1.1 request whose header block never ends is closed by the header read timeout
/// (hyper's 30 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfinished_http1_request_is_closed() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (addr, _stop, _dir) = start_with(ConnectServer::with_http1).await;
    let tcp = TcpStream::connect(addr).await.expect("tcp");
    let name = ServerName::try_from("localhost").expect("name");
    let mut tls = connector(None, &[b"http/1.1"])
        .connect(name, tcp)
        .await
        .expect("handshake");
    tls.write_all(b"GET /api/sql/v1/ping HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .expect("write");
    let started = tokio::time::Instant::now();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(45), tls.read_to_end(&mut out))
        .await
        .expect("the server closed the connection")
        .ok();
    assert!(
        started.elapsed() >= Duration::from_secs(29),
        "closed by the header read timeout, not before it: {:?}",
        started.elapsed()
    );
}
