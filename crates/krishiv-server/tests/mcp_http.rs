// SPDX-License-Identifier: Apache-2.0
//! `/mcp`, its mint and revoke routes and its public keys over a real socket (MCP-E2,
//! ADR 0025): the order of the checks, the one 401, the limits and the revocation of tokens, over
//! stub tools; then what the engine's own tools refuse in the sessions the server opens.
#![recursion_limit = "256"]
#![cfg(all(unix, feature = "mcp-http"))]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::cell::RefCell;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::Router;
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{KrishivCatalogFailure, KrishivError};
use krishiv_connect_server::{mcp_sessions, mcp_write_sessions};
use krishiv_mcp::tools::Answer;
use krishiv_server::admin::{HttpLimits, serve_capped, with_limits};
use krishiv_server::guard::Guard;
use krishiv_server::mcp_http::{McpRoutes, PrincipalTools, SessionTools, router};
use krishiv_server::session_guard::SessionGuard;
use krishiv_session::auth::{
    AuthConfig, DeniedCounts, McpAuth, McpCaller, McpHttpConfig, Role, ServerAuth, create_key_file,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup};
use krishiv_session::{
    DeliveryGuarantee, EngineRuntime, Principal, PrincipalKind, Session, StreamInfo,
};
use rmcp::model::{CallToolRequestParams, ProtocolVersion, ReadResourceRequestParams};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ClientLifecycleMode, ClientServiceExt};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

const ADMIN: &str = "admin-token-0123456789abcdef0123456789ab";
const OPERATOR: &str = "operator-token-0123456789abcdef012345678";
const VERSION: &str = "2026-07-28";
const TOKENS: &str = "/api/admin/v1/mcp/tokens";
const REVOCATIONS: &str = "/api/admin/v1/mcp/revocations";

/// Answers every call with who made it.
struct WhoAmI;

impl PrincipalTools for WhoAmI {
    fn call<'a>(
        &'a self,
        caller: &'a McpCaller,
        name: &'a str,
        _: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer> {
        Box::pin(async move {
            Answer {
                text: format!("{name} as {}", caller.principal),
                is_error: false,
                structured: None,
                not_run: false,
            }
        })
    }
}

/// Never answers `run_query`, and says when it was called; answers the other tools.
#[derive(Default)]
struct Blocks(Notify);

impl PrincipalTools for Blocks {
    fn call<'a>(
        &'a self,
        caller: &'a McpCaller,
        name: &'a str,
        arguments: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer> {
        if name != "run_query" {
            return WhoAmI.call(caller, name, arguments);
        }
        Box::pin(async move {
            self.0.notify_one();
            std::future::pending().await
        })
    }
}

/// The log of a test, as text.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        log.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

thread_local! {
    /// The log of a runtime's blocking thread, kept until the thread ends.
    static THREAD_LOG: RefCell<Option<tracing::subscriber::DefaultGuard>> = const { RefCell::new(None) };
}

impl Log {
    /// Keeps what this thread logs until the guard is dropped. The server's tasks run on the
    /// thread of a plain `#[tokio::test]`, so theirs is kept too.
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let guard = tracing::dispatcher::set_default(&log.dispatch());
        (log, guard)
    }

    /// Runs `test` on a runtime of its own whose blocking threads log here too: mint and revoke
    /// write their record on one.
    fn run<F: Future<Output = ()>>(test: impl FnOnce(Self) -> F) {
        Self::run_on(tokio::runtime::Builder::new_current_thread(), test);
    }

    /// [`Log::run`] on the runtime that `runtime` builds; all of its threads log here.
    fn run_on<F: Future<Output = ()>>(
        mut runtime: tokio::runtime::Builder,
        test: impl FnOnce(Self) -> F,
    ) {
        let (log, _guard) = Self::start();
        let dispatch = log.dispatch();
        let runtime = runtime
            .enable_all()
            .on_thread_start(move || {
                let guard = tracing::dispatcher::set_default(&dispatch);
                THREAD_LOG.with(|kept| *kept.borrow_mut() = Some(guard));
            })
            .build()
            .expect("runtime");
        runtime.block_on(test(log));
    }

    fn dispatch(&self) -> tracing::Dispatch {
        let writer = self.clone();
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish()
            .into()
    }

    /// The audit records that hold `message`.
    fn records(&self, message: &str) -> Vec<String> {
        let log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        (String::from_utf8_lossy(&log).lines())
            .filter(|line| line.contains("krishiv::audit") && line.contains(message))
            .map(str::to_owned)
            .collect()
    }
}

struct Server {
    addr: SocketAddr,
    auth: Arc<McpAuth>,
    /// Holds the key and the revocation file.
    _dir: tempfile::TempDir,
}

fn secret(dir: &std::path::Path, name: &str, value: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, value).expect("write secret");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    format!("file:{}", path.display())
}

impl Server {
    /// A loopback listener with the MCP routes, and `change` on top of the usual settings.
    async fn start(change: &[(&str, &str)]) -> Self {
        Self::start_with(change, |_| Arc::new(WhoAmI)).await
    }

    /// The engine's own tools, over sessions made from `base` as `krishiv server` makes them.
    async fn over(base: &Session, change: &[(&str, &str)]) -> Self {
        Self::over_for(base, change, true).await
    }

    /// With `admin_only`, only administrators have the write tool, if `change` turns it on.
    async fn over_for(base: &Session, change: &[(&str, &str)], admin_only: bool) -> Self {
        let mut pairs = vec![("krishiv.server.sql.substituteEnvironment", "true")];
        // The folder above the warehouse, so that a path in it is not refused for being outside.
        let warehouse = base.conf().get("spark.sql.warehouse.dir");
        let roots = (warehouse.as_deref()).and_then(|w| w.strip_suffix("/wh"));
        pairs.extend(roots.map(|root| ("krishiv.io.local.allowedRoots", root)));
        pairs.extend_from_slice(change);
        let (config, _) = Config::from_pairs(pairs).expect("config");
        let denials = Arc::new(DeniedCounts::default());
        let streams = Arc::clone(base.runtime().streams());
        let writes = mcp_write_sessions(base.clone(), &config, Arc::clone(&denials), None);
        let sessions = mcp_sessions(base.clone(), &config, denials, None).expect("sessions");
        Self::start_with(change, |mcp| {
            let tools = SessionTools::new(sessions, &mcp.limits).with_streams(streams);
            Arc::new(if mcp.run_write {
                tools.with_writes(writes.expect("write sessions"), admin_only)
            } else {
                tools
            })
        })
        .await
    }

    async fn start_with(
        change: &[(&str, &str)],
        tools: impl FnOnce(&McpHttpConfig) -> Arc<dyn PrincipalTools>,
    ) -> Self {
        Self::start_tuned(change, tools, |_| {}).await
    }

    /// `tune` changes the routes before they are served.
    async fn start_tuned(
        change: &[(&str, &str)],
        tools: impl FnOnce(&McpHttpConfig) -> Arc<dyn PrincipalTools>,
        tune: impl FnOnce(&mut McpRoutes),
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let (admin, operator) = (secret(root, "a", ADMIN), secret(root, "o", OPERATOR));
        let auth_config = AuthConfig::from_settings([
            ("krishiv.auth.tokens.root.secret", admin.as_str()),
            ("krishiv.auth.tokens.root.principal", "root"),
            ("krishiv.auth.tokens.root.role", "admin"),
            ("krishiv.auth.tokens.ops.secret", operator.as_str()),
            ("krishiv.auth.tokens.ops.principal", "ann"),
            ("krishiv.auth.tokens.ops.role", "operator"),
            ("krishiv.auth.failureThrottle.maxFailures", "100"),
        ])
        .expect("auth config");
        let server_auth = Arc::new(ServerAuth::new(&auth_config).expect("server auth"));

        create_key_file(&root.join("key.pem")).expect("key");
        let key = root.join("key.pem").display().to_string();
        let revoked = root.join("revoked.json").display().to_string();
        let mut pairs = vec![
            ("krishiv.mcp.http.enabled", "true"),
            ("krishiv.mcp.audience", "krishiv:engine:test:mcp"),
            ("krishiv.mcp.revocation.file", revoked.as_str()),
            ("krishiv.mcp.issuer.enabled", "true"),
            ("krishiv.mcp.issuer.url", "https://engine.example.test/"),
            ("krishiv.mcp.issuer.keyFile", key.as_str()),
        ];
        pairs.extend_from_slice(change);
        let (config, _) = Config::from_pairs(pairs).expect("config");
        let mcp = McpHttpConfig::from_config(&config)
            .expect("MCP config")
            .expect("MCP is on");
        let auth =
            Arc::new(McpAuth::new(&mcp, &auth_config, Arc::clone(&server_auth)).expect("MCP auth"));
        let guard: Arc<dyn Guard> = Arc::new(SessionGuard::new(server_auth));
        let mut routes = McpRoutes::new(Arc::clone(&auth), guard, tools(&mcp), mcp.limits)
            .on_loopback(vec!["engine.example.test".to_owned()]);
        tune(&mut routes);

        let limits = HttpLimits::default();
        let app = with_limits(Router::new(), limits).merge(router(routes));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(serve_capped(
            listener,
            app,
            limits.max_connections,
            std::future::pending(),
        ));
        Self {
            addr,
            auth,
            _dir: dir,
        }
    }

    fn token(&self, principal: &str) -> String {
        self.token_as(principal, Role::Operator)
    }

    fn token_as(&self, principal: &str, role: Role) -> String {
        self.auth
            .mint("root", principal, role, None)
            .expect("mint")
            .token
    }

    async fn send(&self, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Reply {
        let mut request = format!("{method} {path} HTTP/1.1\r\n");
        if !headers.iter().any(|(name, _)| *name == "Host") {
            request.push_str("Host: localhost\r\n");
        }
        for (name, value) in headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        if !headers.iter().any(|(name, _)| *name == "Content-Length") {
            request.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        request.push_str(&format!("Connection: close\r\n\r\n{body}"));
        let mut stream = TcpStream::connect(self.addr).await.expect("connect");
        // The server may answer and close before it has read a body it refuses.
        let _ = stream.write_all(request.as_bytes()).await;
        let mut raw = Vec::new();
        let _ = stream.read_to_end(&mut raw).await;
        Reply::parse(&String::from_utf8_lossy(&raw))
    }

    /// One MCP request with `token`, plus `extra` headers.
    async fn mcp(&self, token: &str, method: &str, name: &str, extra: &[(&str, &str)]) -> Reply {
        self.rpc(token, method, name, &json!({}), extra).await
    }

    async fn rpc(
        &self,
        token: &str,
        method: &str,
        name: &str,
        arguments: &Value,
        extra: &[(&str, &str)],
    ) -> Reply {
        let bearer = format!("Bearer {token}");
        let mut params = json!({"_meta": {
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {},
        }});
        let mut headers = vec![
            ("Authorization", bearer.as_str()),
            ("Content-Type", "application/json"),
            ("Accept", "application/json, text/event-stream"),
            ("MCP-Protocol-Version", VERSION),
            ("Mcp-Method", method),
        ];
        if !name.is_empty() {
            params["name"] = json!(name);
            params["arguments"] = arguments.clone();
            headers.push(("Mcp-Name", name));
        }
        headers.extend_from_slice(extra);
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        self.send("POST", "/mcp", &headers, &body.to_string()).await
    }

    async fn call(&self, token: &str) -> Reply {
        self.mcp(token, "tools/call", "list_tables", &[]).await
    }

    /// The result of one tool, which the server must have answered with 200.
    async fn tool(&self, token: &str, name: &str, arguments: Value) -> Value {
        let reply = self.rpc(token, "tools/call", name, &arguments, &[]).await;
        assert_eq!(reply.status, 200, "{reply:?}");
        reply.json()["result"].clone()
    }

    async fn query(&self, token: &str, sql: &str) -> Value {
        self.tool(token, "run_query", json!({"sql": sql})).await
    }

    /// The text of the refusal of `sql`.
    async fn refusal(&self, token: &str, sql: &str) -> String {
        let result = self.query(token, sql).await;
        assert_eq!(result["isError"], true, "{sql}: {result}");
        result["content"][0]["text"].to_string()
    }

    /// One admin request with the static token `token`.
    async fn admin(&self, token: &str, path: &str, body: &Value) -> Reply {
        let bearer = format!("Bearer {token}");
        let headers = [
            ("Authorization", bearer.as_str()),
            ("Content-Type", "application/json"),
        ];
        self.send("POST", path, &headers, &body.to_string()).await
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Reply {
    status: u16,
    /// Lower-case names; without `date`.
    headers: Vec<(String, String)>,
    body: String,
}

impl Reply {
    fn parse(raw: &str) -> Self {
        let (head, body) = raw.split_once("\r\n\r\n").expect("a whole response");
        let mut lines = head.lines();
        let status = lines.next().and_then(|line| line.get(9..12));
        let headers = lines
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
            .filter(|(name, _)| name != "date")
            .collect();
        Self {
            status: status.and_then(|s| s.parse().ok()).expect("a status"),
            headers,
            body: body.to_owned(),
        }
    }

    fn header(&self, name: &str) -> Option<&str> {
        let found = self.headers.iter().find(|(header, _)| header == name);
        found.map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("a JSON body")
    }
}

#[tokio::test]
async fn a_good_token_lists_and_calls_tools_without_a_session() {
    let server = Server::start(&[]).await;
    let token = server.token("ann");
    let list = server.mcp(&token, "tools/list", "", &[]).await;
    assert_eq!(list.status, 200, "{list:?}");
    assert_eq!(list.header("mcp-session-id"), None);
    let tools = list.json()["result"]["tools"].clone();
    let names: Vec<&str> = (tools.as_array().expect("tools").iter())
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"run_query"), "{names:?}");
    assert!(names.contains(&"server_status"), "{names:?}");

    let call = server.call(&token).await;
    assert_eq!(call.status, 200, "{call:?}");
    assert_eq!(call.header("mcp-session-id"), None);
    let result = call.json()["result"].clone();
    assert_eq!(result["content"][0]["text"], "list_tables as ann");
}

/// rmcp's own client, as an agent host would use it.
#[tokio::test]
async fn an_mcp_client_discovers_lists_and_calls() {
    let server = Server::start(&[]).await;
    let connect = |token: String| {
        let config =
            StreamableHttpClientTransportConfig::with_uri(format!("http://{}/mcp", server.addr))
                .auth_header(token);
        let mode = ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        };
        ().serve_with_lifecycle(StreamableHttpClientTransport::from_config(config), mode)
    };
    let client = connect(server.token("ann")).await.expect("connect");
    let tools = client.list_all_tools().await.expect("tools");
    assert!(tools.iter().any(|tool| tool.name == "run_query"));
    let answer = (client
        .call_tool(CallToolRequestParams::new("list_tables"))
        .await)
        .expect("call");
    let answer = serde_json::to_value(&answer).expect("json");
    assert_eq!(answer["content"][0]["text"], "list_tables as ann");
    client.cancel().await.expect("close");

    assert!(connect("not-a-token".to_owned()).await.is_err());
}

#[tokio::test]
async fn every_token_problem_gets_the_same_bytes() {
    let server = Server::start(&[]).await;
    let good = server.token("ann");
    let (head, _) = good.rsplit_once('.').expect("a JWS");
    let forged = format!("{head}.{}", "A".repeat(86));
    let bearer = format!("Bearer {good}");
    let expected = server.send("POST", "/mcp", &[], "").await;
    assert_eq!(expected.status, 401);
    assert_eq!(expected.header("www-authenticate"), Some("Bearer"));
    assert_eq!(expected.body, "{\"error\":\"unauthorized\"}");

    // A static token of the server, a changed signature, no token and text that is no token.
    for token in [ADMIN, forged.as_str(), "", "x"] {
        assert_eq!(server.call(token).await, expected, "{token:?}");
    }
    // Correctly signed, but for another audience, or revoked.
    let key = server._dir.path().join("key.pem").display().to_string();
    let elsewhere = Server::start(&[
        ("krishiv.mcp.audience", "krishiv:engine:other:mcp"),
        ("krishiv.mcp.issuer.keyFile", &key),
    ])
    .await;
    let foreign = elsewhere.token("ann");
    assert_eq!(elsewhere.call(&foreign).await.status, 200);
    assert_eq!(server.call(&foreign).await, expected);
    let bob = server.token("bob");
    assert_eq!(server.call(&bob).await.status, 200);
    let revoke = json!({"principal": "bob"});
    let revoked = server.admin(ADMIN, REVOCATIONS, &revoke).await;
    assert_eq!(revoked.status, 200, "{revoked:?}");
    assert_eq!(server.call(&bob).await, expected);
    let twice = [
        ("Authorization", bearer.as_str()),
        ("Authorization", bearer.as_str()),
    ];
    assert_eq!(server.send("POST", "/mcp", &twice, "").await, expected);
    // Without a token nothing else is told: not the method, the origin or the size of the body.
    assert_eq!(server.send("GET", "/mcp", &[], "").await, expected);
    assert_eq!(server.send("DELETE", "/mcp", &[], "").await, expected);
    let origin = [("Origin", "https://evil.example")];
    assert_eq!(server.send("POST", "/mcp", &origin, "").await, expected);
    let large = [("Content-Length", "2097152")];
    assert_eq!(server.send("POST", "/mcp", &large, "").await.status, 401);
}

#[tokio::test]
async fn method_origin_body_and_host_are_checked() {
    let server = Server::start(&[]).await;
    let token = server.token("ann");
    let bearer = format!("Bearer {token}");
    let auth = ("Authorization", bearer.as_str());
    for method in ["GET", "DELETE"] {
        let reply = server.send(method, "/mcp", &[auth], "").await;
        assert_eq!(reply.status, 405, "{reply:?}");
        assert_eq!(reply.header("allow"), Some("POST"));
    }
    let origin = ("Origin", "http://localhost");
    let reply = server.mcp(&token, "tools/list", "", &[origin]).await;
    assert_eq!(reply.status, 403, "{reply:?}");

    let headers = [
        auth,
        ("Content-Type", "application/json"),
        ("Accept", "application/json, text/event-stream"),
    ];
    let body = " ".repeat(2 * 1024 * 1024);
    let reply = server.send("POST", "/mcp", &headers, &body).await;
    assert_eq!(reply.status, 413, "{reply:?}");

    let rebound = ("Host", "evil.example");
    // Before the token: no answer says whether a token was good to a page that rebinds a name.
    let reply = server.send("POST", "/mcp", &[rebound], "").await;
    assert_eq!(reply.status, 421, "{reply:?}");
    assert_eq!(
        server
            .mcp(&token, "tools/list", "", &[rebound])
            .await
            .status,
        421
    );
    let allowed = ("Host", "engine.example.test");
    assert_eq!(
        server
            .mcp(&token, "tools/list", "", &[allowed])
            .await
            .status,
        200
    );
}

#[tokio::test]
async fn two_tokens_of_a_principal_share_its_limit() {
    let server = Server::start(&[("krishiv.mcp.limits.perMinute", "2")]).await;
    let (first, second) = (server.token("ann"), server.token("ann"));
    assert_eq!(server.call(&first).await.status, 200);
    assert_eq!(server.call(&second).await.status, 200);
    let over = server.call(&first).await;
    assert_eq!(over.status, 429, "{over:?}");
    let wait: u64 = over
        .header("retry-after")
        .and_then(|seconds| seconds.parse().ok())
        .expect("Retry-After in seconds");
    assert!((1..=60).contains(&wait), "{wait}");
    // Another principal has its own.
    assert_eq!(server.call(&server.token("bo")).await.status, 200);
}

#[tokio::test]
async fn a_token_has_its_own_limit_under_its_principals() {
    let limits = [
        ("krishiv.mcp.limits.perToken", "1"),
        ("krishiv.mcp.limits.perMinute", "2"),
    ];
    let server = Server::start(&limits).await;
    let (first, second) = (server.token("ann"), server.token("ann"));
    assert_eq!(server.call(&first).await.status, 200);
    let over = server.call(&first).await;
    assert_eq!(over.status, 429, "{over:?}");
    assert!(over.header("retry-after").is_some(), "{over:?}");
    assert_eq!(server.call(&second).await.status, 200);
}

/// A client that goes away ends its call: the call is recorded as cancelled, and its place among the
/// principal's concurrent calls is free again.
#[tokio::test]
async fn a_call_ends_when_its_client_goes_away() {
    let (log, _guard) = Log::start();
    let tools = Arc::new(Blocks::default());
    let blocks = Arc::clone(&tools);
    let limits = [("krishiv.mcp.limits.concurrent", "1")];
    let server = Server::start_with(&limits, |_| blocks).await;
    let (first, second) = (server.token("ann"), server.token("ann"));
    {
        let sql = json!({"sql": "SELECT 1"});
        let blocked = server.rpc(&first, "tools/call", "run_query", &sql, &[]);
        tokio::pin!(blocked);
        tokio::select! {
            reply = &mut blocked => assert_eq!(reply.status, 0, "answered: {reply:?}"),
            () = tools.0.notified() => {}
        }
        // The one place is taken, for every token of the principal and for nobody else.
        assert_eq!(server.call(&second).await.status, 429);
        assert_eq!(server.call(&server.token("bo")).await.status, 200);
        assert_eq!(log.records("cancelled").len(), 0);
    }
    let freed = async {
        while server.call(&second).await.status != 200 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let freed = tokio::time::timeout(Duration::from_secs(20), freed).await;
    assert!(freed.is_ok(), "the call still holds its place");
    let cancelled = log.records("outcome=\"cancelled\"");
    assert_eq!(cancelled.len(), 1, "{cancelled:?}");
    assert!(cancelled[0].contains("tool=\"run_query\""), "{cancelled:?}");
}

#[test]
fn each_call_mint_and_revoke_leaves_one_record() {
    Log::run(each_call_mint_and_revoke_leaves_one_record_in);
}

async fn each_call_mint_and_revoke_leaves_one_record_in(log: Log) {
    let server = Server::start(&[("krishiv.mcp.limits.perMinute", "1")]).await;
    let body = json!({"principal": "ann"});
    let minted = server.admin(ADMIN, TOKENS, &body).await.json();
    let token = minted["token"].as_str().expect("token");
    let jti = minted["jti"].as_str().expect("jti");
    let sql = json!({"sql": "SELECT * FROM t WHERE name = 'a-secret-name'"});
    let run = server.rpc(token, "tools/call", "run_query", &sql, &[]);
    assert_eq!(run.await.status, 200);
    assert_eq!(server.call(token).await.status, 429);
    let revoke = json!({"jti": jti});
    let revoked = server.admin(ADMIN, REVOCATIONS, &revoke).await;
    assert_eq!(revoked.header("cache-control"), Some("no-store"));
    assert_eq!(server.call(token).await.status, 401);

    let calls = log.records("MCP tool call");
    assert_eq!(calls.len(), 2, "{calls:?}");
    for want in ["tool=\"run_query\"", "outcome=\"ok\"", "statement="] {
        assert!(calls[0].contains(want), "{want} in {calls:?}");
    }
    assert!(calls[1].contains("outcome=\"over_limit\""), "{calls:?}");
    let issued = log.records("MCP token issued");
    let revoked = log.records("MCP access revoked");
    let refused = log.records("MCP token refused");
    for records in [&issued, &revoked, &refused] {
        assert_eq!(records.len(), 1, "{records:?}");
    }
    for record in calls.iter().chain(&issued).chain(&revoked).chain(&refused) {
        assert!(record.contains(jti), "{jti} in {record}");
        assert!(!record.contains(token), "the token is in {record}");
        assert!(!record.contains("a-secret-name"), "{record}");
    }

    // An operator may do neither, and the attempt is on record.
    for (path, body) in [(TOKENS, &body), (REVOCATIONS, &revoke)] {
        assert_eq!(server.admin(OPERATOR, path, body).await.status, 403);
    }
    let denied = log.records("MCP token action denied");
    assert_eq!(denied.len(), 2, "{denied:?}");
    for want in [
        "principal=",
        "role=\"operator\"",
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
    ] {
        assert!(denied.iter().all(|r| r.contains(want)), "{denied:?}");
    }
}

#[tokio::test]
async fn an_admin_mints_a_token_and_revokes_it() {
    let server = Server::start(&[]).await;
    let body = json!({"principal": "ann", "role": "operator", "ttlSeconds": 300});
    let minted = server.admin(ADMIN, TOKENS, &body).await;
    assert_eq!(minted.status, 200, "{minted:?}");
    assert_eq!(minted.header("cache-control"), Some("no-store"));
    let minted = minted.json();
    let token = minted["token"].as_str().expect("token");
    assert_eq!(minted["role"], "operator");
    assert_eq!(server.call(token).await.status, 200);

    let revoked = server
        .admin(ADMIN, REVOCATIONS, &json!({"jti": minted["jti"]}))
        .await;
    assert_eq!(revoked.status, 200, "{revoked:?}");
    assert_eq!(server.call(token).await.status, 401);

    // A principal's entry refuses every token it has now, and nobody else's.
    let (ann, bo) = (server.token("ann"), server.token("bo"));
    assert_eq!(server.call(&ann).await.status, 200);
    let revoked = server
        .admin(ADMIN, REVOCATIONS, &json!({"principal": "ann"}))
        .await;
    assert_eq!(revoked.status, 200, "{revoked:?}");
    assert_eq!(server.call(&ann).await.status, 401);
    assert_eq!(server.call(&bo).await.status, 200);

    // A new token would be refused as well for now, so none is made.
    let early = server.admin(ADMIN, TOKENS, &body).await;
    assert_ne!(early.status, 200, "{early:?}");
    let text = early.json().to_string();
    assert!(text.contains("KRISHIV_ADMIN_PRECONDITION_FAILED"), "{text}");
}

#[tokio::test]
async fn only_an_admin_mints_or_revokes() {
    let server = Server::start(&[]).await;
    let mint = json!({"principal": "ann"});
    let revoke = json!({"principal": "ann"});
    let mcp = server.token("ann");
    for (path, body) in [(TOKENS, &mint), (REVOCATIONS, &revoke)] {
        assert_eq!(server.admin(OPERATOR, path, body).await.status, 403);
        // An MCP token is good at `/mcp` only.
        assert_eq!(server.admin(&mcp, path, body).await.status, 401);
        let json = [("Content-Type", "application/json")];
        assert_eq!(server.send("POST", path, &json, "{}").await.status, 401);
    }
    assert_eq!(server.call(&mcp).await.status, 200, "nothing was revoked");
}

#[tokio::test]
async fn a_bad_mint_or_revoke_request_is_refused() {
    let server = Server::start(&[]).await;
    for body in [
        json!({}),
        json!({"principal": ""}),
        json!({"principal": "ann", "role": "owner"}),
        json!({"principal": "ann", "ttlSeconds": 901}),
        json!({"principal": "ann", "ttl": 60}),
    ] {
        let reply = server.admin(ADMIN, TOKENS, &body).await;
        assert_eq!(reply.status, 400, "{body}: {reply:?}");
        assert!(reply.json()["error"]["message"].is_string());
    }
    for body in [json!({}), json!({"jti": "a", "principal": "b"})] {
        let reply = server.admin(ADMIN, REVOCATIONS, &body).await;
        assert_eq!(reply.status, 400, "{body}: {reply:?}");
    }
}

#[tokio::test]
async fn the_public_keys_need_no_token_and_hold_no_private_part() {
    let server = Server::start(&[]).await;
    let reply = server.send("GET", "/.well-known/jwks.json", &[], "").await;
    assert_eq!(reply.status, 200, "{reply:?}");
    let keys = reply.json()["keys"].clone();
    let key = &keys[0];
    assert_eq!(key["crv"], "P-256");
    assert!(key["kid"].is_string());
    assert!(key.get("d").is_none());
}

/// The server's own session: a table `t` of 100 rows and a user function `plus_one`.
async fn engine() -> (Session, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = dir.path().join("wh").display().to_string();
    let runtime = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", warehouse)
        .build()
        .expect("runtime");
    let base = Session::builder()
        .runtime(runtime)
        .build()
        .expect("session");
    for sql in [
        "CREATE TABLE t USING parquet AS SELECT id FROM range(100)",
        "CREATE FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1",
    ] {
        let frame = base.sql(sql).await.expect(sql);
        frame.collect().await.expect(sql);
    }
    (base, dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_role_of_the_token_decides_what_a_query_reads() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let count = "SELECT count(*) AS n FROM t";
    let result = server.query(&server.token("ann"), count).await;
    assert_ne!(result["isError"], true, "{result}");
    assert_eq!(result["structuredContent"]["rows"], json!([["100"]]));

    let viewer = server.token_as("vic", Role::Viewer);
    let tables = server.tool(&viewer, "list_tables", json!({})).await;
    assert_ne!(tables["isError"], true, "{tables}");
    let names = tables["content"][0]["text"].as_str().expect("text");
    let mut words = names.split(|c: char| !c.is_alphanumeric());
    assert!(words.any(|word| word == "t"), "{names}");
    let refusal = server.refusal(&viewer, count).await;
    for part in ["KRISHIV_INSUFFICIENT_PERMISSIONS", "42501"] {
        assert!(refusal.contains(part), "{refusal}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_reads_with_built_in_functions_run() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    // An admin's token writes no more than an operator's.
    for role in [Role::Operator, Role::Admin] {
        let token = server.token_as("ann", role);
        for sql in [
            "INSERT INTO t VALUES (1)",
            "DROP TABLE t",
            "CREATE TEMP VIEW v AS SELECT 1",
            "SET spark.sql.ansi.enabled=false",
            "SELECT plus_one(id) FROM t",
        ] {
            let text = server.refusal(&token, sql).await;
            assert!(
                text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
                "{sql}: {text}"
            );
        }
        // Two statements do not parse as one.
        let text = server.refusal(&token, "SELECT 1; DROP TABLE t").await;
        assert!(text.contains("PARSE_SYNTAX_ERROR"), "{text}");
        let left = server.query(&token, "SELECT count(*) FROM t").await;
        assert_eq!(left["structuredContent"]["rows"], json!([["100"]]));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_servers_environment_is_not_read() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let token = server.token("ann");
    let result = server.query(&token, "SELECT '${env:HOME}' AS home").await;
    assert_eq!(
        result["structuredContent"]["rows"],
        json!([["${env:HOME}"]]),
        "{result}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_over_the_limit_are_cut() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[("krishiv.mcp.limits.maxRows", "5")]).await;
    let token = server.token("ann");
    // Asking for more than the limit does not raise it.
    let arguments = json!({"sql": "SELECT id FROM t", "max_rows": 50});
    let result = server.tool(&token, "run_query", arguments).await;
    assert_ne!(result["isError"], true, "{result}");
    let answer = &result["structuredContent"];
    assert_eq!(answer["rows_shown"], 5, "{result}");
    assert_eq!(answer["status"], "row_cap", "{result}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_over_the_byte_limit_is_cut() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[("krishiv.mcp.limits.maxBytes", "2k")]).await;
    let token = server.token("ann");
    let arguments = json!({
        "sql": "SELECT repeat('x', 100) AS x FROM t",
        "max_bytes": 1_000_000,
    });
    let result = server.tool(&token, "run_query", arguments).await;
    assert_ne!(result["isError"], true, "{result}");
    let answer = &result["structuredContent"];
    assert_eq!(answer["status"], "truncated", "{result}");
    let shown = answer["rows_shown"].as_u64().expect("a count");
    assert!((1..100).contains(&shown), "{result}");
    let text = result["content"][0]["text"].as_str().expect("text");
    // The limit holds for the header and the rows; the notes around them (`-- ...`) come on top.
    let body = text.lines().filter(|line| !line.starts_with("--"));
    let bytes: usize = body.map(|line| line.len() + 1).sum();
    assert!(bytes <= 2 * 1024, "{bytes} bytes: {text}");
}

/// Few rows can still be many bytes: the statement stops before the server holds them all.
#[tokio::test(flavor = "multi_thread")]
async fn rows_too_wide_to_hold_stop_the_statement() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let token = server.token("ann");
    let wide = "SELECT repeat('x', 1000000) AS x FROM range(100)";
    for count_total in [false, true] {
        let arguments = json!({"sql": wide, "max_rows": 100, "count_total": count_total});
        let result = server.tool(&token, "run_query", arguments).await;
        let text = result["content"][0]["text"].to_string();
        let start: String = text.chars().take(600).collect();
        assert_eq!(
            result["isError"], true,
            "count_total {count_total}: {start}"
        );
        for part in ["KRISHIV_MCP_RESULT_TOO_WIDE", "54000"] {
            assert!(text.contains(part), "{start}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_over_the_time_limit_is_cancelled() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[("krishiv.mcp.limits.timeout", "1s")]).await;
    let token = server.token("ann");
    let slow =
        "SELECT sum(hash(a.id, b.id)) AS n FROM range(10000000) a CROSS JOIN range(10000000) b";
    let arguments = json!({"sql": slow, "allow_heavy": true, "max_seconds": 600});
    let result = server.tool(&token, "run_query", arguments);
    let result = tokio::time::timeout(Duration::from_secs(25), result).await;
    let result = result.expect("an answer soon after the limit");
    // It asked for 600 s; the server's 1 s stopped it, before the sum had a row.
    let answer = &result["structuredContent"];
    assert_eq!(answer["status"], "time_cap", "{result}");
    assert_eq!(answer["rows_shown"], 0, "{result}");
}

#[test]
fn a_query_over_the_cost_limit_is_not_run() {
    let runtime = tokio::runtime::Builder::new_multi_thread();
    Log::run_on(runtime, a_query_over_the_cost_limit_is_not_run_in);
}

async fn a_query_over_the_cost_limit_is_not_run_in(log: Log) {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[("krishiv.mcp.limits.maxCost", "1")]).await;
    let token = server.token("ann");
    let read = "SELECT id FROM t";
    let immediate = "EXECUTE IMMEDIATE 'SELECT id FROM t'";
    for (sql, heavy) in [
        (read, false),
        (read, true),
        (immediate, false),
        (immediate, true),
    ] {
        let arguments = json!({"sql": sql, "allow_heavy": heavy});
        let result = server.tool(&token, "run_query", arguments).await;
        assert_eq!(result["isError"], true, "{result}");
        let text = result["content"][0]["text"].to_string();
        assert!(text.contains("KRISHIV_MCP_COST_LIMIT"), "{text}");
    }
    let calls = log.records("MCP tool call");
    assert_eq!(calls.len(), 4, "{calls:?}");
    for call in &calls {
        assert!(call.contains("outcome=\"not_run\""), "{call}");
        assert!(call.contains("KRISHIV_MCP_COST_LIMIT"), "{call}");
    }
    // Its plan is still shown: that reads nothing.
    let arguments = json!({"sql": "SELECT id FROM t"});
    let plan = server.tool(&token, "explain", arguments).await;
    assert_ne!(plan["isError"], true, "{plan}");
}

/// A caller that never sends the rest of its body does not hold the connection for ever.
#[tokio::test]
async fn a_mint_or_revoke_that_stalls_is_ended() {
    let limits = HttpLimits {
        request_timeout: Duration::from_millis(200),
        ..HttpLimits::default()
    };
    let server = Server::start_tuned(&[], |_| Arc::new(WhoAmI), |r| r.admin_limits = limits).await;
    let admin = format!("Bearer {ADMIN}");
    let headers = [
        ("Authorization", admin.as_str()),
        ("Content-Type", "application/json"),
        ("Content-Length", "100"),
    ];
    for path in [TOKENS, REVOCATIONS] {
        let reply = server.send("POST", path, &headers, "{");
        let reply = tokio::time::timeout(Duration::from_secs(20), reply).await;
        assert_eq!(reply.expect("an answer").status, 408, "{path}");
    }
}

#[test]
fn a_call_that_names_no_tool_leaves_a_record() {
    Log::run(a_call_that_names_no_tool_leaves_a_record_in);
}

async fn a_call_that_names_no_tool_leaves_a_record_in(log: Log) {
    let server = Server::start(&[]).await;
    let token = server.token("ann");
    let arguments = json!({});
    let _ = server
        .rpc(&token, "tools/call", "drop_everything", &arguments, &[])
        .await;
    let calls = log.records("MCP tool call");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains("outcome=\"unknown_tool\""), "{calls:?}");
    assert!(!calls[0].contains("drop_everything"), "{calls:?}");
}

/// rmcp's own client over the engine's tables, as a viewer, who may see a table but not its rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_lists_and_reads_tables_as_resources() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let config =
        StreamableHttpClientTransportConfig::with_uri(format!("http://{}/mcp", server.addr))
            .auth_header(server.token_as("vic", Role::Viewer));
    let mode = ClientLifecycleMode::Discover {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
    };
    let client =
        ().serve_with_lifecycle(StreamableHttpClientTransport::from_config(config), mode)
            .await
            .expect("connect");

    let resources = client.list_all_resources().await.expect("resources");
    let uri = "krishiv://tables/default/t";
    assert!(resources.iter().any(|r| r.uri == uri), "{resources:?}");
    let templates = client.list_all_resource_templates().await;
    assert_eq!(templates.expect("templates").len(), 3);

    let read = client
        .read_resource(ReadResourceRequestParams::new(uri))
        .await
        .expect("read");
    let read = serde_json::to_value(&read).expect("json");
    let contents = &read["contents"][0];
    let text = contents["text"].as_str().expect("text");
    assert!(text.contains("id"), "{text}");
    assert_eq!(contents["_meta"]["x-untrusted"], true);

    // A missing table and a URI of no table get the same answer.
    for uri in ["krishiv://tables/default/none", "krishiv://tables/"] {
        let read = client
            .read_resource(ReadResourceRequestParams::new(uri))
            .await;
        let error = read.expect_err(uri).to_string();
        assert!(error.contains("resource not found"), "{error}");
    }
    client.cancel().await.expect("close");
}

#[tokio::test]
async fn resources_need_a_token() {
    let server = Server::start(&[]).await;
    for method in [
        "resources/list",
        "resources/templates/list",
        "resources/read",
    ] {
        let reply = server.rpc("not-a-token", method, "", &json!({}), &[]).await;
        assert_eq!(reply.status, 401, "{method}: {reply:?}");
    }
}

#[test]
fn resource_requests_leave_records() {
    Log::run(resource_requests_leave_records_in);
}

async fn resource_requests_leave_records_in(log: Log) {
    let server = Server::start(&[]).await;
    let config =
        StreamableHttpClientTransportConfig::with_uri(format!("http://{}/mcp", server.addr))
            .auth_header(server.token("ann"));
    let mode = ClientLifecycleMode::Discover {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
    };
    let client =
        ().serve_with_lifecycle(StreamableHttpClientTransport::from_config(config), mode)
            .await
            .expect("connect");
    let _ = client.list_all_resources().await;
    for uri in ["krishiv://tables/t", "file:///etc/passwd"] {
        let _ = client
            .read_resource(ReadResourceRequestParams::new(uri))
            .await;
    }
    client.cancel().await.expect("close");
    let calls = log.records("MCP tool call");
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert!(calls[0].contains("list_tables"), "{calls:?}");
    assert!(calls[1].contains("describe_table"), "{calls:?}");
    assert!(calls[2].contains("outcome=\"unknown_tool\""), "{calls:?}");
    assert!(!calls[2].contains("passwd"), "{calls:?}");
}

/// As documented: a plan without an estimate has no cost to compare, so only the other limits hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_without_an_estimate_runs_under_a_cost_limit() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[("krishiv.mcp.limits.maxCost", "1")]).await;
    let result = server.query(&server.token("ann"), "SELECT 1 AS one").await;
    assert_ne!(result["isError"], true, "{result}");
    assert_eq!(result["structuredContent"]["rows"], json!([["1"]]));
}

/// A read-only session reads tables, never a file by its path: not even under a root that a SQL
/// session of the same server may read.
#[tokio::test(flavor = "multi_thread")]
async fn no_file_is_read_by_its_path() {
    let (base, dir) = engine().await;
    let (open, closed) = (dir.path().join("open"), dir.path().join("closed"));
    for path in [&open, &closed] {
        std::fs::create_dir(path).expect("create");
        std::fs::write(path.join("a.csv"), "4711\n").expect("write");
    }
    let root = open.display().to_string();
    let server = Server::over(&base, &[("krishiv.io.local.allowedRoots", &root)]).await;
    let read = |path: &std::path::Path| format!("SELECT * FROM csv.`{}/a.csv`", path.display());
    let files = |path: &std::path::Path| format!("SELECT * FROM csv.`{}`", path.display());
    for role in [Role::Operator, Role::Admin] {
        let token = server.token_as("ann", role);
        for sql in [
            read(&open),
            files(&open),
            read(&closed),
            files(&closed),
            read(&open.join("../closed")),
        ] {
            let text = server.refusal(&token, &sql).await;
            assert!(
                text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
                "{sql}: {text}"
            );
            assert!(!text.contains("4711"), "{sql}: {text}");
        }
    }
}

/// The factory of a declared catalog no test opens.
#[derive(Debug)]
struct Unopened;

impl CatalogFactory for Unopened {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        _: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Err(KrishivCatalogFailure {
            catalog: decl.name.clone(),
            reason: "test".to_owned(),
            relation_name: "the catalog".to_owned(),
        }
        .into())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_catalogs_a_caller_may_see_are_listed() {
    let catalogs = CatalogSetup::new(DeclMode::Server)
        .factory(Arc::new(Unopened))
        .setting("krishiv.catalog.lake.type", "memory")
        .setting("krishiv.catalog.other.type", "memory")
        .setting("krishiv.catalog.other.tenants", "acme");
    let runtime = EngineRuntime::builder()
        .catalogs(catalogs)
        .build()
        .expect("runtime");
    let base = Session::builder()
        .runtime(runtime)
        .build()
        .expect("session");
    let server = Server::over(&base, &[]).await;
    let token = server.token("ann");
    let listed = server.tool(&token, "list_catalogs", json!({})).await;
    assert_eq!(
        listed["structuredContent"]["catalogs"],
        json!(["lake", "spark_catalog", "system"]),
        "{listed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_history_is_its_callers_own() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let (ann, bob) = (server.token("ann"), server.token("bob"));
    let ran = server.query(&ann, "SELECT 4711 AS mark").await;
    let token = server.token("ann");
    let own = server.tool(&token, "query_history", json!({}));
    assert!(own.await.to_string().contains("4711"));
    let other = server.tool(&bob, "query_history", json!({})).await;
    assert_ne!(other["isError"], true, "{other}");
    assert!(!other.to_string().contains("4711"), "{other}");

    // Nor is the statement run again for another caller who names its id.
    let id = json!({"query_id": ran["structuredContent"]["query_id"]});
    let profile = server.tool(&ann, "get_query_profile", id.clone()).await;
    assert_ne!(profile["isError"], true, "{profile}");
    let refused = server.tool(&bob, "get_query_profile", id).await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert!(!refused.to_string().contains("4711"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_sees_only_its_own_streams() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[]).await;
    let (ann, bob) = (server.token("ann"), server.token("bob"));
    let ids = async |token: &str| {
        let result = server.tool(token, "stream_status", json!({})).await;
        assert_eq!(result["structuredContent"]["status"], "ok", "{result}");
        let streams = result["structuredContent"]["streams"].as_array();
        let streams = streams.expect("streams").iter();
        streams.map(|s| s["stream_id"].clone()).collect::<Vec<_>>()
    };
    assert!(ids(&ann).await.is_empty());

    // Streams that start after a caller's first call are seen by its next one.
    for (id, owner) in [("s-ann", "ann"), ("s-bob", "bob")] {
        let owner = Principal::new(owner, PrincipalKind::User);
        let stream = StreamInfo::new(id, &owner, 1_000, DeliveryGuarantee::AtLeastOnce);
        base.runtime().streams().upsert(stream);
    }
    assert_eq!(ids(&ann).await, ["s-ann"]);
    assert_eq!(ids(&bob).await, ["s-bob"]);
    let admin = server.token_as("root", Role::Admin);
    assert!(ids(&admin).await.is_empty());

    // Another caller's stream is answered as one that does not exist.
    let mut refusals = Vec::new();
    for id in ["s-bob", "s-none"] {
        let refused = server.tool(&ann, "stream_status", json!({"dataset": id}));
        let refused = refused.await;
        assert_eq!(refused["isError"], true, "{refused}");
        refusals.push(refused.to_string().replace(id, "ID"));
    }
    assert_eq!(refusals[0], refusals[1]);

    let views = server.tool(&ann, "mv_status", json!({})).await;
    assert_eq!(
        views["structuredContent"]["status"], "materialized_views_not_served",
        "{views}"
    );
}

const WRITES: (&str, &str) = ("krishiv.mcp.http.writeTools", "run_write");

/// The hints of `run_write` in the tool list of `token`, if it is listed.
async fn write_hints(server: &Server, token: &str) -> Option<Value> {
    let list = server.mcp(token, "tools/list", "", &[]).await.json();
    let tools = list["result"]["tools"].as_array().expect("tools").clone();
    let tool = tools.into_iter().find(|tool| tool["name"] == "run_write");
    tool.map(|tool| tool["annotations"].clone())
}

/// The confirmation token of a plan of `sql`.
async fn plan(server: &Server, token: &str, sql: &str) -> String {
    let result = server.tool(token, "run_write", json!({"sql": sql})).await;
    assert_ne!(result["isError"], true, "{sql}: {result}");
    let plan = &result["structuredContent"];
    assert_ne!(plan["plan"], "", "{sql}");
    plan["confirm_token"].as_str().expect("a token").to_owned()
}

/// Whether a confirmed call wrote, and its text.
async fn confirm(server: &Server, token: &str, sql: &str, confirm: &str) -> (bool, String) {
    let args = json!({"sql": sql, "confirm_token": confirm});
    let result = server.tool(token, "run_write", args).await;
    let text = result["content"][0]["text"].as_str().expect("text");
    (result["isError"] != true, text.to_owned())
}

/// The text that refuses `sql`: what its plan does not refuse, the confirmed run must.
async fn write_refusal(server: &Server, token: &str, sql: &str) -> String {
    let result = server.tool(token, "run_write", json!({"sql": sql})).await;
    let Some(plan) = result["structuredContent"]["confirm_token"].as_str() else {
        assert_eq!(result["isError"], true, "{sql}: {result}");
        let text = result["content"][0]["text"].as_str();
        return text.expect("text").to_owned();
    };
    let (wrote, text) = confirm(server, token, sql, plan).await;
    assert!(!wrote, "{sql}: {text}");
    text
}

/// `count(*)` of a table, as its text.
async fn count(server: &Server, token: &str, table: &str) -> Value {
    let sql = format!("SELECT count(*) AS n FROM {table}");
    server.query(token, &sql).await["structuredContent"]["rows"][0][0].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_write_tool_exists_only_when_turned_on_and_for_an_administrator() {
    let (base, _dir) = engine().await;
    let args = json!({"sql": "INSERT INTO t SELECT 1"});

    let off = Server::over(&base, &[]).await;
    let root = off.token_as("root", Role::Admin);
    assert_eq!(write_hints(&off, &root).await, None);
    let reply = off.rpc(&root, "tools/call", "run_write", &args, &[]).await;
    assert_eq!(reply.json()["error"]["message"], "tool not found");

    let on = Server::over(&base, &[WRITES]).await;
    let hints = write_hints(&on, &on.token_as("root", Role::Admin)).await;
    let hints = hints.expect("listed");
    assert_eq!(hints["readOnlyHint"], false);
    assert_eq!(hints["destructiveHint"], true);
    for role in [Role::Viewer, Role::Operator] {
        let token = on.token_as("ann", role);
        assert_eq!(write_hints(&on, &token).await, None, "{role:?}");
        let reply = on.rpc(&token, "tools/call", "run_write", &args, &[]).await;
        assert_eq!(
            reply.json()["error"]["message"],
            "tool not found",
            "{role:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_runs_once_and_only_after_its_plan_is_confirmed() {
    let (base, _dir) = engine().await;
    let server = Server::over(&base, &[WRITES]).await;
    let root = server.token_as("root", Role::Admin);

    let insert = "INSERT INTO t SELECT id FROM range(5)";
    let token = plan(&server, &root, insert).await;
    assert_eq!(
        count(&server, &root, "t").await,
        "100",
        "a plan writes nothing"
    );
    let (wrote, text) = confirm(&server, &root, insert, &token).await;
    assert!(wrote, "{text}");
    assert_eq!(count(&server, &root, "t").await, "105");
    let (wrote, text) = confirm(&server, &root, insert, &token).await;
    assert!(!wrote && text.contains("confirm_token"), "{text}");

    let ctas = "CREATE TABLE u AS SELECT id FROM t WHERE id < 5";
    let token = plan(&server, &root, ctas).await;
    let tables = server.tool(&root, "list_tables", json!({})).await;
    assert!(!tables.to_string().contains("default.u"), "{tables}");
    let (wrote, text) = confirm(&server, &root, ctas, &token).await;
    assert!(wrote, "{text}");
    assert_eq!(count(&server, &root, "u").await, "10");

    // Another statement, another caller and a made-up token.
    let token = plan(&server, &root, insert).await;
    assert!(
        !confirm(&server, &root, "INSERT INTO t SELECT 7", &token)
            .await
            .0
    );
    let token = plan(&server, &root, insert).await;
    let other = server.token_as("eve", Role::Admin);
    assert!(!confirm(&server, &other, insert, &token).await.0);
    assert!(!confirm(&server, &root, insert, "0123").await.0);
    assert_eq!(count(&server, &root, "t").await, "105");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_write_tool_takes_no_other_statement_path_or_user_function() {
    let (base, dir) = engine().await;
    let server = Server::over(&base, &[WRITES]).await;
    let root = server.token_as("root", Role::Admin);
    let path = dir.path().join("out").display().to_string();
    for sql in [
        "SELECT 1",
        "DROP TABLE t",
        "DELETE FROM t",
        "INSERT OVERWRITE t SELECT 1",
        "CREATE OR REPLACE TABLE t AS SELECT 1 AS id",
        "MERGE INTO t USING t s ON t.id = s.id WHEN MATCHED THEN DELETE",
    ] {
        let result = server.tool(&root, "run_write", json!({"sql": sql})).await;
        assert_eq!(result["isError"], true, "{sql}: {result}");
        let text = result.to_string();
        assert!(text.contains("run_write takes one INSERT"), "{sql}: {text}");
    }
    let no_paths = "KRISHIV_SESSION_MODE_NOT_ALLOWED";
    for (sql, class) in [
        (
            format!("INSERT INTO parquet.`{path}` SELECT 1"),
            "TABLE_OR_VIEW_NOT_FOUND",
        ),
        (
            format!("CREATE TABLE v USING parquet OPTIONS (path '{path}') AS SELECT 1 AS id"),
            no_paths,
        ),
        (
            format!("INSERT INTO t SELECT id FROM parquet.`{path}`"),
            no_paths,
        ),
        (
            "INSERT INTO t SELECT plus_one(id) FROM t".to_owned(),
            "calls the user function plus_one",
        ),
    ] {
        let text = write_refusal(&server, &root, &sql).await;
        assert!(text.contains(class), "{sql}: {text}");
    }
    assert_eq!(count(&server, &root, "t").await, "100");
    assert!(!dir.path().join("out").exists());
    // The read tool stays one.
    let text = server.refusal(&root, "INSERT INTO t SELECT 1").await;
    assert!(text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_without_the_privilege_writes_nothing() {
    let (base, _dir) = engine().await;
    // Everyone sees the tool here, so the caller's access policy is what refuses.
    let server = Server::over_for(&base, &[WRITES], false).await;
    let viewer = server.token_as("vic", Role::Viewer);
    assert!(write_hints(&server, &viewer).await.is_some());
    for sql in [
        "INSERT INTO t VALUES (1)",
        "CREATE TABLE w AS SELECT 1 AS id",
    ] {
        let text = write_refusal(&server, &viewer, sql).await;
        assert!(
            text.contains("KRISHIV_INSUFFICIENT_PERMISSIONS"),
            "{sql}: {text}"
        );
    }
    let root = server.token_as("root", Role::Admin);
    assert_eq!(count(&server, &root, "t").await, "100");
}
