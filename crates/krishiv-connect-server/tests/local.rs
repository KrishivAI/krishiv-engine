// SPDX-License-Identifier: Apache-2.0
//! The embedded Connect server (P3-T016): start and stop leave nothing behind, the listener is
//! loopback only, and a connection without the per-start token is refused.
#![cfg(target_os = "linux")]
#![expect(clippy::expect_used, reason = "integration tests")]

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;

use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect_server::{LocalServer, ProfileChoice};
use krishiv_session::Session;
use tonic::Code;
use tonic::transport::Channel;

const SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d11";

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("task dir")
        .count()
}

/// The thread count once it has not changed for 300 ms.
fn quiesced_threads() -> usize {
    let mut last = threads();
    let mut since = std::time::Instant::now();
    while since.elapsed() < std::time::Duration::from_millis(300) {
        std::thread::sleep(std::time::Duration::from_millis(20));
        let now = threads();
        if now != last {
            last = now;
            since = std::time::Instant::now();
        }
    }
    last
}

/// Waits (at most 10 s) for the thread count to fall to `expected`. `stop()` joins the server's
/// own thread; the engine's compute and I/O pools are released with `shutdown_background`, so
/// their threads leave within moments of it.
fn assert_threads_settle(expected: usize, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while threads() > expected && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(threads(), expected, "{what}");
}

async fn config_rpc(addr: SocketAddr, token: Option<&str>) -> Result<(), tonic::Status> {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let mut request = tonic::Request::new(pb::ConfigRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext::default()),
        operation: Some(pb::config_request::Operation {
            op_type: Some(pb::config_request::operation::OpType::GetAll(
                pb::config_request::GetAll::default(),
            )),
        }),
        ..Default::default()
    });
    if let Some(t) = token {
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {t}").parse().expect("ascii"),
        );
    }
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.expect("ready");
    grpc.unary(
        request,
        "/spark.connect.SparkConnectService/Config"
            .parse()
            .expect("path"),
        tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
    )
    .await
    .map(|_| ())
}

#[test]
fn start_stop_100_times_leaves_no_port_and_no_thread() {
    // One start first: lazily created process-wide threads (allocator, runtimes) exist after it.
    let mut warm = LocalServer::start(Session::new().expect("session")).expect("start");
    warm.stop().expect("stop");
    let before = quiesced_threads();
    for _ in 0..100 {
        let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
        assert!(server.is_running());
        let addr = server.addr();
        server.stop().expect("stop");
        assert!(!server.is_running());
        server.stop().expect("a second stop is a no-op");
        // The port-in-use check, right after the stop: a sibling test of this binary may take
        // the same ephemeral port later, so a check after the loop could meet its listener.
        drop(TcpListener::bind(addr).unwrap_or_else(|e| panic!("{addr} is still bound: {e}")));
    }
    assert_threads_settle(before, "a server thread outlived stop()");
}

#[test]
fn dropping_a_server_stops_it() {
    // One start first: lazily created process-wide threads (allocator, runtimes, the Delta log
    // pool of a build with the `delta` feature) exist after it and are not the server's.
    let mut warm = LocalServer::start(Session::new().expect("session")).expect("start");
    warm.stop().expect("stop");
    let before = quiesced_threads();
    let addr = {
        let server = LocalServer::start(Session::new().expect("session")).expect("start");
        server.addr()
    };
    TcpListener::bind(addr).expect("the port is free after drop");
    assert_threads_settle(before, "a server thread outlived drop");
}

#[test]
fn binds_loopback_only_and_the_string_names_the_port_and_token() {
    let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
    assert!(server.addr().ip().is_loopback());
    assert_eq!(server.addr().ip(), Ipv4Addr::LOCALHOST);
    let s = server.connection_string();
    assert_eq!(
        s,
        format!(
            "sc://localhost:{}/;token={}",
            server.addr().port(),
            server.token()
        )
    );
    assert_eq!(server.token().len(), 64);
    // Another start has another token and port.
    let mut other = LocalServer::start(Session::new().expect("session")).expect("start");
    assert_ne!(server.token(), other.token());
    assert_ne!(server.addr(), other.addr());
    other.stop().expect("stop");
    server.stop().expect("stop");
}

fn has_ipv6_loopback() -> bool {
    TcpListener::bind("[::1]:0").is_ok()
}

/// `localhost` may resolve to `::1` first: nobody else may be able to hold `[::1]:<port>` and
/// receive the token a client sends there.
#[test]
fn the_ipv6_loopback_of_the_port_is_ours_too() {
    if !has_ipv6_loopback() {
        eprintln!("SKIPPED: this host has no IPv6 loopback");
        return;
    }
    let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
    let port = server.addr().port();
    assert!(
        TcpListener::bind(("::1", port)).is_err(),
        "[::1]:{port} is bindable by another process while the server runs"
    );
    assert!(server.addrs().iter().all(|a| a.ip().is_loopback()));
    assert!(server.addrs().iter().any(SocketAddr::is_ipv6));
    server.stop().expect("stop");
    TcpListener::bind(("::1", port)).expect("[::1] is free after stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_token_works_over_the_ipv6_loopback() {
    if !has_ipv6_loopback() {
        eprintln!("SKIPPED: this host has no IPv6 loopback");
        return;
    }
    let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
    let v6 = server
        .addrs()
        .into_iter()
        .find(SocketAddr::is_ipv6)
        .expect("v6");
    let token = server.token().to_owned();
    let status = config_rpc(v6, None).await.expect_err("no token");
    assert_eq!(status.code(), Code::Unauthenticated);
    config_rpc(v6, Some(&token)).await.expect("token");
    tokio::task::spawn_blocking(move || server.stop().expect("stop"))
        .await
        .expect("join");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_without_the_token_is_refused() {
    let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
    let addr = server.addr();
    let token = server.token().to_owned();
    let no_token = config_rpc(addr, None).await.expect_err("no token");
    assert_eq!(no_token.code(), Code::Unauthenticated);
    let wrong = config_rpc(addr, Some(&"0".repeat(64)))
        .await
        .expect_err("wrong token");
    assert_eq!(wrong.code(), Code::Unauthenticated);
    config_rpc(addr, Some(&token))
        .await
        .expect("the token is accepted");
    // The token of another start is not this server's.
    let mut other = LocalServer::start(Session::new().expect("session")).expect("start");
    let foreign = config_rpc(addr, Some(other.token()))
        .await
        .expect_err("foreign token");
    assert_eq!(foreign.code(), Code::Unauthenticated);
    other.stop().expect("stop");
    tokio::task::spawn_blocking(move || server.stop().expect("stop"))
        .await
        .expect("join");
}

/// Every local client has the peer address 127.0.0.1: wrong tokens from another process must not
/// lock the owner out (the default failure throttle would after 20).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_tokens_never_lock_the_owner_out() {
    let mut server = LocalServer::start(Session::new().expect("session")).expect("start");
    let addr = server.addr();
    let token = server.token().to_owned();
    for _ in 0..25 {
        let wrong = config_rpc(addr, Some(&"0".repeat(64)))
            .await
            .expect_err("wrong token");
        assert_eq!(wrong.code(), Code::Unauthenticated);
    }
    config_rpc(addr, Some(&token))
        .await
        .expect("the right token still works after 25 wrong ones");
    tokio::task::spawn_blocking(move || server.stop().expect("stop"))
        .await
        .expect("join");
}

/// A host that runs nothing: only its presence is under test.
#[derive(Debug)]
struct NoHost;

#[derive(Debug)]
struct NoRuntime;

impl krishiv_exec::python_eval::UdfRuntime for NoRuntime {
    fn prepare(
        &self,
        spec: &krishiv_exec::python_eval::UdfCallSpec,
    ) -> krishiv_exec::Result<std::sync::Arc<dyn krishiv_exec::python_eval::PreparedUdf>> {
        Err(krishiv_common::error::KrishivUdfNotAvailable {
            name: spec.name.clone(),
            version: spec.version.to_string(),
        }
        .into())
    }
}

impl krishiv_connect_server::SessionUdfRuntime for NoRuntime {
    fn register(&self, _: &str, _: u32, _: &krishiv_connect::translate::PythonUdf) {}
    fn release(&self) {}
}

impl krishiv_connect_server::UdfHost for NoHost {
    fn session_runtime(
        &self,
        _: &str,
        _: Option<&str>,
        _: bool,
        _: &str,
        _: krishiv_connect_server::RunnerConf,
    ) -> std::sync::Arc<dyn krishiv_connect_server::SessionUdfRuntime> {
        std::sync::Arc::new(NoRuntime)
    }
}

#[test]
fn a_local_server_starts_with_a_udf_host_and_stops() {
    let mut server = LocalServer::start_with_udf_host(
        Session::new().expect("session"),
        std::sync::Arc::new(NoHost),
    )
    .expect("start");
    assert!(server.is_running());
    server.stop().expect("stop");
    assert!(!server.is_running());
}

/// The value of the setting `key` over the Config RPC.
async fn config_get(addr: SocketAddr, token: &str, key: &str) -> String {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let mut request = tonic::Request::new(pb::ConfigRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext::default()),
        operation: Some(pb::config_request::Operation {
            op_type: Some(pb::config_request::operation::OpType::Get(
                pb::config_request::Get {
                    keys: vec![key.to_owned()],
                },
            )),
        }),
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.expect("ready");
    let response = grpc
        .unary(
            request,
            "/spark.connect.SparkConnectService/Config"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ConfigRequest, pb::ConfigResponse>::default(),
        )
        .await
        .expect("config")
        .into_inner();
    response
        .pairs
        .into_iter()
        .find(|p| p.key == key)
        .and_then(|p| p.value)
        .expect("the key has a value")
}

/// QA3-18: `krishiv.connect.sparkProfile` of `start_local` reaches the sessions: a pinned release
/// line gives that release's ANSI default (3.5: off, 4.x: on); `auto` and no value keep the base session's.
#[test]
fn a_pinned_spark_profile_sets_the_sessions_ansi_default() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    for (line, ansi) in [("3.5", "false"), ("4.0", "true"), ("4.3", "true")] {
        let choice = ProfileChoice::parse(line).expect("a release line");
        let ProfileChoice::Pinned(profile) = choice else {
            panic!("{line} pins a profile");
        };
        // The base session has the other ANSI default, so a start that ignored the choice
        // (the base session's profile) would give the wrong answer.
        let ProfileChoice::Pinned(other) =
            ProfileChoice::parse(if ansi == "false" { "4.3" } else { "3.5" }).expect("a line")
        else {
            panic!("a release line pins a profile");
        };
        let _ = profile;
        let base = Session::builder().profile(other).build().expect("session");
        let mut server = LocalServer::start_with_profile(base, None, choice).expect("start");
        let got = runtime.block_on(config_get(
            server.addr(),
            server.token(),
            "spark.sql.ansi.enabled",
        ));
        assert_eq!(got, ansi, "profile {line}");
        server.stop().expect("stop");
    }
}

/// What the client and the source of [`a_source_that_plans_slowly_leaves_the_server_answering`] tell each other.
#[derive(Debug)]
struct SlowPlan {
    entered: std::sync::mpsc::Sender<()>,
    go_on: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl krishiv_session::SourcePlanner for SlowPlan {
    fn plan(
        &self,
        filters: &[krishiv_exec::SourceFilter],
    ) -> Result<krishiv_session::PlannedRead, krishiv_common::error::KrishivError> {
        let _ = self.entered.send(());
        // Ends by itself, so a server that does stall fails the test and does not hang it.
        if let Ok(go_on) = self.go_on.lock() {
            let _ = go_on.recv_timeout(std::time::Duration::from_secs(30));
        }
        Ok(krishiv_session::PlannedRead {
            pushed: vec![false; filters.len()],
            read: krishiv_session::SourceRead::Partitions(Arc::new(Empty)),
        })
    }
}

/// A read without rows.
struct Empty;

impl krishiv_session::PartitionedSource for Empty {
    fn plan(
        &self,
    ) -> Result<Arc<dyn krishiv_session::PlannedPartitions>, krishiv_common::error::KrishivError>
    {
        Ok(Arc::new(Self))
    }
}

impl krishiv_session::PlannedPartitions for Empty {
    fn count(&self) -> usize {
        1
    }

    fn open(
        &self,
        _: usize,
    ) -> Result<krishiv_session::PartitionBatches, krishiv_common::error::KrishivError> {
        Ok(Box::new(std::iter::empty()))
    }
}

/// A host whose every data source is planned by one [`SlowPlan`].
#[derive(Debug, Clone)]
struct SlowHost(Arc<SlowPlan>);

impl krishiv_exec::python_eval::UdfRuntime for SlowHost {
    fn prepare(
        &self,
        spec: &krishiv_exec::python_eval::UdfCallSpec,
    ) -> krishiv_exec::Result<Arc<dyn krishiv_exec::python_eval::PreparedUdf>> {
        NoRuntime.prepare(spec)
    }
}

impl krishiv_connect_server::SessionUdfRuntime for SlowHost {
    fn register(&self, _: &str, _: u32, _: &krishiv_connect::translate::PythonUdf) {}
    fn release(&self) {}
    fn load_source(
        &self,
        _: &krishiv_connect_server::RegisteredSource,
        _: krishiv_connect_server::SourceSpec,
    ) -> futures::future::BoxFuture<
        'static,
        Result<krishiv_connect_server::LoadedSource, krishiv_common::error::KrishivError>,
    > {
        let planner = Arc::clone(&self.0);
        Box::pin(async move {
            Ok(krishiv_connect_server::LoadedSource {
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "s",
                    arrow_schema::DataType::Utf8,
                    true,
                )])),
                source: krishiv_session::SourceRead::Partitions(Arc::new(Empty)),
                planner: Some(planner as Arc<dyn krishiv_session::SourcePlanner>),
            })
        })
    }
}

impl krishiv_connect_server::UdfHost for SlowHost {
    fn session_runtime(
        &self,
        _: &str,
        _: Option<&str>,
        _: bool,
        _: &str,
        _: krishiv_connect_server::RunnerConf,
    ) -> Arc<dyn krishiv_connect_server::SessionUdfRuntime> {
        Arc::new(self.clone())
    }
}

/// Runs `plan` to its end over the ExecutePlan RPC.
async fn execute(addr: SocketAddr, token: String, plan: pb::Plan) -> Result<(), tonic::Status> {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let mut request = tonic::Request::new(pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext::default()),
        plan: Some(plan),
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.expect("ready");
    let mut answers = grpc
        .server_streaming(
            request,
            "/spark.connect.SparkConnectService/ExecutePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    while answers.message().await?.is_some() {}
    Ok(())
}

/// `spark.dataSource.register` of a source named `slow`.
fn register_slow() -> pb::Plan {
    use pb::common_inline_user_defined_data_source::DataSource;
    pb::Plan {
        op_type: Some(pb::plan::OpType::Command(Box::new(pb::Command {
            command_type: Some(pb::command::CommandType::RegisterDataSource(Box::new(
                pb::CommonInlineUserDefinedDataSource {
                    name: "slow".to_owned(),
                    data_source: Some(DataSource::PythonDataSource(pb::PythonDataSource {
                        command: b"never run".to_vec(),
                        python_ver: "3.13".to_owned(),
                    })),
                },
            ))),
        }))),
    }
}

/// `spark.read.format("slow").load().where("s > 'a'")`.
fn read_slow_filtered() -> pb::Plan {
    let relation = |rel_type| pb::Relation {
        rel_type: Some(rel_type),
        ..Default::default()
    };
    let read = relation(pb::relation::RelType::Read(pb::Read {
        read_type: Some(pb::read::ReadType::DataSource(pb::read::DataSource {
            format: Some("slow".to_owned()),
            ..Default::default()
        })),
        ..Default::default()
    }));
    let condition = pb::Expression {
        expr_type: Some(pb::expression::ExprType::ExpressionString(
            pb::expression::ExpressionString {
                expression: "s > 'a'".to_owned(),
            },
        )),
        ..Default::default()
    };
    pb::Plan {
        op_type: Some(pb::plan::OpType::Root(Box::new(relation(
            pb::relation::RelType::Filter(Box::new(pb::Filter {
                input: Some(Box::new(read)),
                condition: Some(condition),
            })),
        )))),
    }
}

/// Offering a source its filters runs user code while a statement is planned. That is the session's
/// executor, not the server's one thread, which still answers other calls meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_that_plans_slowly_leaves_the_server_answering() {
    let (entered, planning) = std::sync::mpsc::channel();
    let (go_on, released) = std::sync::mpsc::channel();
    let host = SlowHost(Arc::new(SlowPlan {
        entered,
        go_on: std::sync::Mutex::new(released),
    }));
    let mut server =
        LocalServer::start_with_udf_host(Session::new().expect("session"), Arc::new(host))
            .expect("start");
    let (addr, token) = (server.addr(), server.token().to_owned());
    execute(addr, token.clone(), register_slow())
        .await
        .expect("register");
    let query = tokio::spawn(execute(addr, token.clone(), read_slow_filtered()));
    tokio::task::spawn_blocking(move || planning.recv_timeout(std::time::Duration::from_secs(60)))
        .await
        .expect("join")
        .expect("the source is asked about the filter");
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        config_rpc(addr, Some(&token)),
    )
    .await;
    go_on.send(()).expect("the source still waits");
    answered
        .expect("the server answers while the source plans")
        .expect("config");
    query.await.expect("join").expect("the query ends");
    tokio::task::spawn_blocking(move || server.stop().expect("stop"))
        .await
        .expect("join");
}
