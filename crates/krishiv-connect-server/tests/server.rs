// SPDX-License-Identifier: Apache-2.0
//! The Connect listener end to end over a raw tonic client: session RPCs,
//! limits, refusals and graceful shutdown (design P3-T001 §5). `ExecutePlan`
//! is `tests/execute.rs`; the PySpark tests live in `krishiv-cli`.
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use krishiv_common::principal::Principal;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use krishiv_session::auth::{Authenticated, Method};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Code;
use tonic::transport::Channel;

const ID: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";

struct Running {
    manager: Arc<SessionManager>,
    channel: Channel,
    stop: Option<oneshot::Sender<()>>,
    done: tokio::task::JoinHandle<Result<(), krishiv_common::error::KrishivError>>,
    draining: Arc<std::sync::atomic::AtomicBool>,
}

async fn start(config: ConnectServerConfig, limits: SessionLimits) -> Running {
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        limits,
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(Arc::clone(&manager), config);
    let draining = server.draining();
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    Running {
        manager,
        channel,
        stop: Some(stop),
        done,
        draining,
    }
}

async fn unary<Req, Resp>(
    channel: &Channel,
    rpc: &'static str,
    request: Req,
) -> Result<Resp, tonic::Status>
where
    Req: prost::Message + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = format!("/spark.connect.SparkConnectService/{rpc}")
        .parse()
        .expect("path");
    grpc.unary(
        tonic::Request::new(request),
        path,
        tonic_prost::ProstCodec::<Req, Resp>::default(),
    )
    .await
    .map(tonic::Response::into_inner)
}

fn release(session_id: &str, allow_reconnect: bool) -> pb::ReleaseSessionRequest {
    pb::ReleaseSessionRequest {
        session_id: session_id.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        allow_reconnect,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_session_frees_state() {
    let run = start(ConnectServerConfig::default(), SessionLimits::default()).await;
    let local = local_caller();
    let entry = run
        .manager
        .get_or_create(&local, ID, None, "someone")
        .expect("create");
    let server_side = entry.server_side_id().to_owned();
    let session = entry.session().clone();
    let memory = session.runtime().memory();
    let before = memory.reserved();
    session
        .sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS a")
        .await
        .expect("view");
    let cached = session
        .sql("SELECT id FROM range(20000)")
        .await
        .expect("df")
        .cache();
    cached.collect().await.expect("cache");
    assert!(
        memory.reserved() > before,
        "the cached relation holds memory"
    );
    drop(cached);
    drop(session);
    drop(entry);

    let response: pb::ReleaseSessionResponse =
        unary(&run.channel, "ReleaseSession", release(ID, false))
            .await
            .expect("release");
    assert_eq!(response.session_id, ID);
    assert_eq!(response.server_side_session_id, server_side);
    assert_eq!(run.manager.counts().live, 0);
    assert_eq!(memory.reserved(), before, "the session's cache was freed");
    let e = run.manager.get(&local, ID, None).unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");

    // Releasing again (or an unknown id) answers with no server-side id.
    let response: pb::ReleaseSessionResponse =
        unary(&run.channel, "ReleaseSession", release(ID, false))
            .await
            .expect("release");
    assert_eq!(response.server_side_session_id, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_rpc_is_unimplemented() {
    let run = start(ConnectServerConfig::default(), SessionLimits::default()).await;
    // GetStatus only looks a session up: an unknown one is not created.
    let e = unary::<_, pb::GetStatusResponse>(
        &run.channel,
        "GetStatus",
        pb::GetStatusRequest {
            session_id: ID.to_owned(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(e.code(), Code::Internal);
    assert!(
        e.message().contains("INVALID_HANDLE.SESSION_NOT_FOUND"),
        "{e:?}"
    );
    assert_eq!(run.manager.counts().live, 0);
    let e = unary::<_, pb::ReleaseSessionResponse>(&run.channel, "NoSuchRpc", release(ID, false))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Unimplemented);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_traced_call_names_its_trace() {
    let run = start(ConnectServerConfig::default(), SessionLimits::default()).await;
    let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let mut request = tonic::Request::new(pb::GetStatusRequest {
        session_id: ID.to_owned(),
        ..Default::default()
    });
    let traceparent = format!("00-{trace_id}-00f067aa0ba902b7-01");
    request
        .metadata_mut()
        .insert("traceparent", traceparent.parse().expect("metadata"));
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let e = grpc
        .unary(
            request,
            "/spark.connect.SparkConnectService/GetStatus"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<_, pb::GetStatusResponse>::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        e.metadata()
            .get("x-krishiv-trace-id")
            .and_then(|v| v.to_str().ok()),
        Some(trace_id),
        "{e:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_over_the_inbound_limit_is_refused() {
    let run = start(
        ConnectServerConfig {
            max_inbound_message_size: 1024,
            ..ConnectServerConfig::default()
        },
        SessionLimits::default(),
    )
    .await;
    let big = "x".repeat(2048);
    let e = unary::<_, pb::ReleaseSessionResponse>(
        &run.channel,
        "ReleaseSession",
        release(&big, false),
    )
    .await
    .unwrap_err();
    // tonic refuses it from the length prefix, before buffering, with
    // OUT_OF_RANGE (grpc-java answers RESOURCE_EXHAUSTED): a recorded
    // difference, `docs/known-differences.md`.
    assert_eq!(e.code(), Code::OutOfRange);
    // One that fits passes on the same connection.
    unary::<_, pb::ReleaseSessionResponse>(&run.channel, "ReleaseSession", release(ID, false))
        .await
        .expect("fits");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_the_version_does_not_define_is_refused_by_the_codec() {
    let run = start(ConnectServerConfig::default(), SessionLimits::default()).await;
    // ReleaseSessionRequest with an unknown field 99 (a varint): the bounded
    // decoder refuses it before prost sees it.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Future {
        #[prost(string, tag = "1")]
        session_id: String,
        #[prost(uint64, tag = "99")]
        unknown: u64,
    }
    let e = unary::<_, pb::ReleaseSessionResponse>(
        &run.channel,
        "ReleaseSession",
        Future {
            session_id: ID.to_owned(),
            unknown: 7,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(e.code(), Code::Internal);
    assert_eq!(
        e.message(),
        "[KRISHIV_UNSUPPORTED_FEATURE] The feature field 99 of \
         spark.connect.ReleaseSessionRequest, which Spark Connect 4.3 does not define \
         (sent by a newer client?) is not supported by Krishiv yet. SQLSTATE: 0A000"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_a_stuck_query_at_the_timeout_and_closes_every_session() {
    let mut run = start(
        ConnectServerConfig {
            shutdown_timeout: Duration::from_millis(300),
            ..ConnectServerConfig::default()
        },
        SessionLimits::default(),
    )
    .await;
    let local = local_caller();
    let entry = run
        .manager
        .get_or_create(&local, ID, None, "u")
        .expect("create");
    let session = entry.session().clone();
    // A query that runs far longer than the grace period.
    let df = session
        .sql("SELECT count(*) FROM range(0, 100000000000, 1, 4)")
        .await
        .expect("df");
    let query = tokio::spawn(async move { df.collect().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while session.running_queries() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "query never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let started = tokio::time::Instant::now();
    run.stop.take().expect("stop").send(()).expect("send");
    let served = tokio::time::timeout(Duration::from_secs(20), run.done)
        .await
        .expect("serve returns")
        .expect("join");
    served.expect("clean exit");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(run.draining.load(Ordering::Acquire));
    assert!(session.is_closed());
    let e = query.await.expect("join").unwrap_err();
    assert_eq!(e.error_class().name(), "OPERATION_CANCELED");
    assert_eq!(run.manager.counts().live, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_with_nothing_running_returns_at_once() {
    let mut run = start(ConnectServerConfig::default(), SessionLimits::default()).await;
    run.manager
        .get_or_create(&local_caller(), ID, None, "u")
        .expect("create");
    run.stop.take().expect("stop").send(()).expect("send");
    // Well inside the 30 s grace period: no query to wait for.
    tokio::time::timeout(Duration::from_secs(10), run.done)
        .await
        .expect("serve returns")
        .expect("join")
        .expect("clean exit");
    assert_eq!(run.manager.counts().live, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_idle_sweeper_runs_on_the_maintenance_interval() {
    let run = start(
        ConnectServerConfig {
            maintenance_interval: Duration::from_millis(20),
            ..ConnectServerConfig::default()
        },
        SessionLimits {
            idle_timeout: Some(Duration::from_millis(50)),
            ..SessionLimits::default()
        },
    )
    .await;
    let entry = run
        .manager
        .get_or_create(&local_caller(), ID, None, "u")
        .expect("create");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    // `sweep` takes the entry out of the live map under the lock and closes it
    // just after, so wait for the close, not for the map to empty.
    while !entry.session().is_closed() {
        assert!(tokio::time::Instant::now() < deadline, "never swept");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(run.manager.counts().live, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_with_a_running_query_is_not_swept() {
    let manager = SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits {
            idle_timeout: Some(Duration::from_millis(1)),
            ..SessionLimits::default()
        },
    );
    let entry = manager
        .get_or_create(&local_caller(), ID, None, "u")
        .expect("create");
    let session = entry.session().clone();
    let df = session
        .sql("SELECT count(*) FROM range(0, 100000000000, 1, 4)")
        .await
        .expect("df");
    let query = tokio::spawn(async move { df.collect().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while session.running_queries() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "query never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(manager.sweep(), 0, "a running query keeps its session");
    session.interrupt_all();
    let _ = query.await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while session.running_queries() > 0 {
        assert!(tokio::time::Instant::now() < deadline, "query never ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(manager.sweep(), 1);
}

/// The drain refusal (design P3-T066 §5.1): Spark Connect's own encoding, never `UNAVAILABLE`
/// (the stock client retries that for minutes) and never with retry details.
fn assert_draining(status: &tonic::Status, what: &str) {
    assert_eq!(status.code(), Code::Internal, "{what}: {status:?}");
    assert!(
        status.message().contains("shutting down"),
        "{what}: {status:?}"
    );
    assert!(
        !format!("{status:?}").contains("RetryInfo"),
        "{what} must not be retried"
    );
}

#[test]
fn server_settings_come_from_the_config() {
    let mut c = krishiv_common::config::Config::new();
    let d = ConnectServerConfig::from_config(&c);
    assert_eq!(d.max_inbound_message_size, 128 << 20);
    assert_eq!(d.max_concurrent_streams, 100);
    assert_eq!(d.inflight_decode_bytes, 1 << 30);
    assert_eq!(
        d.keepalive,
        Some((Duration::from_secs(60), Duration::from_secs(20)))
    );
    c.set("spark.connect.grpc.keepAlive.enabled", "false")
        .unwrap();
    c.set("spark.connect.grpc.maxInboundMessageSize", "1048576")
        .unwrap();
    c.set("krishiv.server.shutdownTimeout", "2s").unwrap();
    let s = ConnectServerConfig::from_config(&c);
    assert_eq!(s.keepalive, None);
    assert_eq!(s.max_inbound_message_size, 1 << 20);
    assert_eq!(s.shutdown_timeout, Duration::from_secs(2));
}

fn spill_entries(root: &std::path::Path) -> Vec<String> {
    std::fs::read_dir(root)
        .map(|d| {
            d.filter_map(Result::ok)
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("krishiv-spill-"))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_then_dropping_the_runtime_leaves_no_spill_directory() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("spill");
    let runtime = krishiv_session::EngineRuntime::builder()
        .config("krishiv.spill.dir", root.to_str().expect("utf-8"))
        .config("krishiv.memory.limit", "4m")
        .build()
        .expect("runtime");
    let base = Session::builder()
        .runtime(Arc::clone(&runtime))
        .build()
        .expect("session");
    let manager = Arc::new(SessionManager::from_base(base, SessionLimits::default()));
    let entry = manager
        .get_or_create(&local_caller(), ID, None, "u")
        .expect("create");
    // A sort larger than the pool spills, which makes the spill directory.
    let rows = entry
        .session()
        .sql("SELECT id FROM range(0, 1000000, 1, 2) ORDER BY id DESC")
        .await
        .expect("df")
        .collect()
        .await
        .expect("sorted");
    assert!(!rows.is_empty());
    assert!(
        !spill_entries(&root).is_empty(),
        "the query spilled, so the spill directory exists"
    );
    drop(entry);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let server = ConnectServer::new(Arc::clone(&manager), ConnectServerConfig::default());
    server
        .serve(listener, async {})
        .await
        .expect("serve and shut down");
    assert_eq!(manager.counts().live, 0);
    // Design P3-T001 §3.4 step 4: the last handle on the runtime goes, and
    // with it the spill directory and its lock.
    // Aborted tasks (the sweeper) drop their handles when tokio next runs
    // them; `krishiv server` drops the whole tokio runtime instead.
    drop(manager);
    drop(runtime);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !spill_entries(&root).is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "spill directory left: {:?}",
            spill_entries(&root)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_socket_loses_its_slot_after_the_handshake_deadline() {
    stalled_socket_loses_its_slot(b"").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_that_sends_one_byte_and_stalls_loses_its_slot() {
    stalled_socket_loses_its_slot(b"P").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_socket_that_stalls_one_byte_short_of_the_preface_loses_its_slot() {
    stalled_socket_loses_its_slot(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r").await;
}

/// A socket that sends `sent` and then nothing takes the only slot; a real
/// client is served once the handshake deadline closes it.
async fn stalled_socket_loses_its_slot(sent: &[u8]) {
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(
        manager,
        ConnectServerConfig {
            max_connections: 1,
            handshake_timeout: Duration::from_millis(300),
            ..ConnectServerConfig::default()
        },
    );
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    // Takes the only slot. `started` is taken first: the server's deadline
    // starts at accept, which is after it, so the lower bound below holds
    // however late this task runs.
    let started = tokio::time::Instant::now();
    let mut stalled = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stalled.write_all(sent).await.expect("send");
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let response: pb::ReleaseSessionResponse = tokio::time::timeout(
        Duration::from_secs(10),
        unary(&channel, "ReleaseSession", release(ID, false)),
    )
    .await
    .expect("served once the silent socket was dropped")
    .expect("release");
    assert_eq!(response.session_id, ID);
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "the second connection waited for the slot"
    );
    drop(stalled);
    stop.send(()).expect("stop");
    done.await.expect("join").expect("serve");
}

#[test]
fn every_krishiv_key_sets_its_setting() {
    let mut c = krishiv_common::config::Config::new();
    for (k, v) in [
        ("krishiv.connect.maxInboundMessageSize", "2MB"),
        ("krishiv.connect.inflightDecodeBytes", "64MB"),
        ("krishiv.connect.keepAlive.time", "7s"),
        ("krishiv.connect.keepAlive.timeout", "3s"),
        ("krishiv.connect.session.maintenanceInterval", "5s"),
        ("krishiv.connect.session.closedTombstones", "7"),
        ("krishiv.connect.maxConnections", "9"),
        ("krishiv.connect.maxConcurrentAnalysesPerPrincipal", "3"),
        ("krishiv.connect.handshakeTimeout", "4s"),
        ("krishiv.connect.http2.maxConcurrentStreams", "11"),
        ("krishiv.connect.http2.maxHeaderListBytes", "8KB"),
        ("krishiv.connect.http2.maxPendingAcceptResets", "13"),
    ] {
        c.set(k, v).unwrap_or_else(|e| panic!("{k}: {e}"));
    }
    let s = ConnectServerConfig::from_config(&c);
    assert_eq!(s.max_inbound_message_size, 2 << 20);
    assert_eq!(s.inflight_decode_bytes, 64 << 20);
    assert_eq!(
        s.keepalive,
        Some((Duration::from_secs(7), Duration::from_secs(3)))
    );
    assert_eq!(s.maintenance_interval, Duration::from_secs(5));
    assert_eq!(s.max_connections, 9);
    assert_eq!(s.max_concurrent_analyses_per_principal, 3);
    assert_eq!(s.handshake_timeout, Duration::from_secs(4));
    assert_eq!(s.max_concurrent_streams, 11);
    assert_eq!(s.max_header_list_bytes, 8 << 10);
    assert_eq!(s.max_pending_accept_resets, 13);
    assert_eq!(SessionLimits::from_config(&c).tombstones, 7);
    c.set("krishiv.connect.keepAlive.enabled", "false").unwrap();
    assert_eq!(ConnectServerConfig::from_config(&c).keepalive, None);
}

fn decoded<T: krishiv_connect::wire::Request>() -> krishiv_connect::wire::Decoded<T> {
    krishiv_connect::wire::decode_request::<T>(&T::default().encode_to_vec()).expect("decode")
}

/// Once the server drains, the RPCs that prepare new work and the ones that name an unknown session
/// are refused with `KRISHIV_SERVER_DRAINING`; the ones that serve existing work are not.
#[tokio::test]
async fn a_draining_service_refuses_new_work_and_serves_existing_work() {
    use krishiv_connect_server::service::SparkConnectService;
    use tonic::Request;
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let service =
        krishiv_connect_server::ConnectService::new(Arc::clone(&manager), Arc::clone(&draining));
    assert!(Arc::ptr_eq(service.manager(), &manager));
    // No artifact directory until an artifact is written.
    assert!(service.artifacts().root_path().is_none());
    draining.store(true, Ordering::Release);
    assert_draining(
        &service
            .clone_session(Request::new(decoded()))
            .await
            .unwrap_err(),
        "CloneSession",
    );
    assert_draining(
        // Boxed: `execute_plan`'s future is over clippy's `large_futures` threshold.
        &Box::pin(service.execute_plan(Request::new(decoded())))
            .await
            .err()
            .expect("err"),
        "ExecutePlan on an unknown session",
    );
    assert_draining(
        &service
            .analyze_plan(Request::new(decoded()))
            .await
            .unwrap_err(),
        "AnalyzePlan on an unknown session",
    );
    assert_draining(
        &service.config(Request::new(decoded())).await.unwrap_err(),
        "Config on an unknown session",
    );
    // The RPCs of existing work are never refused as draining (they fail for their own reasons
    // here: the request names no session).
    // `ReleaseSession` is idempotent: it answers for a session that is not there.
    assert!(
        service
            .release_session(Request::new(decoded()))
            .await
            .is_ok()
    );
    for e in [
        service
            .get_status(Request::new(decoded()))
            .await
            .unwrap_err(),
        service
            .fetch_error_details(Request::new(decoded()))
            .await
            .unwrap_err(),
        service
            .artifact_status(Request::new(decoded()))
            .await
            .unwrap_err(),
        service
            .interrupt(Request::new(decoded()))
            .await
            .unwrap_err(),
        service
            .release_execute(Request::new(decoded()))
            .await
            .unwrap_err(),
    ] {
        assert!(
            !e.message().contains("shutting down"),
            "refused as draining: {e:?}"
        );
        assert_ne!(e.code(), Code::Unavailable);
    }
    let e = service
        .reattach_execute(Request::new(decoded()))
        .await
        .err()
        .expect("err");
    assert!(!e.message().contains("shutting down"), "{e:?}");
}

/// While draining, only an unknown id is the drain's refusal: a closed session keeps its own answer
/// (`INVALID_HANDLE.SESSION_CLOSED`), and a live one is still served.
#[tokio::test]
async fn a_draining_service_maps_only_an_unknown_session_to_draining() {
    use krishiv_connect_server::service::SparkConnectService;
    use prost::Message;
    use tonic::Request;
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let service =
        krishiv_connect_server::ConnectService::new(Arc::clone(&manager), Arc::clone(&draining));
    let local = local_caller();
    let user = || {
        Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        })
    };
    let config = |id: &str| {
        let request = pb::ConfigRequest {
            session_id: id.to_owned(),
            user_context: user(),
            ..Default::default()
        };
        krishiv_connect::wire::decode_request::<pb::ConfigRequest>(&request.encode_to_vec())
            .expect("decode")
    };
    let live = "11111111-1111-4111-8111-111111111111";
    let closed = "22222222-2222-4222-8222-222222222222";
    let unknown = "33333333-3333-4333-8333-333333333333";
    manager
        .get_or_create(&local, live, None, "someone")
        .expect("live");
    manager
        .get_or_create(&local, closed, None, "someone")
        .expect("closed");
    let _: pb::ReleaseSessionResponse = service
        .release_session(Request::new(
            krishiv_connect::wire::decode_request::<pb::ReleaseSessionRequest>(
                &release(closed, false).encode_to_vec(),
            )
            .expect("decode"),
        ))
        .await
        .expect("release")
        .into_inner();
    draining.store(true, Ordering::Release);
    assert_draining(
        &service
            .config(Request::new(config(unknown)))
            .await
            .unwrap_err(),
        "Config on an unknown session",
    );
    let e = service
        .config(Request::new(config(closed)))
        .await
        .unwrap_err();
    assert!(!e.message().contains("shutting down"), "closed: {e:?}");
    // The status carries the session's own error class (in its ErrorInfo details), not the drain's.
    assert!(
        format!("{e:?}").contains("INVALID_HANDLE.SESSION_CLOSED"),
        "closed: {e:?}"
    );
    // A live session is served: the request gets as far as its own (empty) operation.
    let e = service
        .config(Request::new(config(live)))
        .await
        .unwrap_err();
    assert!(e.message().contains("OPTYPE_NOT_SET"), "live: {e:?}");
}

/// A connection cap past the semaphore's capacity is clamped, not a panic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_cap_past_the_semaphore_limit_is_clamped() {
    let run = start(
        ConnectServerConfig {
            max_connections: usize::MAX,
            ..ConnectServerConfig::default()
        },
        SessionLimits::default(),
    )
    .await;
    let response: pb::ReleaseSessionResponse =
        unary(&run.channel, "ReleaseSession", release(ID, false))
            .await
            .expect("release");
    assert_eq!(response.session_id, ID);
}

/// The caller of every request to a server without authentication.
fn local_caller() -> Authenticated {
    Authenticated::new(Principal::local_user(), None, Method::None)
}

/// A TCP proxy from a new local port to `server` whose server-to-client
/// direction stops reading while `paused` is set: a client on a slow link.
async fn stalling_proxy(
    server: std::net::SocketAddr,
    paused: Arc<std::sync::atomic::AtomicBool>,
) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // A small receive buffer (inherited by the accepted socket): the kernel
    // holds little of what the server sent, HTTP/2 holds the rest.
    let socket = tokio::net::TcpSocket::new_v4().expect("socket");
    socket.set_recv_buffer_size(4096).expect("rcvbuf");
    socket
        .bind("127.0.0.1:0".parse().expect("addr"))
        .expect("bind");
    let listener = socket.listen(16).expect("listen");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("accept");
        let upstream = tokio::net::TcpStream::connect(server)
            .await
            .expect("connect");
        let (mut client_rx, mut client_tx) = client.into_split();
        let (mut server_rx, mut server_tx) = upstream.into_split();
        tokio::spawn(async move {
            let _ = tokio::io::copy(&mut client_rx, &mut server_tx).await;
        });
        let mut buf = vec![0_u8; 64 * 1024];
        loop {
            while paused.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            match server_rx.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if client_tx.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = client_tx.shutdown().await;
    });
    addr
}

/// A finished result still in the HTTP/2 buffers of a slow reader is
/// delivered after the drain: the connections get the rest of
/// `shutdownTimeout`, not only `CLOSE_WAIT`, before `serve` returns and the
/// caller drops the runtime (it used to return after `CLOSE_WAIT` and cut
/// the stream).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_reader_gets_its_whole_result_after_the_drain() {
    // About 400 KB: under h2's send buffer (`max_send_buffer_size`, 400 KiB),
    // so every response is handed over while the link holds most of it.
    const ROWS: i64 = 50_000;
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let (bound, server_addr) = std::sync::mpsc::channel();
    let (stop, stopped) = oneshot::channel::<()>();
    let served_manager = Arc::clone(&manager);
    // The server on a runtime of its own, dropped once `serve` returns, as
    // `krishiv server` does: whatever it still runs goes with it.
    let served = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime");
        let result = runtime.block_on(async move {
            // Small kernel buffers (accepted sockets inherit them): what
            // the link holds back stays in the server's HTTP/2 buffers.
            let socket = tokio::net::TcpSocket::new_v4().expect("socket");
            socket.set_send_buffer_size(4096).expect("sndbuf");
            socket
                .bind("127.0.0.1:0".parse().expect("addr"))
                .expect("bind");
            let listener = socket.listen(16).expect("listen");
            bound
                .send(listener.local_addr().expect("addr"))
                .expect("send the address");
            ConnectServer::new(
                served_manager,
                ConnectServerConfig {
                    shutdown_timeout: Duration::from_secs(30),
                    ..ConnectServerConfig::default()
                },
            )
            .serve(listener, async {
                let _ = stopped.await;
            })
            .await
        });
        drop(runtime);
        result
    });
    let paused = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_addr = tokio::task::spawn_blocking(move || server_addr.recv())
        .await
        .expect("join")
        .expect("the server's address");
    let proxy = stalling_proxy(server_addr, Arc::clone(&paused)).await;
    // Windows larger than the result: the link is what holds it back.
    let channel = Channel::from_shared(format!("http://{proxy}"))
        .expect("uri")
        .initial_stream_window_size(Some(8 * 1024 * 1024))
        .initial_connection_window_size(Some(8 * 1024 * 1024))
        .connect()
        .await
        .expect("connect");
    let entry = manager
        .get_or_create(&local_caller(), ID, None, "u")
        .expect("create");
    let execute = |end: i64, op: Option<&str>| pb::ExecutePlanRequest {
        session_id: ID.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        operation_id: op.map(str::to_owned),
        plan: Some(pb::Plan {
            op_type: Some(pb::plan::OpType::Root(Box::new(pb::Relation {
                common: None,
                rel_type: Some(pb::relation::RelType::Range(pb::Range {
                    start: Some(0),
                    end,
                    step: 1,
                    num_partitions: Some(1),
                })),
            }))),
        }),
        ..Default::default()
    };
    // Reads every response of a request, counting the rows.
    let read_all = |channel: Channel, request: pb::ExecutePlanRequest| async move {
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready().await.expect("ready");
        let mut responses = grpc
            .server_streaming(
                tonic::Request::new(request),
                "/spark.connect.SparkConnectService/ExecutePlan"
                    .parse()
                    .expect("path"),
                tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(
                ),
            )
            .await?
            .into_inner();
        let mut rows = 0;
        while let Some(r) = responses.message().await? {
            if let Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) = r.response_type {
                rows += b.row_count;
            }
        }
        Ok::<i64, tonic::Status>(rows)
    };
    // The HTTP/2 connection is up before the link stalls.
    assert_eq!(
        read_all(channel.clone(), execute(1, None))
            .await
            .expect("warm up"),
        1
    );
    paused.store(true, Ordering::Release);
    let op = "00112233-4455-6677-8899-aabbccddeeff";
    let reader = tokio::spawn(read_all(channel.clone(), execute(ROWS, Some(op))));
    // Every response handed to HTTP/2: the operation ended, nothing is busy.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while entry.operations().state_of(op) != Some(krishiv_connect_server::OperationState::Succeeded)
        || manager.busy() > 0
    {
        assert!(tokio::time::Instant::now() < deadline, "never finished");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(entry);
    stop.send(()).expect("stop");
    // Past `CLOSE_WAIT`, well inside the grace period.
    tokio::time::sleep(krishiv_connect_server::server::CLOSE_WAIT + Duration::from_secs(2)).await;
    paused.store(false, Ordering::Release);
    let rows = reader.await.expect("join").expect("the whole result");
    assert_eq!(rows, ROWS);
    drop(channel);
    tokio::task::spawn_blocking(move || served.join())
        .await
        .expect("join")
        .expect("server thread")
        .expect("clean exit");
}
