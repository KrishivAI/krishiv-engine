// SPDX-License-Identifier: Apache-2.0
//! Trusted impersonation on the Connect listener end to end (P3-T061 I2/I3, design §4 and
//! amendment A12; the security review's wiring requirements): only `x-krishiv-act-as-*`
//! metadata asks, every refusal is `KRISHIV_AUTH_IMPERSONATION_DENIED`, the end user's
//! session belongs to the end user through that front end only, and the act-as identity is
//! pinned per session.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{
    ACT_AS_GROUPS, ACT_AS_TOKEN, ACT_AS_USER, ConnectAuth, ConnectServer, ConnectServerConfig,
    SessionLimits, SessionManager, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ImpersonationCount, ServerAuth};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Code;
use tonic::transport::Channel;

const SESSION: &str = "1d7a3e52-8c0b-4f6e-a9d2-5b4c3a2f1e09";
const PORTAL: &str = "portal-token-0123456789abcdefghijklmnopqrstu";
const CAROL: &str = "carol-token-0123456789abcdefghijklmnopqrstuv";
const ALICE: &str = "alice-token-0123456789abcdefghijklmnopqrstuv";

struct Running {
    auth: Arc<ServerAuth>,
    manager: Arc<SessionManager>,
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

/// A server with the service `portal` (admin, may act for `alice` and members of `analysts`),
/// and the users `carol` (viewer) and `alice` (viewer). `impersonating` decides whether the
/// listener is given the `ServerAuth` for act-as requests.
async fn start(impersonating: bool) -> Running {
    start_with(impersonating, true, SessionLimits::default()).await
}

/// [`start`], with authentication on or off and the given session limits.
async fn start_with(impersonating: bool, authenticated: bool, limits: SessionLimits) -> Running {
    start_configured(impersonating, authenticated, limits, &[]).await
}

/// [`start_with`] and the further auth settings `extra`.
async fn start_configured(
    impersonating: bool,
    authenticated: bool,
    limits: SessionLimits,
    extra: &[(&str, &str)],
) -> Running {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = secret(dir.path(), "p", PORTAL);
    let c = secret(dir.path(), "c", CAROL);
    let a = secret(dir.path(), "a", ALICE);
    let base = [
        ("krishiv.auth.tokens.p.secret", p.as_str()),
        ("krishiv.auth.tokens.p.principal", "portal"),
        ("krishiv.auth.tokens.p.kind", "service"),
        ("krishiv.auth.tokens.p.role", "admin"),
        ("krishiv.auth.principals.portal.expires", "2099-01-01"),
        ("krishiv.auth.principals.portal.privileges", "impersonate"),
        (
            "krishiv.auth.principals.portal.impersonates",
            "alice, group:analysts",
        ),
        ("krishiv.auth.impersonation.roles.operator", "analysts"),
        ("krishiv.auth.tokens.c.secret", c.as_str()),
        ("krishiv.auth.tokens.c.principal", "carol"),
        ("krishiv.auth.tokens.c.role", "viewer"),
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", "alice"),
        ("krishiv.auth.tokens.a.role", "viewer"),
    ];
    let config = AuthConfig::from_settings(base.into_iter().chain(extra.iter().copied()))
        .expect("auth config");
    let auth = Arc::new(ServerAuth::new(&config).expect("auth"));
    // As `krishiv server`: the sessions and guards count into the server's own denials.
    let denials = auth.denials();
    let factory = role_sessions(
        Session::new().expect("session"),
        &Config::new(),
        Arc::clone(&denials),
    )
    .expect("factory");
    let manager = Arc::new(SessionManager::new(factory, limits));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut connect = ConnectAuth::new(Arc::clone(&auth) as Arc<_>).with_denials(denials);
    if impersonating {
        connect = connect.with_impersonation(Arc::clone(&auth));
    }
    let mut server = ConnectServer::new(Arc::clone(&manager), ConnectServerConfig::default());
    if authenticated {
        server = server.with_auth(connect);
    }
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
        auth,
        manager,
        channel,
        _stop: stop,
        _dir: dir,
    }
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

/// The string rows of an `ExecutePlan` of `plan` in `session` with `token` and the act-as
/// `metadata`, or the status it ended with.
async fn execute(
    run: &Running,
    session: &str,
    plan: pb::Plan,
    token: &str,
    metadata: &[(&'static str, &str)],
) -> Result<Vec<Vec<String>>, tonic::Status> {
    let request = pb::ExecutePlanRequest {
        session_id: session.to_owned(),
        user_context: Some(pb::UserContext {
            // Never identity, and never an act-as request on its own.
            user_id: "mallory".to_owned(),
            ..Default::default()
        }),
        plan: Some(plan),
        ..Default::default()
    };
    let mut request = tonic::Request::new(request);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    for (k, v) in metadata {
        request.metadata_mut().append(*k, v.parse().expect("ascii"));
    }
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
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
        rows.extend(string_rows(&r));
    }
    Ok(rows)
}

/// The rows of the Arrow batch `response` carries, all columns strings; none when it carries
/// something else.
fn string_rows(response: &pb::ExecutePlanResponse) -> Vec<Vec<String>> {
    use arrow_array::Array as _;
    let Some(pb::execute_plan_response::ResponseType::ArrowBatch(b)) = &response.response_type
    else {
        return Vec::new();
    };
    let mut rows = Vec::new();
    for batch in
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(&b.data), None).expect("ipc")
    {
        let batch = batch.expect("batch");
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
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
    rows
}

/// Every response of the streaming call `method` with `token` and the act-as `metadata`, or the
/// status it ended with.
async fn responses<M: Message + Default + Clone + 'static>(
    run: &Running,
    method: &str,
    request: M,
    token: &str,
    metadata: &[(&'static str, &str)],
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let mut request = tonic::Request::new(request);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    for (k, v) in metadata {
        request.metadata_mut().append(*k, v.parse().expect("ascii"));
    }
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut stream = grpc
        .server_streaming(
            request,
            format!("/spark.connect.SparkConnectService/{method}")
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<M, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut all = Vec::new();
    while let Some(r) = stream.message().await? {
        all.push(r);
    }
    Ok(all)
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

fn assert_impersonation_denied(result: Result<Vec<Vec<String>>, tonic::Status>) {
    let status = result.expect_err("refused");
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(error_class(&status), "KRISHIV_AUTH_IMPERSONATION_DENIED");
}

fn counts(allowed: u64, denied: u64) -> ImpersonationCount {
    let mut c = ImpersonationCount::default();
    c.allowed = allowed;
    c.denied = denied;
    c
}

const OWN_SESSIONS: &str = "SELECT principal, delegated_by, client_user_id FROM system.sessions";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_acts_for_an_allowed_user() {
    let run = start(true).await;
    let rows = execute(
        &run,
        SESSION,
        sql(OWN_SESSIONS),
        PORTAL,
        &[(ACT_AS_USER, "alice")],
    )
    .await
    .expect("portal acts for alice");
    // The end user's own rows: alice through portal; `user_id` stays the client's claim.
    assert_eq!(rows, [["alice", "portal", "mallory"]]);
    assert_eq!(run.auth.impersonation_counts(), counts(1, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_user_id_alone_never_asks() {
    let run = start(true).await;
    // `user_id = mallory` in the body, no act-as metadata: carol is carol.
    let rows = execute(&run, SESSION, sql(OWN_SESSIONS), CAROL, &[])
        .await
        .expect("carol");
    assert_eq!(rows, [["carol", "NULL", "mallory"]]);
    assert_eq!(run.auth.impersonation_counts(), counts(0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn act_as_is_refused_without_the_right_or_outside_the_allowlist() {
    let run = start(true).await;
    // carol holds no `impersonate`.
    assert_impersonation_denied(
        execute(
            &run,
            SESSION,
            sql("SELECT 'ok'"),
            CAROL,
            &[(ACT_AS_USER, "alice")],
        )
        .await,
    );
    // portal may act for alice and analysts only.
    assert_impersonation_denied(
        execute(
            &run,
            SESSION,
            sql("SELECT 'ok'"),
            PORTAL,
            &[(ACT_AS_USER, "bob")],
        )
        .await,
    );
    assert_eq!(run.auth.impersonation_counts(), counts(0, 2));
    assert_eq!(run.manager.counts().live, 0, "no session for a refusal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_act_as_metadata_is_refused_not_ignored() {
    let run = start(true).await;
    for metadata in [
        // Groups for no one.
        &[(ACT_AS_GROUPS, "analysts")][..],
        // Twice the same header.
        &[(ACT_AS_USER, "alice"), (ACT_AS_USER, "bob")][..],
        // A broken escape.
        &[(ACT_AS_USER, "al%ice")][..],
    ] {
        assert_impersonation_denied(
            execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, metadata).await,
        );
    }
    assert_eq!(run.auth.impersonation_counts(), counts(0, 3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_or_a_token_id_is_refused_from_a_caller_that_is_no_confirmed_program() {
    let run = start(true).await;
    for metadata in [
        &[(ACT_AS_USER, "alice"), ("x-krishiv-act-as-actor", "bot")][..],
        &[(ACT_AS_USER, "alice"), ("x-krishiv-token-id", "j-1")][..],
        &[("x-krishiv-act-as-actor", "bot")][..],
        &[("x-krishiv-token-id", "j-1")][..],
    ] {
        assert_impersonation_denied(
            execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, metadata).await,
        );
    }
    assert_eq!(run.auth.impersonation_counts(), counts(0, 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_assertion_is_refused_while_signed_assertions_are_off() {
    let run = start(true).await;
    assert_impersonation_denied(
        execute(
            &run,
            SESSION,
            sql("SELECT 'ok'"),
            PORTAL,
            &[(ACT_AS_TOKEN, "e30.e30.c2ln")],
        )
        .await,
    );
    assert_eq!(run.auth.impersonation_counts(), counts(0, 1));
}

/// Collects the audit events of a bus (review finding 3: the guards' refusals are events too).
#[derive(Default)]
struct AuditCollect(std::sync::Mutex<Vec<krishiv_session::events::AuditEventKind>>);

impl krishiv_session::events::EventSink for AuditCollect {
    fn name(&self) -> &str {
        "audit"
    }

    fn deliver(&self, batch: &[Arc<krishiv_session::events::EngineEvent>]) {
        let mut all = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for e in batch {
            if let krishiv_session::events::EngineEvent::Audit(a) = &**e {
                all.push(a.kind.clone());
            }
        }
    }
}

/// A bus with an [`AuditCollect`] sink.
fn audit_bus() -> (Arc<krishiv_session::events::EventBus>, Arc<AuditCollect>) {
    let bus = Arc::new(krishiv_session::events::EventBus::new("c".into(), 100, 100));
    let sink = Arc::new(AuditCollect::default());
    bus.register(Arc::clone(&sink) as Arc<dyn krishiv_session::events::EventSink>);
    (bus, sink)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_without_impersonation_refuses_act_as() {
    let run = start(false).await;
    let (bus, audit) = audit_bus();
    assert!(run.auth.send_events_to(Arc::clone(&bus)));
    assert_impersonation_denied(
        execute(
            &run,
            SESSION,
            sql("SELECT 'ok'"),
            PORTAL,
            &[(ACT_AS_USER, "alice")],
        )
        .await,
    );
    // Without the act-as metadata the service is itself (an admin, which sees every row).
    let own = format!("{OWN_SESSIONS} WHERE principal = 'portal'");
    let rows = execute(&run, SESSION, sql(&own), PORTAL, &[])
        .await
        .expect("portal as itself");
    assert_eq!(rows, [["portal", "NULL", "mallory"]]);
    // The refusal is a denied `impersonation` audit event (review finding 3); the end user was never read.
    bus.shutdown(std::time::Duration::from_secs(5));
    let decisions: Vec<_> = audit
        .0
        .lock()
        .expect("events")
        .iter()
        .filter_map(|k| match k {
            krishiv_session::events::AuditEventKind::Impersonation {
                service,
                principal,
                decision,
            } => Some((service.clone(), principal.clone(), decision.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        decisions,
        [("portal".to_owned(), String::new(), "denied".to_owned())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_made_through_a_front_end_is_not_the_end_users_own() {
    let run = start(true).await;
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice")],
    )
    .await
    .expect("portal for alice");
    // alice herself, with the same session id: another owner's session, answered as unknown.
    let status = execute(&run, SESSION, sql("SELECT 'ok'"), ALICE, &[])
        .await
        .expect_err("not alice's own session");
    assert_eq!(error_class(&status), "INVALID_HANDLE.SESSION_NOT_FOUND");
    // Nor does portal itself get it.
    let status = execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, &[])
        .await
        .expect_err("not portal's own session");
    assert_eq!(error_class(&status), "INVALID_HANDLE.SESSION_NOT_FOUND");
    assert_eq!(run.manager.counts().live, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_act_as_identity_is_pinned_per_session() {
    let run = start(true).await;
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")],
    )
    .await
    .expect("portal for alice, an analyst");
    // The same front end, the same user, other groups: not that session.
    let status = execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice")],
    )
    .await
    .expect_err("groups changed mid-session");
    assert_eq!(error_class(&status), "INVALID_HANDLE.SESSION_NOT_FOUND");
    // Repeated identically, it is.
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")],
    )
    .await
    .expect("the same act-as identity");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_users_role_comes_from_its_groups() {
    let run = start(true).await;
    // carol runs a query: a row of hers in `system.queries`.
    execute(&run, SESSION, sql("SELECT 'ok'"), CAROL, &[])
        .await
        .expect("carol");
    let principals = "SELECT DISTINCT principal FROM system.queries ORDER BY principal";
    // alice without groups is a viewer (the default role of an impersonated user, not
    // portal's admin): her own rows only.
    let rows = execute(
        &run,
        "2e8b4f63-9d1c-4a7f-b0e3-6c5d4b3a2f10",
        sql(principals),
        PORTAL,
        &[(ACT_AS_USER, "alice")],
    )
    .await
    .expect("alice the viewer");
    assert_eq!(rows, [["alice"]]);
    // As an analyst she is an operator, whose `Monitor` shows every principal's rows: the role
    // `ServerAuth::impersonate` returned is the one the session got (review requirement 6).
    let rows = execute(
        &run,
        "3f9c5a74-0e2d-4b8a-81f4-7d6e5c4b3a21",
        sql(principals),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")],
    )
    .await
    .expect("alice the analyst");
    assert!(rows.contains(&vec!["carol".to_owned()]), "{rows:?}");
}

const PRINCIPALS: &str = "SELECT DISTINCT principal FROM system.queries ORDER BY principal";

/// The service `portal` as a gateway: its own role is only `viewer`, and the sessions it opens for
/// others may have up to `operator`. `helpers` maps to operator too, but no `group:` entry names it.
const GATEWAY: [(&str, &str); 3] = [
    ("krishiv.auth.tokens.p.role", "viewer"),
    (
        "krishiv.auth.principals.portal.impersonationRole",
        "operator",
    ),
    (
        "krishiv.auth.impersonation.roles.operator",
        "analysts, helpers",
    ),
];

/// A cap above the caller's own role counts only the groups the operator named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_cap_above_the_callers_own_counts_only_the_named_groups() {
    let run = start_configured(true, true, SessionLimits::default(), &GATEWAY).await;
    execute(&run, SESSION, sql("SELECT 'ok'"), CAROL, &[])
        .await
        .expect("carol");
    let rows = execute(
        &run,
        "2e8b4f63-9d1c-4a7f-b0e3-6c5d4b3a2f10",
        sql(PRINCIPALS),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")],
    )
    .await
    .expect("alice the analyst");
    assert!(rows.contains(&vec!["carol".to_owned()]), "{rows:?}");
    // `helpers` is only the caller's claim: alice stays a viewer.
    let rows = execute(
        &run,
        "3f9c5a74-0e2d-4b8a-81f4-7d6e5c4b3a21",
        sql(PRINCIPALS),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "helpers")],
    )
    .await
    .expect("alice the helper");
    assert_eq!(rows, [["alice"]]);
    // The setting gives the service itself nothing.
    let rows = execute(
        &run,
        "4a0d6b85-1f3e-4c9b-92a5-8e7f6d5c4b32",
        sql(PRINCIPALS),
        PORTAL,
        &[],
    )
    .await
    .expect("portal");
    assert_eq!(rows, [["portal"]]);
}

/// `impersonationDataOnly` holds for the sessions opened for others, on every request of
/// the session, and not for the service's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_data_only_session_reads_data_but_runs_no_client_code_and_watches_nobody() {
    let run = start_configured(
        true,
        true,
        SessionLimits::default(),
        &[(
            "krishiv.auth.principals.portal.impersonationDataOnly",
            "true",
        )],
    )
    .await;
    execute(&run, SESSION, sql("SELECT 'ok'"), CAROL, &[])
        .await
        .expect("carol");
    let register = || pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(pb::command::CommandType::RegisterFunction(Box::default())),
        }))),
    };
    let checkpoint = || {
        let Some(OpType::Root(relation)) = sql("SELECT 1").op_type else {
            unreachable!("sql makes a root");
        };
        pb::Plan {
            op_type: Some(OpType::Command(Box::new(pb::Command {
                command_type: Some(pb::command::CommandType::CheckpointCommand(Box::new(
                    pb::CheckpointCommand {
                        relation: Some(*relation),
                        local: true,
                        eager: true,
                        storage_level: None,
                    },
                ))),
            }))),
        }
    };
    let act_as = [(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")];
    let session = "2e8b4f63-9d1c-4a7f-b0e3-6c5d4b3a2f10";
    for round in ["first", "second"] {
        let refused = execute(&run, session, register(), PORTAL, &act_as)
            .await
            .expect_err("client code");
        assert_eq!(
            error_class(&refused),
            "KRISHIV_IMPERSONATION_DATA_ONLY",
            "{round}: {refused:?}"
        );
        // Her groups make her an operator, but `Operate` is refused in a data-only session.
        let refused = execute(&run, session, checkpoint(), PORTAL, &act_as)
            .await
            .expect_err("a checkpoint");
        assert_eq!(
            error_class(&refused),
            "KRISHIV_IMPERSONATION_DATA_ONLY",
            "{round}: {refused:?}"
        );
        // An operator by her groups, but without `Monitor`: her own rows only.
        let rows = execute(&run, session, sql(PRINCIPALS), PORTAL, &act_as)
            .await
            .expect("data stays readable");
        assert_eq!(rows, [["alice"]], "{round}");
    }
    // The service's own session keeps its role.
    let own = "3f9c5a74-0e2d-4b8a-81f4-7d6e5c4b3a21";
    let rows = execute(&run, own, sql(PRINCIPALS), PORTAL, &[])
        .await
        .expect("portal");
    assert!(rows.contains(&vec!["carol".to_owned()]), "{rows:?}");
    // It passes the privilege check and meets the refusal of an empty function.
    let refused = execute(&run, own, register(), PORTAL, &[])
        .await
        .expect_err("an empty function");
    assert!(
        error_class(&refused).starts_with("CONNECT_INVALID_PLAN"),
        "{refused:?}"
    );
}

/// Without act-as, neither the service nor the end user reaches a data-only session or its
/// running operation: they are other owners, so nothing of it runs under their own privileges.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_data_only_session_is_not_reached_without_act_as() {
    const OPERATION: &str = "9b1c2d3e-4f50-4a61-8b72-0c1d2e3f4a5b";
    let run = start_configured(
        true,
        true,
        SessionLimits::default(),
        &[(
            "krishiv.auth.principals.portal.impersonationDataOnly",
            "true",
        )],
    )
    .await;
    let act_as = [(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")];
    let reattachable = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        operation_id: Some(OPERATION.to_owned()),
        plan: Some(sql("SELECT 'ok'")),
        request_options: vec![pb::execute_plan_request::RequestOption {
            request_option: Some(
                pb::execute_plan_request::request_option::RequestOption::ReattachOptions(
                    pb::ReattachOptions { reattachable: true },
                ),
            ),
        }],
        ..Default::default()
    };
    responses(&run, "ExecutePlan", reattachable, PORTAL, &act_as)
        .await
        .expect("portal for alice");
    let reattach = || pb::ReattachExecuteRequest {
        session_id: SESSION.to_owned(),
        operation_id: OPERATION.to_owned(),
        ..Default::default()
    };
    for (who, token) in [("portal", PORTAL), ("alice", ALICE)] {
        let status = execute(&run, SESSION, sql("SELECT 'ok'"), token, &[])
            .await
            .expect_err("another owner's session");
        assert_eq!(
            error_class(&status),
            "INVALID_HANDLE.SESSION_NOT_FOUND",
            "{who}"
        );
        let status = responses(&run, "ReattachExecute", reattach(), token, &[])
            .await
            .expect_err("another owner's operation");
        assert_eq!(
            error_class(&status),
            "INVALID_HANDLE.SESSION_NOT_FOUND",
            "{who}"
        );
    }
    // The operation is still there for the identity that started it.
    let again = responses(&run, "ReattachExecute", reattach(), PORTAL, &act_as)
        .await
        .expect("the same act-as identity");
    let rows: Vec<_> = again.iter().flat_map(string_rows).collect();
    assert_eq!(rows, [["ok"]], "the reattached operation's own result");
    assert_eq!(run.manager.counts().live, 1);
}

/// The clone of a data-only session is data-only too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clone_of_a_data_only_session_is_data_only() {
    const CLONE: &str = "7f8e9d0c-2b3a-4c5d-8e6f-1a2b3c4d5e6f";
    let run = start_configured(
        true,
        true,
        SessionLimits::default(),
        &[(
            "krishiv.auth.principals.portal.impersonationDataOnly",
            "true",
        )],
    )
    .await;
    let act_as = [(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")];
    execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, &act_as)
        .await
        .expect("portal for alice");
    let mut request = tonic::Request::new(pb::CloneSessionRequest {
        session_id: SESSION.to_owned(),
        new_session_id: Some(CLONE.to_owned()),
        user_context: Some(pb::UserContext {
            user_id: "mallory".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {PORTAL}").parse().expect("ascii"),
    );
    for (k, v) in act_as {
        request.metadata_mut().append(k, v.parse().expect("ascii"));
    }
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let cloned = grpc
        .unary(
            request,
            "/spark.connect.SparkConnectService/CloneSession"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::CloneSessionRequest, pb::CloneSessionResponse>::default(),
        )
        .await
        .expect("clone")
        .into_inner();
    assert_eq!(cloned.new_session_id, CLONE);
    let rows = execute(&run, CLONE, sql("SELECT 'ok'"), PORTAL, &act_as)
        .await
        .expect("the clone reads");
    assert_eq!(rows, [["ok"]]);
    let register = pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(pb::command::CommandType::RegisterFunction(Box::default())),
        }))),
    };
    let refused = execute(&run, CLONE, register, PORTAL, &act_as)
        .await
        .expect_err("client code in the clone");
    assert_eq!(error_class(&refused), "KRISHIV_IMPERSONATION_DATA_ONLY");
}

/// Review M2 (A12): a server without authentication refuses act-as metadata instead of
/// serving it as its local user.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_authentication_refuses_act_as() {
    let run = start_with(true, false, SessionLimits::default()).await;
    for metadata in [
        &[(ACT_AS_USER, "alice")][..],
        &[(ACT_AS_GROUPS, "analysts")][..],
        &[(ACT_AS_TOKEN, "e30.e30.c2ln")][..],
    ] {
        assert_impersonation_denied(
            execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, metadata).await,
        );
    }
    assert_eq!(run.manager.counts().live, 0, "no session for a refusal");
    // Without act-as metadata the local user is served as before.
    execute(&run, SESSION, sql("SELECT 'ok'"), PORTAL, &[])
        .await
        .expect("the local user");
}

const PLATFORM_TAG: &str = krishiv_session::auth::PLATFORM_TAG_HEADER;

/// [`start`] whose `portal` may also set the platform tag `space_id`.
async fn start_tagging() -> Running {
    start_configured(
        true,
        true,
        SessionLimits::default(),
        &[("krishiv.auth.principals.portal.platformTags", "space_id")],
    )
    .await
}

/// ADR 0075 part C: the tag is the request's own, and the statement's row holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_is_booked_under_the_platform_tag_of_its_request() {
    let run = start_tagging().await;
    let act = (ACT_AS_USER, "alice");
    for (query, tag) in [
        ("SELECT 'a' AS booked_probe", Some("space_id=sp-1")),
        ("SELECT 'b' AS booked_probe", None),
        ("SELECT 'c' AS booked_probe", Some("space_id=sp%202")),
    ] {
        let metadata: Vec<_> = [act]
            .into_iter()
            .chain(tag.map(|t| (PLATFORM_TAG, t)))
            .collect();
        execute(&run, SESSION, sql(query), PORTAL, &metadata)
            .await
            .expect(query);
    }
    let rows = execute(
        &run,
        SESSION,
        sql(
            "SELECT coalesce(platform_tags['space_id'], '-') AS s, CAST(size(tags) AS STRING) AS n \
             FROM system.queries WHERE query_text LIKE concat('%booked', '_probe') ORDER BY submitted_at",
        ),
        PORTAL,
        &[act],
    )
    .await
    .expect("own queries");
    assert_eq!(rows, [["sp-1", "0"], ["-", "0"], ["sp 2", "0"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_platform_tag_is_refused_without_the_right_or_a_user_to_act_for() {
    let act = (ACT_AS_USER, "alice");
    let tag = (PLATFORM_TAG, "space_id=sp-1");
    let run = start(true).await;
    assert_impersonation_denied(
        execute(&run, SESSION, sql("SELECT 'x'"), PORTAL, &[act, tag]).await,
    );
    let run = start_tagging().await;
    for (token, metadata) in [
        // No user to act for.
        (PORTAL, vec![tag]),
        // A user who may not act for anyone, for itself and for another.
        (CAROL, vec![tag]),
        (CAROL, vec![act, tag]),
        // Malformed, repeated, and a key that is not the platform's.
        (PORTAL, vec![act, (PLATFORM_TAG, "sp-1")]),
        (PORTAL, vec![act, (PLATFORM_TAG, "space_id=")]),
        (PORTAL, vec![act, tag, tag]),
        (PORTAL, vec![act, (PLATFORM_TAG, "team=red")]),
    ] {
        let result = execute(&run, SESSION, sql("SELECT 'x'"), token, &metadata).await;
        assert!(result.is_err(), "{metadata:?}");
        assert_impersonation_denied(result);
    }
}

/// A reattach reads the operation of the tag it started under, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reattach_with_another_platform_tag_is_refused() {
    const OPERATION: &str = "7c1b7a52-0a4e-4c5b-9a43-0d1f3a5b6c7d";
    let run = start_tagging().await;
    let send = |tag: Option<&'static str>, reattach: bool| {
        let channel = run.channel.clone();
        async move {
            let mut grpc = tonic::client::Grpc::new(channel);
            grpc.ready().await.expect("ready");
            let mut metadata = tonic::metadata::MetadataMap::new();
            metadata.insert(
                "authorization",
                format!("Bearer {PORTAL}").parse().expect("ascii"),
            );
            metadata.insert(ACT_AS_USER, "alice".parse().expect("ascii"));
            if let Some(tag) = tag {
                metadata.insert(PLATFORM_TAG, tag.parse().expect("ascii"));
            }
            let answer = if reattach {
                let mut request = tonic::Request::new(pb::ReattachExecuteRequest {
                    session_id: SESSION.to_owned(),
                    operation_id: OPERATION.to_owned(),
                    ..Default::default()
                });
                *request.metadata_mut() = metadata;
                grpc
                    .server_streaming(
                        request,
                        "/spark.connect.SparkConnectService/ReattachExecute"
                            .parse()
                            .expect("path"),
                        tonic_prost::ProstCodec::<
                            pb::ReattachExecuteRequest,
                            pb::ExecutePlanResponse,
                        >::default(),
                    )
                    .await
            } else {
                let mut request = tonic::Request::new(pb::ExecutePlanRequest {
                    session_id: SESSION.to_owned(),
                    operation_id: Some(OPERATION.to_owned()),
                    plan: Some(sql("SELECT 'r' AS r")),
                    request_options: vec![pb::execute_plan_request::RequestOption {
                        request_option: Some(
                            pb::execute_plan_request::request_option::RequestOption::ReattachOptions(
                                pb::ReattachOptions { reattachable: true },
                            ),
                        ),
                    }],
                    ..Default::default()
                });
                *request.metadata_mut() = metadata;
                grpc.server_streaming(
                    request,
                    "/spark.connect.SparkConnectService/ExecutePlan"
                        .parse()
                        .expect("path"),
                    tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
                )
                .await
            }?;
            let mut stream = answer.into_inner();
            let mut responses = 0;
            while stream.message().await?.is_some() {
                responses += 1;
            }
            Ok::<usize, tonic::Status>(responses)
        }
    };
    assert!(send(Some("space_id=sp-1"), false).await.expect("runs") > 0);
    let refused = send(Some("space_id=sp-2"), true)
        .await
        .expect_err("another tag");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert_eq!(error_class(&refused), "KRISHIV_AUTH_IMPERSONATION_DENIED");
    // The refusal left the operation as it was: its own tag, or none, reads it again.
    assert!(send(Some("space_id=sp-1"), true).await.expect("same tag") > 0);
    assert!(send(None, true).await.expect("no tag") > 0);
}

/// Review m4: the pinned groups are a set, so their order does not matter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pinned_groups_are_a_set() {
    let run = start(true).await;
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts,eng")],
    )
    .await
    .expect("portal for alice");
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "eng,analysts,eng")],
    )
    .await
    .expect("the same groups in another order");
    assert_eq!(run.manager.counts().live, 1);
}

/// Review m1: the groups a front end sends do not multiply the per-principal session cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_groups_do_not_multiply_the_session_cap() {
    let limits = SessionLimits {
        max_sessions_per_principal: 1,
        ..SessionLimits::default()
    };
    let run = start_with(true, true, limits).await;
    execute(
        &run,
        SESSION,
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice")],
    )
    .await
    .expect("the first session of alice through portal");
    let status = execute(
        &run,
        "4a0d6b85-1f3e-4c9b-92a5-8e7f6d5c4b32",
        sql("SELECT 'ok'"),
        PORTAL,
        &[(ACT_AS_USER, "alice"), (ACT_AS_GROUPS, "analysts")],
    )
    .await
    .expect_err("a second session past the cap");
    assert_eq!(error_class(&status), "KRISHIV_SESSION_LIMIT");
    // alice herself has her own cap.
    execute(
        &run,
        "5b1e7c96-2a4f-4d0c-a3b6-9f8e7d6c5b43",
        sql("SELECT 'ok'"),
        ALICE,
        &[],
    )
    .await
    .expect("alice's own session");
}

/// Signed act-as assertions end to end (unit I3): the plain metadata sent beside an assertion
/// reaches the server's check (`act_as::resolve` passes it on), so a disagreeing part is
/// refused.
#[cfg(feature = "oidc")]
mod signed {
    use std::io::{Read as _, Write as _};
    use std::time::{SystemTime, UNIX_EPOCH};

    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_SHA256, RsaKeyPair};

    use super::*;

    const AUDIENCE: &str = "krishiv-act-as";

    fn b64(bytes: &[u8]) -> String {
        const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let mut acc = 0u32;
            for (i, b) in chunk.iter().enumerate() {
                acc |= u32::from(*b) << (16 - 8 * i);
            }
            for i in 0..=chunk.len() {
                out.push(char::from(A[((acc >> (18 - 6 * i)) & 63) as usize]));
            }
        }
        out
    }

    /// `(n, e)` of an RSA public key's DER (`RSAPublicKey ::= SEQUENCE { n INTEGER, e INTEGER }`).
    fn rsa_components(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
        fn tlv(d: &[u8]) -> (&[u8], &[u8]) {
            let (len, head) = match d[1] {
                l if l < 0x80 => (usize::from(l), 2),
                0x81 => (usize::from(d[2]), 3),
                0x82 => (usize::from(d[2]) << 8 | usize::from(d[3]), 4),
                other => unreachable!("DER length form {other:#x}"),
            };
            (&d[head..head + len], &d[head + len..])
        }
        let (seq, _) = tlv(der);
        let (n, rest) = tlv(seq);
        let (e, _) = tlv(rest);
        let strip = |v: &[u8]| {
            v.iter()
                .skip_while(|b| **b == 0)
                .copied()
                .collect::<Vec<_>>()
        };
        (strip(n), strip(e))
    }

    /// A loopback HTTP server answering every request with the JWK set of `key`; its base URL.
    fn serve_jwks(key: &RsaKeyPair) -> String {
        let (n, e) = rsa_components(key.public_key().as_ref());
        let body = serde_json::json!({"keys": [{
            "kty": "RSA", "kid": "k1", "use": "sig", "alg": "RS256", "n": b64(&n), "e": b64(&e),
        }]})
        .to_string();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind jwks");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request);
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        base
    }

    /// An RS256 assertion from `issuer` for the end user `sub` in `groups`, acted by `actor`.
    fn assertion(
        key: &RsaKeyPair,
        issuer: &str,
        sub: &str,
        groups: &[&str],
        actor: &str,
    ) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        let header = serde_json::json!({"alg": "RS256", "typ": "JWT", "kid": "k1"});
        let claims = serde_json::json!({
            "iss": issuer, "aud": AUDIENCE, "sub": sub, "groups": groups,
            "iat": now, "exp": now + 120, "jti": "assert-1", "act": {"sub": actor},
        });
        let input = format!(
            "{}.{}",
            b64(header.to_string().as_bytes()),
            b64(claims.to_string().as_bytes())
        );
        let mut sig = vec![0; key.public_modulus_len()];
        key.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input.as_bytes(),
            &mut sig,
        )
        .expect("sign");
        format!("{input}.{}", b64(&sig))
    }

    struct Signed {
        run: Running,
        key: RsaKeyPair,
        issuer: String,
    }

    impl Signed {
        fn token(&self, sub: &str, groups: &[&str]) -> String {
            assertion(&self.key, &self.issuer, sub, groups, "portal")
        }
    }

    /// [`start`] with signed assertions on, their keys from a loopback JWK set.
    async fn start_signed() -> Signed {
        start_signed_with(&[]).await
    }

    /// [`start_signed`] and the further auth settings `extra`.
    async fn start_signed_with(extra: &[(&str, &str)]) -> Signed {
        let key = RsaKeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).expect("RSA key");
        let base = serve_jwks(&key);
        let issuer = format!("{base}/");
        let jwks = format!("{base}/jwks");
        let mut settings = vec![
            ("krishiv.auth.impersonation.signedAssertion", "true"),
            (
                "krishiv.auth.impersonation.assertion.issuer",
                issuer.as_str(),
            ),
            ("krishiv.auth.impersonation.assertion.audience", AUDIENCE),
            (
                "krishiv.auth.impersonation.assertion.jwksUri",
                jwks.as_str(),
            ),
            (
                "krishiv.auth.impersonation.assertion.allowInsecureIssuer",
                "true",
            ),
        ];
        settings.extend_from_slice(extra);
        let run = start_configured(true, true, SessionLimits::default(), &settings).await;
        Signed { run, key, issuer }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signed_assertion_acts_for_its_end_user_with_agreeing_metadata() {
        let s = start_signed().await;
        let token = s.token("alice", &["analysts"]);
        // As an analyst alice is an operator, who sees every principal's sessions.
        let own = format!("{OWN_SESSIONS} WHERE principal = 'alice'");
        let rows = execute(
            &s.run,
            SESSION,
            sql(&own),
            PORTAL,
            &[(ACT_AS_TOKEN, &token), (ACT_AS_USER, "alice")],
        )
        .await
        .expect("portal acts for alice by assertion");
        assert_eq!(rows, [["alice", "portal", "mallory"]]);
        assert_eq!(s.run.auth.impersonation_counts(), counts(1, 0));
    }

    /// A signed assertion goes through the same rule as the plain metadata.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signed_assertion_gets_the_same_role_cap() {
        let s = start_signed_with(&GATEWAY).await;
        execute(&s.run, SESSION, sql("SELECT 'ok'"), CAROL, &[])
            .await
            .expect("carol");
        for (session, group, sees_carol) in [
            ("2e8b4f63-9d1c-4a7f-b0e3-6c5d4b3a2f10", "analysts", true),
            ("3f9c5a74-0e2d-4b8a-81f4-7d6e5c4b3a21", "helpers", false),
        ] {
            let token = s.token("alice", &[group]);
            let rows = execute(
                &s.run,
                session,
                sql(PRINCIPALS),
                PORTAL,
                &[(ACT_AS_TOKEN, &token)],
            )
            .await
            .expect("portal acts for alice by assertion");
            let carol = rows.contains(&vec!["carol".to_owned()]);
            assert_eq!(carol, sees_carol, "{group}: {rows:?}");
        }
    }

    /// A session opened by a signed assertion is data-only as one opened by metadata is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signed_assertion_opens_a_data_only_session() {
        let s = start_signed_with(&[(
            "krishiv.auth.principals.portal.impersonationDataOnly",
            "true",
        )])
        .await;
        execute(&s.run, SESSION, sql("SELECT 'ok'"), CAROL, &[])
            .await
            .expect("carol");
        let token = s.token("alice", &["analysts"]);
        let act_as = [(ACT_AS_TOKEN, token.as_str())];
        let session = "2e8b4f63-9d1c-4a7f-b0e3-6c5d4b3a2f10";
        let register = pb::Plan {
            op_type: Some(OpType::Command(Box::new(pb::Command {
                command_type: Some(pb::command::CommandType::RegisterFunction(Box::default())),
            }))),
        };
        let refused = execute(&s.run, session, register, PORTAL, &act_as)
            .await
            .expect_err("client code");
        assert_eq!(error_class(&refused), "KRISHIV_IMPERSONATION_DATA_ONLY");
        // An operator by her groups, but without `Monitor`: her own rows only.
        let rows = execute(&s.run, session, sql(PRINCIPALS), PORTAL, &act_as)
            .await
            .expect("data stays readable");
        assert_eq!(rows, [["alice"]]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_beside_an_assertion_that_disagrees_is_refused() {
        let s = start_signed().await;
        let token = s.token("alice", &["analysts"]);
        // Another user; then other groups for the same user: both disagree with the assertion.
        for beside in [
            &[(ACT_AS_TOKEN, token.as_str()), (ACT_AS_USER, "bob")][..],
            &[
                (ACT_AS_TOKEN, token.as_str()),
                (ACT_AS_USER, "alice"),
                (ACT_AS_GROUPS, "admins"),
            ][..],
        ] {
            assert_impersonation_denied(
                execute(&s.run, SESSION, sql("SELECT 'ok'"), PORTAL, beside).await,
            );
        }
        assert_eq!(s.run.auth.impersonation_counts(), counts(0, 2));
        assert_eq!(s.run.manager.counts().live, 0, "no session for a refusal");
    }
}
