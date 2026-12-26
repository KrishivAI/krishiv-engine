// SPDX-License-Identifier: Apache-2.0
//! The session-open check's HTTP client against an in-process stub `platformd`, and its settings.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_common::secret::SecretString;
use krishiv_connect_server::auth::SessionOpenCheck;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, CheckKind, CheckSubject, DenyReason, ProgramIdentity,
};
use krishiv_session::session_grant::{
    GrantDenial, GrantError, GrantKeeper, GrantRef, SessionGrant,
};
use serde_json::{Value, json};

use super::{AccessCheckConfig, HttpAccessCheck, MAX_BODY, parse_answer, request_body};

const ROUTE: &str = "/internal/compute/v1/access:check";

/// What the stub answers and what it saw.
#[derive(Debug, Clone)]
struct Reply {
    status: StatusCode,
    body: String,
    delay: Duration,
}

#[derive(Default)]
struct Seen {
    paths: Vec<String>,
    bodies: Vec<Value>,
    authorization: Vec<String>,
}

struct Platform {
    addr: SocketAddr,
    reply: Arc<Mutex<Reply>>,
    seen: Arc<Mutex<Seen>>,
    _task: tokio::task::JoinHandle<()>,
}

impl Platform {
    async fn start(reply: Reply) -> Self {
        let reply = Arc::new(Mutex::new(reply));
        let seen = Arc::new(Mutex::new(Seen::default()));
        let (r, s) = (Arc::clone(&reply), Arc::clone(&seen));
        let app = Router::new().fallback(post(
            move |uri: axum::http::Uri, headers: HeaderMap, body: Bytes| {
                let (r, s) = (Arc::clone(&r), Arc::clone(&s));
                async move {
                    {
                        let mut s = s.lock().unwrap();
                        s.paths.push(uri.path().to_owned());
                        s.bodies
                            .push(serde_json::from_slice(&body).unwrap_or(Value::Null));
                        s.authorization.push(
                            headers
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or_default()
                                .to_owned(),
                        );
                    }
                    let reply = r.lock().unwrap().clone();
                    tokio::time::sleep(reply.delay).await;
                    (reply.status, reply.body)
                }
            },
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            addr,
            reply,
            seen,
            _task: task,
        }
    }

    fn set(&self, status: StatusCode, body: impl Into<String>) {
        *self.reply.lock().unwrap() = Reply {
            status,
            body: body.into(),
            delay: Duration::ZERO,
        };
    }

    fn url(&self) -> String {
        format!("http://{}{ROUTE}", self.addr)
    }
}

fn ok(body: impl Into<String>) -> Reply {
    Reply {
        status: StatusCode::OK,
        body: body.into(),
        delay: Duration::ZERO,
    }
}

fn request() -> AccessCheckRequest {
    AccessCheckRequest::token(
        "cmp-1",
        "00000000-0000-4000-8000-000000000001",
        CheckSubject {
            name: "alice".to_owned(),
            tenant: Some("acme".to_owned()),
            method: Some("token"),
            delegated_by: None,
        },
    )
}

struct Fixture {
    platform: Platform,
    dir: tempfile::TempDir,
    client: HttpAccessCheck,
}

impl Fixture {
    async fn new(reply: Reply) -> Self {
        Self::with_timeout(reply, super::TIMEOUT).await
    }

    async fn with_timeout(reply: Reply, timeout: Duration) -> Self {
        let platform = Platform::start(reply).await;
        let dir = tempfile::tempdir().unwrap();
        let token_file = dir.path().join("token");
        std::fs::write(&token_file, "member-token-1\n").unwrap();
        let config = AccessCheckConfig {
            url: platform.url(),
            token_file,
            ca_file: None,
            compute_id: "cmp-1".to_owned(),
            grants: true,
        };
        let client = HttpAccessCheck::with_timeout(&config, timeout).unwrap();
        Self {
            platform,
            dir,
            client,
        }
    }

    async fn check(&self) -> Result<AccessCheckAnswer, String> {
        self.client
            .check(&request())
            .await
            .map_err(|away| away.detail)
    }
}

#[tokio::test]
async fn an_allowed_answer_and_what_the_request_carries() {
    let f = Fixture::new(ok(r#"{"allowed": true, "principal": {"name": "alice",
        "tenant": "acme", "groups": ["eng"], "role": "user"}, "grant": {"id": "grant-0123456789abcdefgh",
        "lifetime_seconds": 900}}"#))
    .await;
    let AccessCheckAnswer::Allowed {
        principal, grant, ..
    } = f.check().await.unwrap()
    else {
        panic!("allowed");
    };
    let p = principal.unwrap();
    assert_eq!(
        (p.name.as_str(), p.tenant.as_deref()),
        ("alice", Some("acme"))
    );
    assert_eq!(p.groups, ["eng"]);
    assert_eq!(
        grant.unwrap().into_inner().expose_secret(),
        "grant-0123456789abcdefgh"
    );
    let seen = f.platform.seen.lock().unwrap();
    assert_eq!(seen.authorization, ["Bearer member-token-1"]);
    assert_eq!(
        seen.bodies[0],
        json!({"kind": "token", "compute_id": "cmp-1", "verb": "RUN",
            "session_id": "00000000-0000-4000-8000-000000000001",
            "subject": {"name": "alice", "tenant": "acme", "method": "token"}, "grant": true})
    );
}

#[test]
fn the_app_is_in_the_body_only_when_there_is_one() {
    assert!(request_body(&request()).get("acting_app").is_none());
    let body = request_body(&request().with_acting_app(Some("orders".to_owned())));
    assert_eq!(body["acting_app"], "orders");
    assert_eq!(body["subject"]["name"], "alice");
}

#[test]
fn a_certificates_delegate_is_in_the_body() {
    let mut r = request();
    r.subject.method = Some("certificate");
    r.subject.delegated_by = Some("spiffe://inst/platformd/statements".to_owned());
    assert_eq!(
        request_body(&r),
        json!({"kind": "token", "compute_id": "cmp-1", "verb": "RUN",
            "session_id": "00000000-0000-4000-8000-000000000001",
            "subject": {"name": "alice", "tenant": "acme", "method": "certificate"},
            "delegated_by": "spiffe://inst/platformd/statements"})
    );
}

#[test]
fn a_programs_body_names_the_token_and_the_certificate_and_no_tenant() {
    let mut r = request();
    r.kind = CheckKind::Program;
    r.subject.method = None;
    r.actor = Some("agent-7".to_owned());
    r.jti = Some("jti-1".to_owned());
    r.program = Some(ProgramIdentity {
        name: "krishiv-dataplane/platform-mcp".to_owned(),
        sha256: "ab".repeat(32),
    });
    assert_eq!(
        request_body(&r),
        json!({"kind": "program", "compute_id": "cmp-1", "verb": "RUN",
            "session_id": "00000000-0000-4000-8000-000000000001",
            "subject": {"name": "alice"}, "actor": "agent-7", "jti": "jti-1",
            "program": {"name": "krishiv-dataplane/platform-mcp", "sha256": "ab".repeat(32)}})
    );
}

#[tokio::test]
async fn a_denial_carries_its_reason() {
    let f = Fixture::new(ok(r#"{"allowed": false, "reason": "token_not_live"}"#)).await;
    assert_eq!(
        f.check().await.unwrap(),
        AccessCheckAnswer::Denied(DenyReason::TokenNotLive)
    );
}

#[tokio::test]
async fn a_refusal_without_a_known_reason_is_still_a_denial() {
    let f = Fixture::new(ok("{}")).await;
    let long = format!(r#"{{"allowed": false, "reason": "{}"}}"#, "é".repeat(100));
    let cut = "é".repeat(64);
    for (body, sent) in [
        (r#"{"allowed": false}"#, None),
        (r#"{"allowed": false, "reason": null}"#, None),
        (r#"{"allowed": false, "reason": "nope"}"#, Some("nope")),
        (r#"{"allowed": false, "reason": 7}"#, Some("7")),
        (long.as_str(), Some(cut.as_str())),
    ] {
        f.platform.set(StatusCode::OK, body);
        assert_eq!(
            f.check().await.unwrap(),
            AccessCheckAnswer::Denied(DenyReason::Unrecognized(sent.map(str::to_owned))),
            "{body}"
        );
    }
}

#[tokio::test]
async fn every_unusable_answer_is_away() {
    let f = Fixture::new(ok("{}")).await;
    for (status, body) in [
        (StatusCode::INTERNAL_SERVER_ERROR, r#"{"allowed": true}"#),
        (
            StatusCode::FORBIDDEN,
            r#"{"allowed": false, "reason": "no_run"}"#,
        ),
        (StatusCode::OK, "not json"),
        (StatusCode::OK, "[]"),
        (StatusCode::OK, "{}"),
        (StatusCode::OK, r#"{"allowed": "yes"}"#),
        (
            StatusCode::OK,
            r#"{"allowed": true, "principal": {"name": "a"}}"#,
        ),
        (StatusCode::OK, r#"{"allowed": true, "actor": 7}"#),
    ] {
        f.platform.set(status, body);
        assert!(f.check().await.is_err(), "{status} {body} must be away");
    }
    f.platform.set(
        StatusCode::OK,
        format!(
            "{{\"allowed\": true, \"actor\": \"{}\"}}",
            "x".repeat(MAX_BODY)
        ),
    );
    assert!(f.check().await.unwrap_err().contains("too long"));
}

#[tokio::test]
async fn a_slow_platform_is_away() {
    let mut reply = ok(r#"{"allowed": true}"#);
    reply.delay = Duration::from_secs(5);
    let f = Fixture::with_timeout(reply, Duration::from_millis(100)).await;
    assert!(f.check().await.is_err());
}

#[tokio::test]
async fn the_token_file_is_read_for_every_call() {
    let f = Fixture::new(ok(r#"{"allowed": true}"#)).await;
    f.check().await.unwrap();
    std::fs::write(f.dir.path().join("token"), "member-token-2").unwrap();
    f.check().await.unwrap();
    assert_eq!(
        f.platform.seen.lock().unwrap().authorization,
        ["Bearer member-token-1", "Bearer member-token-2"]
    );
    std::fs::write(f.dir.path().join("token"), "  \n").unwrap();
    assert!(f.check().await.unwrap_err().contains("empty"));
    std::fs::remove_file(f.dir.path().join("token")).unwrap();
    assert!(f.check().await.unwrap_err().contains("token file"));
    assert_eq!(f.platform.seen.lock().unwrap().authorization.len(), 2);
}

#[tokio::test]
async fn a_refused_member_token_is_told_apart_from_an_absent_platform() {
    let f = Fixture::new(ok("{}")).await;
    for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
        f.platform.set(status, "");
        let detail = f.check().await.unwrap_err();
        assert!(detail.contains("member token"), "{status}: {detail}");
    }
    f.platform.set(StatusCode::SERVICE_UNAVAILABLE, "");
    let detail = f.check().await.unwrap_err();
    assert!(!detail.contains("member token"), "{detail}");
}

#[tokio::test]
async fn a_rewritten_ca_file_is_read_again_and_a_bad_one_keeps_the_last() {
    let platform = Platform::start(ok(r#"{"allowed": true}"#)).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t"), "tok").unwrap();
    let ca = dir.path().join("ca.pem");
    let good = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../krishiv-session/tests/fixtures/tls/ca.pem"
    ))
    .unwrap();
    std::fs::write(&ca, &good).unwrap();
    let client = HttpAccessCheck::new(&AccessCheckConfig {
        url: platform.url(),
        token_file: dir.path().join("t"),
        ca_file: Some(ca.clone()),
        compute_id: "c".to_owned(),
        grants: true,
    })
    .unwrap();
    let first = client.built_stamp();
    client.check(&request()).await.unwrap();
    // A bad rewrite keeps the last good client, and is not retried until the file changes.
    std::fs::write(&ca, "not a certificate, and longer than nothing").unwrap();
    client.check(&request()).await.unwrap();
    let bad = client.built_stamp();
    assert_ne!(bad, first);
    // A good rewrite (another length) builds a new client.
    let mut again = good.clone();
    again.extend_from_slice(b"\n");
    std::fs::write(&ca, &again).unwrap();
    client.check(&request()).await.unwrap();
    let rebuilt = client.built_stamp();
    assert_ne!(rebuilt, bad);
    // A file that is gone keeps the last good client too (the cleared stamp is what makes the
    // warning one per change), and is read again once it is back.
    std::fs::remove_file(&ca).unwrap();
    for _ in 0..2 {
        client.check(&request()).await.unwrap();
        assert_eq!(client.built_stamp(), None);
    }
    std::fs::write(&ca, &good).unwrap();
    client.check(&request()).await.unwrap();
    assert!(client.built_stamp().is_some());
}

#[tokio::test]
async fn nobody_listening_is_away() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t"), "tok").unwrap();
    let client = HttpAccessCheck::new(&AccessCheckConfig {
        url: format!("http://{addr}{ROUTE}"),
        token_file: dir.path().join("t"),
        ca_file: None,
        compute_id: "c".to_owned(),
        grants: true,
    })
    .unwrap();
    assert!(client.check(&request()).await.is_err());
}

#[test]
fn a_program_request_names_its_fields() {
    let mut r = request();
    r.actor = Some("bob".to_owned());
    r.jti = Some("j-1".to_owned());
    r.program = Some(
        krishiv_connect_server::auth::session_open::ProgramIdentity {
            name: "agent/reader".to_owned(),
            sha256: "ab".repeat(32),
        },
    );
    let body = request_body(&r);
    assert_eq!(body["actor"], "bob");
    assert_eq!(body["jti"], "j-1");
    assert_eq!(body["program"]["name"], "agent/reader");
    let token = request_body(&request());
    assert!(token.get("actor").is_none() && token.get("program").is_none());
}

#[test]
fn nulls_are_absent_values() {
    let answer = parse_answer(
        br#"{"allowed": true, "principal": null, "actor": null, "grant": null}"#,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(
        answer,
        AccessCheckAnswer::Allowed {
            principal: None,
            actor: None,
            delegated_by: None,
            acting_app: None,
            grant: None,
        }
    );
    let answer = parse_answer(
        br#"{"allowed": true, "principal": {"name": "a", "role": "r", "tenant": null}}"#,
        Instant::now(),
    )
    .unwrap();
    let AccessCheckAnswer::Allowed { principal, .. } = answer else {
        panic!("allowed");
    };
    assert!(principal.unwrap().groups.is_empty());
    assert!(
        parse_answer(
            br#"{"allowed": true, "principal": {"name": "a", "role": "r", "groups": [1]}}"#,
            Instant::now()
        )
        .is_err()
    );
    assert!(
        parse_answer(
            br#"{"allowed": true, "principal": {"name": "a", "role": "r", "groups": "g"}}"#,
            Instant::now()
        )
        .is_err()
    );
}

fn config(pairs: &[(&str, &str)]) -> Config {
    let mut c = Config::new();
    for (k, v) in pairs {
        c.set(k, v).unwrap();
    }
    c
}

fn class_of(pairs: &[(&str, &str)]) -> ErrorClass {
    AccessCheckConfig::from_config(&config(pairs))
        .unwrap_err()
        .error_class()
}

const URL: &str = "krishiv.platform.accessCheck.url";
const TOKEN: &str = "krishiv.platform.accessCheck.tokenFile";
const CA: &str = "krishiv.platform.accessCheck.caFile";
const ID: &str = "krishiv.compute.id";
const GRANTS: &str = "krishiv.platform.accessCheck.grants";

#[test]
fn settings_are_read_and_checked() {
    assert_eq!(AccessCheckConfig::from_config(&config(&[])).unwrap(), None);
    assert_eq!(
        AccessCheckConfig::from_config(&config(&[(URL, "  ")])).unwrap(),
        None
    );
    let c = AccessCheckConfig::from_config(&config(&[
        (
            URL,
            "https://platformd.internal:8443/internal/compute/v1/access:check",
        ),
        (TOKEN, "/run/krishiv/member-token"),
        (CA, "/etc/krishiv/platform-ca.pem"),
        (ID, "cmp-1"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(c.compute_id, "cmp-1");
    assert!(!c.grants, "off unless asked for");
    let on = config(&[
        (URL, "https://h/x"),
        (TOKEN, "/t"),
        (ID, "c"),
        (GRANTS, "true"),
    ]);
    assert!(AccessCheckConfig::from_config(&on).unwrap().unwrap().grants);
    assert_eq!(
        c.ca_file.unwrap().to_str(),
        Some("/etc/krishiv/platform-ca.pem")
    );
    for url in [
        "http://127.0.0.1:9/x",
        "http://[::1]:9/x",
        "HTTP://127.0.0.1/x",
    ] {
        assert!(
            AccessCheckConfig::from_config(&config(&[(URL, url), (TOKEN, "/t"), (ID, "c")]))
                .unwrap()
                .is_some(),
            "{url}"
        );
    }
    let bad = ErrorClass::KrishivInvalidConfigValue;
    for url in [
        "http://localhost:9/x",
        "http://10.0.0.1/x",
        "https://u:p@host/x",
        "https://host/x?token=1",
        "https://host/x#f",
        "ftp://host/x",
        "host/x",
        "https:///x",
    ] {
        assert_eq!(
            class_of(&[(URL, url), (TOKEN, "/t"), (ID, "c")]),
            bad,
            "{url}"
        );
    }
    // No compute id, or no token file: a startup error.
    assert_eq!(class_of(&[(URL, "https://h/x"), (TOKEN, "/t")]), bad);
    assert_eq!(class_of(&[(URL, "https://h/x"), (ID, "c")]), bad);
}

#[test]
fn a_bad_ca_file_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = AccessCheckConfig {
        url: "https://h/x".to_owned(),
        token_file: dir.path().join("t"),
        ca_file: Some(dir.path().join("missing.pem")),
        compute_id: "c".to_owned(),
        grants: true,
    };
    let class = |c: &AccessCheckConfig| HttpAccessCheck::new(c).unwrap_err().error_class();
    assert_eq!(class(&c), ErrorClass::KrishivInvalidConfigValue);
    let empty = dir.path().join("empty.pem");
    std::fs::write(&empty, "").unwrap();
    c.ca_file = Some(empty);
    assert_eq!(class(&c), ErrorClass::KrishivInvalidConfigValue);
}

const GRANT: &str = "grant-0123456789abcdefgh";
const NEXT: &str = "grant-next-0123456789abc";
const SESSION: &str = "0123456789abcdef0123456789abcdef";

fn session_grant(id: &str) -> SessionGrant {
    SessionGrant::new(SecretString::from(id.to_owned()), 900, Instant::now()).unwrap()
}

fn alice() -> Principal {
    let mut p = Principal::new("alice", PrincipalKind::User).with_actor("agent-7");
    p.tenant = Some("acme".to_owned());
    p.delegated_by = Some("runner".to_owned());
    p
}

/// A renewal answer for `alice()`, with some fields replaced.
fn renewal(change: &Value) -> String {
    let mut answer = json!({
        "allowed": true,
        "principal": {"name": "alice", "tenant": "acme", "groups": [], "role": "user"},
        "actor": "agent-7",
        "delegated_by": "runner",
        "grant": {"id": NEXT, "lifetime_seconds": 900},
    });
    for (key, value) in change.as_object().unwrap() {
        answer[key] = value.clone();
    }
    answer.to_string()
}

async fn renew(f: &Fixture) -> Result<SessionGrant, GrantError> {
    let (grant, principal) = (session_grant(GRANT), alice());
    f.client
        .renew(GrantRef {
            session: SESSION,
            grant: &grant,
            principal: &principal,
        })
        .await
}

#[test]
fn the_grant_routes_are_beside_the_check() {
    let check = "https://platform.internal/internal/compute/v1/access:check";
    assert_eq!(
        super::beside(check, "session-grants:renew"),
        "https://platform.internal/internal/compute/v1/session-grants:renew"
    );
}

#[test]
fn a_malformed_grant_is_dropped_and_the_session_opens_without_one() {
    for grant in [
        json!({"id": "g", "lifetime_seconds": 900}),
        json!({"id": GRANT, "lifetime_seconds": 0}),
        json!({"id": GRANT, "lifetime_seconds": "900"}),
        json!({"id": GRANT}),
        json!({"id": 7, "lifetime_seconds": 900}),
        json!("grant"),
    ] {
        let body = json!({"allowed": true, "grant": grant}).to_string();
        let answer = parse_answer(body.as_bytes(), Instant::now()).unwrap();
        let AccessCheckAnswer::Allowed { grant, .. } = answer else {
            panic!("allowed");
        };
        assert!(grant.is_none(), "{body}");
    }
}

#[tokio::test]
async fn a_renewal_names_the_session_the_grant_and_everyone_in_it() {
    let f = Fixture::new(ok(renewal(&json!({})))).await;
    let next = renew(&f).await.unwrap();
    assert_eq!(next.expose_secret(), NEXT);
    assert!(next.is_live(Instant::now()));
    let seen = f.platform.seen.lock().unwrap();
    assert_eq!(seen.paths, ["/internal/compute/v1/session-grants:renew"]);
    assert_eq!(seen.authorization, ["Bearer member-token-1"]);
    assert_eq!(
        seen.bodies[0],
        json!({
            "compute_id": "cmp-1",
            "session_id": SESSION,
            "grant_id": GRANT,
            "subject": {"name": "alice"},
            "delegated_by": "runner",
            "actor": "agent-7",
        })
    );
}

/// The platform keeps a grant's id, and answers with its own tenant.
#[tokio::test]
async fn a_renewal_may_keep_the_id_and_name_another_tenant() {
    let f = Fixture::new(ok(renewal(&json!({
        "principal": {"name": "alice", "tenant": "other", "groups": [], "role": "user"},
        "grant": {"id": GRANT, "lifetime_seconds": 600},
    }))))
    .await;
    assert_eq!(renew(&f).await.unwrap().expose_secret(), GRANT);
}

/// A platform without grants refuses a field it does not know.
#[tokio::test]
async fn without_the_setting_no_grant_is_asked_for() {
    let mut f = Fixture::new(ok(r#"{"allowed": true}"#)).await;
    f.client = HttpAccessCheck::new(&AccessCheckConfig {
        url: f.platform.url(),
        token_file: f.dir.path().join("token"),
        ca_file: None,
        compute_id: "cmp-1".to_owned(),
        grants: false,
    })
    .unwrap();
    f.check().await.unwrap();
    let seen = f.platform.seen.lock().unwrap();
    assert_eq!(seen.bodies[0], request_body(&request()));
    assert!(seen.bodies[0].get("grant").is_none());
}

#[tokio::test]
async fn what_a_refused_renewal_means() {
    let f = Fixture::new(ok("")).await;
    for (reason, denial) in [
        ("deactivated", GrantDenial::NotAllowed),
        ("unknown_grant", GrantDenial::Unknown),
        ("no_run", GrantDenial::NotAllowed),
        ("a_reason_of_a_later_platform", GrantDenial::NotAllowed),
    ] {
        f.platform.set(
            StatusCode::OK,
            json!({"allowed": false, "reason": reason}).to_string(),
        );
        assert_eq!(
            renew(&f).await.unwrap_err(),
            GrantError::Denied(denial),
            "{reason}"
        );
    }
}

#[tokio::test]
async fn a_renewal_for_someone_else_or_without_a_grant_is_no_answer() {
    let f = Fixture::new(ok("")).await;
    for change in [
        json!({"principal": {"name": "mallory", "tenant": "acme", "groups": [], "role": "user"}}),
        json!({"principal": null}),
        json!({"actor": null}),
        json!({"actor": "agent-8"}),
        json!({"delegated_by": null}),
        json!({"delegated_by": "other"}),
        json!({"grant": null}),
        json!({"grant": {"id": "short", "lifetime_seconds": 900}}),
    ] {
        f.platform.set(StatusCode::OK, renewal(&change));
        assert_eq!(renew(&f).await.unwrap_err(), GrantError::Away, "{change}");
    }
    f.platform.set(StatusCode::SERVICE_UNAVAILABLE, "");
    assert_eq!(renew(&f).await.unwrap_err(), GrantError::Away);
}

#[tokio::test]
async fn a_close_is_confirmed_by_any_success_and_may_name_no_grant() {
    let f = Fixture::new(ok("{}")).await;
    let grant = session_grant(GRANT);
    f.client.close(SESSION, Some(&grant)).await.unwrap();
    f.platform.set(StatusCode::NO_CONTENT, "");
    f.client.close(SESSION, None).await.unwrap();
    f.platform.set(StatusCode::BAD_GATEWAY, "");
    let failed = f.client.close(SESSION, None).await;
    assert_eq!(failed.unwrap_err(), GrantError::Away);
    let seen = f.platform.seen.lock().unwrap();
    assert!(
        seen.paths
            .iter()
            .all(|p| p == "/internal/compute/v1/session-grants:close")
    );
    assert_eq!(
        seen.bodies[..2],
        [
            json!({"compute_id": "cmp-1", "session_id": SESSION, "grant_id": GRANT}),
            json!({"compute_id": "cmp-1", "session_id": SESSION}),
        ]
    );
}

/// A redirect would carry the member token and the grant to another host.
#[tokio::test]
async fn a_redirect_is_not_followed() {
    let other = Platform::start(ok(renewal(&json!({})))).await;
    let target = other.url();
    let app = Router::new().fallback(post(move || {
        let target = target.clone();
        async move { (StatusCode::TEMPORARY_REDIRECT, [("location", target)]) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut f = Fixture::new(ok("")).await;
    f.client = HttpAccessCheck::new(&AccessCheckConfig {
        url: format!("http://{addr}{ROUTE}"),
        token_file: f.dir.path().join("token"),
        ca_file: None,
        compute_id: "cmp-1".to_owned(),
        grants: true,
    })
    .unwrap();
    assert_eq!(renew(&f).await.unwrap_err(), GrantError::Away);
    let closed = f.client.close(SESSION, None).await;
    assert_eq!(closed.unwrap_err(), GrantError::Away);
    assert!(f.check().await.is_err());
    assert!(other.seen.lock().unwrap().paths.is_empty());
    task.abort();
}

#[tokio::test]
async fn the_renewal_of_an_app_session_names_the_app_and_takes_no_answer_without_it() {
    let principal = alice().with_acting_app("orders");
    for (change, fits) in [
        (json!({"acting_app": "orders"}), true),
        (json!({}), false),
        (json!({"acting_app": "billing"}), false),
    ] {
        let f = Fixture::new(ok(renewal(&change))).await;
        let grant = session_grant(GRANT);
        let renewed = f
            .client
            .renew(GrantRef {
                session: SESSION,
                grant: &grant,
                principal: &principal,
            })
            .await;
        assert_eq!(renewed.is_ok(), fits, "{change}");
        let seen = f.platform.seen.lock().unwrap();
        assert_eq!(seen.bodies[0]["acting_app"], "orders");
    }
}
