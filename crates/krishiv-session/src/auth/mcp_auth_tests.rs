// SPDX-License-Identifier: Apache-2.0
//! Tests of the sign-in of the MCP HTTP endpoint ([`super::mcp_auth`]).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use serde_json::{Value, json};

use super::impersonation_tests::LogSink;
use super::mcp_issuer::McpSigner;
use super::mcp_tests::{LOCAL, MCP, good, oidc_token, with};
use super::oidc::unix_now;
use super::oidc_tests::{AUDIENCE, ISSUER, Source, jwks, rsa, rsa_jwk, server, settings};
use super::{
    AuthFailure, Authenticator, Credentials, McpAuth, McpHttpConfig, McpIssuer, McpUnauthorized,
    MintError, Revoke, RevokeError, Role, Surface, create_key_file,
};

const CLIENT: &[u8] = include_bytes!("../../tests/fixtures/tls/client.der");
const ETL: &str = "spiffe://krishiv.test/etl";
const PROGRAM: &[u8] = include_bytes!("../../tests/fixtures/tls/program.der");
const PLATFORM_MCP: &str = "spiffe://acme-install/krishiv-dataplane/platform-mcp";

fn peer() -> SocketAddr {
    SocketAddr::from(([10, 0, 0, 9], 50_000))
}

/// A folder with a signing key, and the settings that use it.
struct Setup {
    dir: tempfile::TempDir,
    source: Source,
}

impl Setup {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        create_key_file(&dir.path().join("key.pem")).unwrap();
        let source = Source::new(vec![Ok(jwks(&[rsa_jwk(rsa(), "k1")]))]);
        Self { dir, source }
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_owned()
    }

    fn pairs(&self) -> Vec<(String, String)> {
        [
            ("krishiv.mcp.http.enabled", "true".to_owned()),
            ("krishiv.mcp.audience", MCP.to_owned()),
            ("krishiv.mcp.revocation.file", self.path("revoked.json")),
            ("krishiv.mcp.issuer.enabled", "true".to_owned()),
            ("krishiv.mcp.issuer.url", LOCAL.to_owned()),
            ("krishiv.mcp.issuer.keyFile", self.path("key.pem")),
        ]
        .map(|(key, value)| (key.to_owned(), value))
        .to_vec()
    }

    /// The settings with `change` set, or removed when its value is empty.
    fn config(&self, change: &[(&str, &str)]) -> Result<Option<McpHttpConfig>, String> {
        let mut pairs = self.pairs();
        for (key, value) in change {
            pairs.retain(|(name, _)| name != key);
            if !value.is_empty() {
                pairs.push(((*key).to_owned(), (*value).to_owned()));
            }
        }
        let (config, _) = Config::from_pairs(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .map_err(|error| error.to_string())?;
        McpHttpConfig::from_config(&config).map_err(|error| {
            assert_eq!(error.error_class(), ErrorClass::KrishivInvalidConfigValue);
            error.to_string()
        })
    }

    fn try_auth(&self, change: &[(&str, &str)], auth: &[(&str, &str)]) -> Result<McpAuth, String> {
        let config = self.config(change)?.unwrap();
        let shared = Arc::new(server(&self.source, auth));
        McpAuth::new(&config, &settings(auth), shared).map_err(|error| error.to_string())
    }

    fn auth(&self) -> McpAuth {
        self.try_auth(&[], &[]).unwrap()
    }
}

fn log() -> (LogSink, tracing::subscriber::DefaultGuard) {
    let sink = LogSink::default();
    let writer = sink.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    (sink, tracing::subscriber::set_default(subscriber))
}

async fn call(auth: &McpAuth, token: &str) -> Result<super::McpCaller, McpUnauthorized> {
    let value = format!("Bearer {token}");
    auth.authenticate(peer(), &[value.as_bytes()], None).await
}

/// The address is blocked at the second wrong credential.
const SECOND_BLOCKS: &[(&str, &str)] = &[("krishiv.auth.failureThrottle.maxFailures", "2")];

#[test]
fn off_unless_enabled_and_the_defaults_are_the_documented_ones() {
    let setup = Setup::new();
    assert_eq!(setup.config(&[("krishiv.mcp.http.enabled", "")]), Ok(None));
    let config = setup.config(&[]).unwrap().unwrap();
    assert_eq!(config.audience, MCP);
    let limits = config.limits;
    assert_eq!(limits.max_rows, 10_000);
    assert_eq!(limits.max_bytes, 16 * 1024 * 1024);
    assert_eq!(limits.max_cost, None);
    assert_eq!(limits.timeout, Duration::from_secs(60));
    assert_eq!(limits.concurrent, 4);
    assert_eq!(limits.per_minute, 120);
    assert_eq!(limits.per_token, None);
}

#[test]
fn the_write_tool_is_off_unless_named_and_an_unknown_name_is_refused() {
    let setup = Setup::new();
    let with = |value| setup.config(&[("krishiv.mcp.http.writeTools", value)]);
    assert!(!setup.config(&[]).unwrap().unwrap().run_write);
    assert!(!with("").unwrap().unwrap().run_write);
    assert!(with("run_write").unwrap().unwrap().run_write);
    let refused = with("run_write, drop_table").unwrap_err();
    assert!(refused.contains("krishiv.mcp.http.writeTools"), "{refused}");
    assert!(refused.contains("drop_table"), "{refused}");
}

#[test]
fn an_incomplete_or_platform_setup_is_refused_by_the_key_at_fault() {
    let setup = Setup::new();
    for key in [
        "krishiv.mcp.audience",
        "krishiv.mcp.revocation.file",
        "krishiv.mcp.issuer.url",
        "krishiv.mcp.issuer.keyFile",
    ] {
        let error = setup.config(&[(key, "")]).unwrap_err();
        assert!(error.contains(key), "{key}: {error}");
    }
    for (key, value) in [
        ("krishiv.compute.id", "c-1"),
        (
            "krishiv.platform.accessCheck.url",
            "https://platform.example.test/check",
        ),
    ] {
        let error = setup.config(&[(key, value)]).unwrap_err();
        assert!(
            error.contains(key) && error.contains("platform's MCP"),
            "{error}"
        );
    }
}

#[test]
fn an_audience_or_issuer_another_surface_uses_is_refused() {
    let setup = Setup::new();
    for change in [
        ("krishiv.mcp.audience", AUDIENCE),
        ("krishiv.mcp.audience", "krishiv:cmp:c-1"),
        ("krishiv.mcp.audience", "krishiv:ws:w-1"),
        ("krishiv.mcp.issuer.url", ISSUER),
    ] {
        assert!(setup.try_auth(&[change], &[]).is_err(), "{change:?}");
    }
}

#[tokio::test]
async fn a_token_of_each_issuer_signs_in() {
    let setup = Setup::new();
    let auth = setup.auth();
    let caller = call(&auth, &oidc_token(&good(ISSUER, "analysts")))
        .await
        .unwrap();
    assert_eq!(
        (caller.issuer, caller.role),
        (McpIssuer::Oidc, Role::Operator)
    );

    let minted = auth.mint("root", "alice", Role::Viewer, None).unwrap();
    let caller = call(&auth, &minted.token).await.unwrap();
    assert_eq!(
        (caller.issuer, caller.role),
        (McpIssuer::Local, Role::Viewer)
    );
    assert_eq!(caller.principal, "alice");
    assert_eq!(caller.token_id, minted.token_id);
}

/// The local issuer is known to `/mcp` only: its token signs in nowhere else, even one with the SQL audience.
#[tokio::test]
async fn a_local_token_is_refused_on_every_other_surface() {
    let setup = Setup::new();
    let elsewhere = server(
        &setup.source,
        &[("krishiv.auth.failureThrottle.maxFailures", "100")],
    );
    let ask = async |token: &str, surface: Surface| {
        let credentials = Credentials::new(peer(), surface).with_bearer(token);
        elsewhere.authenticate(&credentials).await.is_ok()
    };
    let sql = oidc_token(&with(ISSUER, "aud", json!(AUDIENCE)));
    for url in [LOCAL, ISSUER] {
        for audience in [MCP, AUDIENCE] {
            let key = setup.dir.path().join("key.pem");
            let signer = McpSigner::open(url.to_owned(), audience.to_owned(), &key, None).unwrap();
            let token = signer
                .mint("alice", Role::Admin, 60, unix_now())
                .unwrap()
                .token;
            for surface in [
                Surface::Connect,
                Surface::FlightSql,
                Surface::Statement,
                Surface::Admin,
                Surface::Ui,
                Surface::Metrics,
            ] {
                assert!(ask(&sql, surface).await, "{surface:?}");
                assert!(!ask(&token, surface).await, "{url} {audience} {surface:?}");
            }
        }
    }
}

#[tokio::test]
async fn only_one_bearer_header_is_read() {
    let setup = Setup::new();
    let auth = setup.auth();
    let token = auth
        .mint("root", "alice", Role::Operator, None)
        .unwrap()
        .token;
    let ask = async |values: &[&str]| {
        let values: Vec<&[u8]> = values.iter().map(|value| value.as_bytes()).collect();
        auth.authenticate(peer(), &values, None).await.is_ok()
    };
    let good = format!("Bearer {token}");
    assert!(ask(&[&good]).await);
    assert!(ask(&[&format!("bearer {token}")]).await);
    assert!(!ask(&[]).await);
    assert!(!ask(&[&good, &good]).await);
    assert!(!ask(&[&format!("Basic {token}")]).await);
    assert!(!ask(&[&token]).await);
    assert!(!ask(&["Bearer "]).await);
}

/// A static token of the engine signs in elsewhere, never here, with or without a certificate.
#[tokio::test]
async fn a_static_token_is_refused() {
    const SECRET: &str = "cccccccccccccccccccccccccccccccccccccccc";
    let setup = Setup::new();
    let file = setup.dir.path().join("static-token");
    std::fs::write(&file, SECRET).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let secret = format!("file:{}", file.display());
    let ca = format!(
        "file:{}/tests/fixtures/tls/ca.pem",
        env!("CARGO_MANIFEST_DIR")
    );
    let settings = [
        ("krishiv.auth.tokens.etl.secret", secret.as_str()),
        ("krishiv.auth.tokens.etl.principal", ETL),
        ("krishiv.auth.tokens.etl.role", "admin"),
        ("krishiv.auth.clientCertificates", "optional"),
        ("krishiv.auth.clientCa", &ca),
        ("krishiv.auth.mtls.principalFrom", "san-uri"),
    ];
    let bearer = format!("Bearer {SECRET}");
    let elsewhere = server(&setup.source, &settings);
    let credentials = Credentials::new(peer(), Surface::Connect).with_bearer(SECRET);
    assert!(elsewhere.authenticate(&credentials).await.is_ok());
    let auth = setup.try_auth(&[], &settings).unwrap();
    for leaf in [None, Some(CLIENT)] {
        let asked = auth.authenticate(peer(), &[bearer.as_bytes()], leaf).await;
        assert!(asked.is_err(), "certificate: {}", leaf.is_some());
    }
}

#[tokio::test]
async fn a_certificate_must_name_the_principal_of_the_token() {
    let setup = Setup::new();
    let ca = format!(
        "file:{}/tests/fixtures/tls/ca.pem",
        env!("CARGO_MANIFEST_DIR")
    );
    let auth = setup
        .try_auth(
            &[],
            &[
                ("krishiv.auth.clientCertificates", "optional"),
                ("krishiv.auth.clientCa", &ca),
                ("krishiv.auth.mtls.principalFrom", "san-uri"),
            ],
        )
        .unwrap();
    let bearer = |principal| {
        let minted = auth.mint("root", principal, Role::Operator, None).unwrap();
        format!("Bearer {}", minted.token)
    };
    let (own, other) = (bearer(ETL), bearer("alice"));
    let ask = async |headers: &[&[u8]], leaf| auth.authenticate(peer(), headers, leaf).await;
    assert!(ask(&[own.as_bytes()], Some(CLIENT)).await.is_ok());
    assert!(ask(&[other.as_bytes()], None).await.is_ok());
    assert!(ask(&[other.as_bytes()], Some(CLIENT)).await.is_err());
    // A certificate alone signs nobody in, and one without a principal spoils a good token.
    assert!(ask(&[], Some(CLIENT)).await.is_err());
    assert!(ask(&[own.as_bytes()], Some(&[0x30, 0x00])).await.is_err());
}

/// Whether a token for `principal` signs in beside the certificate `leaf`, with the program role lists `lists`.
async fn beside_a_program(lists: &[(&str, &str)], principal: &str, leaf: &[u8]) -> bool {
    let setup = Setup::new();
    let ca = format!(
        "file:{}/tests/fixtures/tls/ca3.pem",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut settings = vec![
        ("krishiv.auth.clientCertificates", "optional"),
        ("krishiv.auth.clientCa", ca.as_str()),
        ("krishiv.auth.mtls.principalFrom", "san-uri"),
    ];
    settings.extend_from_slice(lists);
    let auth = setup.try_auth(&[], &settings).unwrap();
    let minted = auth.mint("root", principal, Role::Operator, None).unwrap();
    let bearer = format!("Bearer {}", minted.token);
    // The token alone is good, so a refusal comes from the certificate.
    let headers = [bearer.as_bytes()];
    let alone = auth.authenticate(peer(), &headers, None).await;
    assert!(alone.is_ok(), "{principal} without a certificate");
    auth.authenticate(peer(), &headers, Some(leaf))
        .await
        .is_ok()
}

#[tokio::test]
async fn the_program_role_lists_bind_the_certificate_beside_a_token() {
    const ROLE: &str = "krishiv-dataplane/platform-mcp";
    let trusted = [("krishiv.auth.program.trustedRoles", ROLE)];
    let confirmed = [("krishiv.auth.program.confirmedRoles", ROLE)];
    let unlisted = [("krishiv.auth.program.trustedRoles", "platformd/statements")];
    // Without lists, and as a trusted program, the certificate is a principal like any other.
    for lists in [&[][..], &trusted[..]] {
        assert!(beside_a_program(lists, PLATFORM_MCP, PROGRAM).await);
        assert!(!beside_a_program(lists, "alice", PROGRAM).await);
    }
    // No access check runs here, so a confirmed program is refused, even with a token of its own name.
    for principal in [PLATFORM_MCP, "alice"] {
        assert!(!beside_a_program(&confirmed, principal, PROGRAM).await);
    }
    // With a list set, a certificate on neither list is refused.
    assert!(!beside_a_program(&unlisted, PLATFORM_MCP, PROGRAM).await);
    assert!(!beside_a_program(&trusted, ETL, CLIENT).await);
}

#[tokio::test]
async fn wrong_credentials_count_toward_the_shared_throttle() {
    let setup = Setup::new();
    // Neither a missing nor an expired token is a guess.
    let config = setup.config(&[]).unwrap().unwrap();
    let shared = Arc::new(server(&setup.source, SECOND_BLOCKS));
    let auth = McpAuth::new(&config, &settings(SECOND_BLOCKS), Arc::clone(&shared)).unwrap();
    let mut old = with(ISSUER, "iat", json!(1_700_000_000));
    old["exp"] = json!(1_700_000_900);
    for _ in 0..4 {
        assert!(auth.authenticate(peer(), &[], None).await.is_err());
        assert!(call(&auth, &oidc_token(&old)).await.is_err());
    }
    assert_eq!(auth.check_throttle(peer()), Ok(()));
    for _ in 0..2 {
        assert_eq!(auth.check_throttle(peer()), Ok(()));
        assert!(call(&auth, "a.b.c").await.is_err());
    }
    assert_eq!(auth.check_throttle(peer()), Err(McpUnauthorized));
    // The other listeners refuse the address too, with a token that is good there.
    let good = oidc_token(&with(ISSUER, "aud", json!(AUDIENCE)));
    let credentials = Credentials::new(peer(), Surface::Connect).with_bearer(&good);
    let refused = shared.authenticate(&credentials).await;
    assert!(matches!(refused, Err(AuthFailure::Throttled)));
    let elsewhere = SocketAddr::from(([10, 0, 0, 10], 50_000));
    assert_eq!(auth.check_throttle(elsewhere), Ok(()));
}

#[tokio::test]
async fn an_unknown_key_is_fetched_once() {
    let setup = Setup {
        source: Source::new(vec![
            Ok(jwks(&[rsa_jwk(super::oidc_tests::rsa_other(), "k0")])),
            Ok(jwks(&[rsa_jwk(rsa(), "k1")])),
        ]),
        ..Setup::new()
    };
    let auth = setup.auth();
    assert!(
        call(&auth, &oidc_token(&good(ISSUER, "analysts")))
            .await
            .is_ok()
    );
    assert_eq!(setup.source.fetches(), 2);
}

#[tokio::test]
async fn a_revocation_holds_at_once_and_after_a_restart() {
    let setup = Setup::new();
    let auth = setup.auth();
    let mint = |principal| auth.mint("root", principal, Role::Operator, None).unwrap();
    let (one, two, bob) = (mint("alice"), mint("alice"), mint("bob"));
    auth.revoke("root", Revoke::Token(&one.token_id)).unwrap();
    assert!(call(&auth, &one.token).await.is_err());
    assert!(call(&auth, &two.token).await.is_ok());
    auth.revoke("root", Revoke::Principal("alice")).unwrap();
    assert!(call(&auth, &two.token).await.is_err());
    assert!(call(&auth, &bob.token).await.is_ok());

    drop(auth);
    let auth = setup.auth();
    assert!(call(&auth, &one.token).await.is_err());
    assert!(call(&auth, &two.token).await.is_err());
    assert!(call(&auth, &bob.token).await.is_ok());
}

/// `krishiv.mcp.issuer.previousKeyFile` keeps the tokens of the replaced key valid; without it they are refused.
#[tokio::test]
async fn a_token_of_the_previous_key_signs_in_only_while_that_key_is_configured() {
    let setup = Setup::new();
    let old = setup.auth();
    let token = old.mint("root", "alice", Role::Viewer, None).unwrap().token;
    drop(old);

    create_key_file(&setup.dir.path().join("new.pem")).unwrap();
    let (new, previous) = (setup.path("new.pem"), setup.path("key.pem"));
    let rotated = [
        ("krishiv.mcp.issuer.keyFile", new.as_str()),
        ("krishiv.mcp.issuer.previousKeyFile", previous.as_str()),
    ];
    let auth = setup.try_auth(&rotated, &[]).unwrap();
    assert_eq!(call(&auth, &token).await.unwrap().principal, "alice");
    let fresh = auth.mint("root", "bob", Role::Viewer, None).unwrap().token;
    drop(auth);

    let auth = setup.try_auth(&rotated[..1], &[]).unwrap();
    assert!(call(&auth, &token).await.is_err());
    assert_eq!(call(&auth, &fresh).await.unwrap().principal, "bob");
}

#[tokio::test]
async fn without_a_local_issuer_nothing_is_signed() {
    let setup = Setup::new();
    let auth = setup
        .try_auth(&[("krishiv.mcp.issuer.enabled", "false")], &[])
        .unwrap();
    assert_eq!(auth.jwks(), None);
    let refused = auth.mint("root", "alice", Role::Viewer, None);
    assert_eq!(refused, Err(MintError::NoIssuer));
    assert!(
        call(&auth, &oidc_token(&good(ISSUER, "analysts")))
            .await
            .is_ok()
    );
    // One server at a time holds the revocation file.
    drop(auth);
    assert!(setup.auth().jwks().is_some());
}

#[tokio::test]
async fn the_logs_name_the_reason_and_never_the_token() {
    let (sink, _guard) = log();
    let setup = Setup::new();
    let auth = setup.auth();
    assert!(
        sink.text().contains("15 minutes at most"),
        "{}",
        sink.text()
    );

    let minted = auth
        .mint("root", "alice", Role::Viewer, Some(Duration::from_secs(60)))
        .unwrap();
    auth.revoke("root", Revoke::Token(&minted.token_id))
        .unwrap();
    assert!(matches!(
        auth.revoke("root", Revoke::Token("")),
        Err(RevokeError::Name(_))
    ));
    assert!(call(&auth, &minted.token).await.is_err());
    let elsewhere = oidc_token(&with(ISSUER, "aud", json!(AUDIENCE)));
    assert!(call(&auth, &elsewhere).await.is_err());
    let no_id = oidc_token(&with(ISSUER, "jti", Value::Null));
    assert!(call(&auth, &no_id).await.is_err());

    let logged = sink.text();
    let audited: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains("krishiv::audit"))
        .collect();
    // One mint, one revocation (the refused one changed nothing), and the two real tokens misused.
    assert_eq!(audited.len(), 4, "{logged}");
    assert!(audited[0].contains("issued") && audited[0].contains(&minted.token_id));
    assert!(audited[1].contains("saved=true"), "{}", audited[1]);
    assert!(audited[2].contains("reason=\"revoked\""), "{}", audited[2]);
    assert!(audited[3].contains("reason=\"aud\""), "{}", audited[3]);
    assert!(logged.contains("reason=\"jti\""), "{logged}");
    for token in [&minted.token, &elsewhere, &no_id] {
        assert!(!logged.contains(token.as_str()), "{logged}");
    }
}

#[tokio::test]
async fn a_newer_token_does_not_bring_a_revoked_certificate_back() {
    let setup = Setup::new();
    let ca = format!(
        "file:{}/tests/fixtures/tls/ca.pem",
        env!("CARGO_MANIFEST_DIR")
    );
    let auth = setup
        .try_auth(
            &[],
            &[
                ("krishiv.auth.clientCertificates", "optional"),
                ("krishiv.auth.clientCa", &ca),
                ("krishiv.auth.mtls.principalFrom", "san-uri"),
                ("krishiv.auth.oidc.clockSkew", "0s"),
                // The revocation list allows for the larger of the two skews, and the
                // assertion's skew is accepted only with signed assertions configured.
                ("krishiv.auth.impersonation.signedAssertion", "true"),
                ("krishiv.auth.impersonation.assertion.issuer", ISSUER),
                (
                    "krishiv.auth.impersonation.assertion.audience",
                    "krishiv-assertions",
                ),
                ("krishiv.auth.impersonation.assertion.clockSkew", "0s"),
            ],
        )
        .unwrap();
    auth.revoke("root", Revoke::Principal(ETL)).unwrap();
    // A token issued after the revocation's second is accepted again; the certificate is not.
    std::thread::sleep(std::time::Duration::from_secs(2));
    let minted = auth.mint("root", ETL, Role::Operator, None).unwrap();
    let bearer = format!("Bearer {}", minted.token);
    let headers: &[&[u8]] = &[bearer.as_bytes()];
    assert!(auth.authenticate(peer(), headers, None).await.is_ok());
    assert!(
        auth.authenticate(peer(), headers, Some(CLIENT))
            .await
            .is_err()
    );
}
