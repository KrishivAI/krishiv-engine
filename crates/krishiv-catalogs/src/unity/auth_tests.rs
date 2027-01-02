// SPDX-License-Identifier: Apache-2.0
//! Unity Catalog authentication (design `0.4-unity.md` §2, UC-5): the client-credentials grant with UC's defaults,
//! one retry after a 401 to a renewable token, the delegated exchange at the server's own token endpoint, against the
//! fake server with a scripted token endpoint.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::SecretString;
use url::Url;

use super::{DelegationLimits, RestAuth, RestCaller, SubjectToken, UnityClient, UnityConfig};
use crate::http_test_server::{Reply, Seen, Server, serve};

const EXCHANGE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const SCHEMAS: &str = "/api/2.1/unity-catalog/schemas";
const UC_TOKENS: &str = "/api/1.0/unity-control/auth/tokens";
const ACCESS: &str = "urn:ietf:params:oauth:token-type:access_token";

/// What Unity Catalog's `AuthService.grantToken` (v0.7.0) refuses: a requested type other than an access token, a
/// subject type other than an id or access token, any actor, a field outside `OAuthTokenExchangeForm`.
fn uc_refuses(f: &[(String, String)]) -> bool {
    const KNOWN: [&str; 7] = [
        "grant_type",
        "scope",
        "requested_token_type",
        "subject_token",
        "subject_token_type",
        "actor_token",
        "actor_token_type",
    ];
    field(f, "requested_token_type") != Some(ACCESS)
        || !matches!(
            field(f, "subject_token_type"),
            Some(ACCESS | "urn:ietf:params:oauth:token-type:id_token")
        )
        || field(f, "actor_token_type").is_some()
        || field(f, "actor_token").is_some()
        || f.iter().any(|(k, _)| !KNOWN.contains(&k.as_str()))
}

fn path(seen: &Seen) -> &str {
    seen.target.split('?').next().unwrap_or("")
}

fn form(seen: &Seen) -> Vec<(String, String)> {
    url::form_urlencoded::parse(seen.body.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

fn field<'a>(form: &'a [(String, String)], name: &str) -> Option<&'a str> {
    form.iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// A UC server and its IdP: `/idp/token` and the server's own `auth/tokens` issue `cc<n>` for client credentials
/// and `x<n>` for an exchange (a `bad*` subject token is refused); the catalog refuses a bearer it was told to
/// (`refuse_first` 401s to `tok-cc0`) and answers every other request with an empty listing.
fn uc_and_idp(refuse_first: usize) -> (Server, Arc<AtomicUsize>) {
    let issued = Arc::new(AtomicUsize::new(0));
    let n = Arc::clone(&issued);
    let refusals = Arc::new(AtomicUsize::new(refuse_first));
    let server = serve(move |r| match path(r) {
        "/idp/token" | UC_TOKENS => {
            let f = form(r);
            let i = n.fetch_add(1, Ordering::SeqCst);
            match field(&f, "grant_type") {
                Some("client_credentials") if field(&f, "client_secret") == Some("wrong") => {
                    Reply::Json(
                        401,
                        r#"{"error": "invalid_client", "error_description": "secret wrong"}"#
                            .into(),
                    )
                }
                Some("client_credentials") => Reply::Json(
                    200,
                    format!(
                        r#"{{"access_token": "tok-cc{i}", "token_type": "Bearer", "expires_in": 3600}}"#
                    ),
                ),
                Some(EXCHANGE) if path(r) == UC_TOKENS && uc_refuses(&f) => {
                    Reply::Json(400, r#"{"error": "invalid_request"}"#.into())
                }
                Some(EXCHANGE)
                    if field(&f, "subject_token").is_some_and(|s| s.starts_with("bad")) =>
                {
                    Reply::Json(400, r#"{"error": "invalid_grant"}"#.into())
                }
                Some(EXCHANGE) => Reply::Json(
                    200,
                    format!(
                        r#"{{"access_token": "x{i}", "token_type": "Bearer", "expires_in": 3600}}"#
                    ),
                ),
                _ => Reply::Json(400, r#"{"error": "unsupported_grant_type"}"#.into()),
            }
        }
        _ if r.header("authorization") == Some("Bearer tok-cc0")
            && refusals
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |c| c.checked_sub(1))
                .is_ok() =>
        {
            Reply::Json(401, r#"{"error_code": "UNAUTHENTICATED"}"#.into())
        }
        _ => Reply::Json(200, r#"{"schemas": []}"#.into()),
    });
    (server, issued)
}

fn config(server: &Server, auth: RestAuth) -> UnityConfig {
    let mut c = UnityConfig::new(&server.base, "unity").unwrap();
    c.allow_http = true;
    c.auth = auth;
    c
}

fn idp(server: &Server) -> Url {
    Url::parse(&format!("{}/idp/token", server.base)).unwrap()
}

fn client_credentials(server: &Server, secret: &str, scope: Option<&str>) -> RestAuth {
    RestAuth::ClientCredentials {
        client_id: Some("krishiv".into()),
        client_secret: SecretString::new(secret),
        token_endpoint: Some(idp(server)),
        scope: scope.map(str::to_owned),
        extra: Vec::new(),
    }
}

fn client(server: &Server, auth: RestAuth) -> UnityClient {
    UnityClient::new("uc", config(server, auth)).unwrap()
}

/// The bearer of every catalog request (not the token endpoint's).
fn bearers(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|s| path(s) == SCHEMAS)
        .map(|s| s.header("authorization").unwrap_or("").to_owned())
        .collect()
}

fn token_forms(server: &Server) -> Vec<(String, Vec<(String, String)>)> {
    server
        .seen()
        .iter()
        .filter(|s| path(s) != SCHEMAS)
        .map(|s| (path(s).to_owned(), form(s)))
        .collect()
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

#[test]
fn client_credentials_take_the_declared_endpoint_and_all_apis_and_are_reused() {
    let (server, _) = uc_and_idp(0);
    let c = client(&server, client_credentials(&server, "s3cret", None));
    c.list_schemas().unwrap();
    c.list_schemas().unwrap();
    assert_eq!(bearers(&server), ["Bearer tok-cc0", "Bearer tok-cc0"]);
    let forms = token_forms(&server);
    assert_eq!(forms.len(), 1, "one grant, reused: {forms:?}");
    let (at, f) = &forms[0];
    assert_eq!(at, "/idp/token");
    assert_eq!(field(f, "grant_type"), Some("client_credentials"));
    assert_eq!(field(f, "client_id"), Some("krishiv"));
    assert_eq!(field(f, "client_secret"), Some("s3cret"));
    assert_eq!(field(f, "scope"), Some("all-apis"), "UC's default scope");
}

#[test]
fn a_declared_scope_replaces_the_default() {
    let (server, _) = uc_and_idp(0);
    client(&server, client_credentials(&server, "s", Some("sql")))
        .list_schemas()
        .unwrap();
    assert_eq!(field(&token_forms(&server)[0].1, "scope"), Some("sql"));
}

#[test]
fn a_401_drops_the_client_credentials_token_and_retries_once() {
    let (server, _) = uc_and_idp(1);
    let c = client(&server, client_credentials(&server, "s", None));
    c.list_schemas().unwrap();
    assert_eq!(bearers(&server), ["Bearer tok-cc0", "Bearer tok-cc1"]);
    assert_eq!(token_forms(&server).len(), 2);
}

#[test]
fn a_second_401_is_a_failure_not_a_loop() {
    let refusing = serve(|r| match path(r) {
        "/idp/token" => Reply::Json(
            200,
            r#"{"access_token": "t", "token_type": "Bearer", "expires_in": 3600}"#.into(),
        ),
        _ => Reply::Json(401, r#"{"error_code": "UNAUTHENTICATED"}"#.into()),
    });
    let e = client(&refusing, client_credentials(&refusing, "s", None))
        .list_schemas()
        .unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    assert_eq!(bearers(&refusing).len(), 2, "the first try and one retry");
}

#[test]
fn a_static_token_is_not_retried_after_a_401() {
    let refusing = serve(|_| Reply::Json(401, r#"{"error_code": "UNAUTHENTICATED"}"#.into()));
    let e = client(&refusing, RestAuth::Token(SecretString::new("static")))
        .list_schemas()
        .unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    assert_eq!(bearers(&refusing), ["Bearer static"]);
}

#[test]
fn refused_client_credentials_are_the_catalogs_failure_without_the_idps_text() {
    let (server, _) = uc_and_idp(0);
    let e = client(&server, client_credentials(&server, "wrong", None))
        .list_schemas()
        .unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    let text = e.to_string();
    assert!(text.contains("refused the client credentials"), "{text}");
    assert!(
        !text.contains("secret wrong") && !text.contains("wrong\""),
        "{text}"
    );
    assert!(
        bearers(&server).is_empty(),
        "no catalog request without a token"
    );
}

#[test]
fn client_credentials_without_a_token_endpoint_are_refused_naming_the_spark_option() {
    let mut c = UnityConfig::new("https://uc.example", "unity").unwrap();
    c.auth = RestAuth::ClientCredentials {
        client_id: Some("id".into()),
        client_secret: SecretString::new("s"),
        token_endpoint: None,
        scope: None,
        extra: Vec::new(),
    };
    let e = c.validate().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivInvalidConfigValue);
    assert!(e.to_string().contains("auth.oauth.uri"), "{e}");
    assert_eq!(
        class(&UnityClient::new("uc", c).unwrap_err()),
        ErrorClass::KrishivInvalidConfigValue
    );
}

#[test]
fn a_plain_http_token_endpoint_needs_allow_http() {
    let mut c = UnityConfig::new("https://uc.example", "unity").unwrap();
    c.auth = RestAuth::ClientCredentials {
        client_id: None,
        client_secret: SecretString::new("s"),
        token_endpoint: Some(Url::parse("http://idp.example/token").unwrap()),
        scope: None,
        extra: Vec::new(),
    };
    assert_eq!(
        class(&c.validate().unwrap_err()),
        ErrorClass::KrishivUnsupportedFeature
    );
    c.auth = RestAuth::ClientCredentials {
        client_id: None,
        client_secret: SecretString::new("s"),
        token_endpoint: Some(Url::parse("https://u:p@idp.example/token").unwrap()),
        scope: None,
        extra: Vec::new(),
    };
    assert_eq!(
        class(&c.validate().unwrap_err()),
        ErrorClass::KrishivInvalidConfigValue
    );
    c.auth = RestAuth::ClientCredentials {
        client_id: None,
        client_secret: SecretString::new("s"),
        token_endpoint: Some(Url::parse("https://idp.example/token#frag").unwrap()),
        scope: None,
        extra: Vec::new(),
    };
    assert_eq!(
        class(&c.validate().unwrap_err()),
        ErrorClass::KrishivInvalidConfigValue
    );
}

fn delegated(token_endpoint: Option<Url>) -> RestAuth {
    RestAuth::Delegated {
        forward: false,
        audience: "uc".into(),
        token_endpoint,
        scope: None,
        actor: None,
        client: None,
        limits: DelegationLimits::default(),
    }
}

fn user(subject: Option<&str>) -> RestCaller {
    RestCaller::user(
        "uc/alice".into(),
        "alice".into(),
        None,
        "oidc",
        subject.map(|t| {
            SubjectToken::new(
                SecretString::new(t),
                false,
                vec!["uc".into()],
                [7; 16],
                SystemTime::now() + Duration::from_secs(3600),
            )
        }),
    )
}

#[test]
fn a_delegated_exchange_without_an_endpoint_goes_to_the_servers_own() {
    let (server, _) = uc_and_idp(0);
    let c = client(&server, delegated(None));
    c.list_schemas_as(&user(Some("alice-id"))).unwrap();
    assert_eq!(bearers(&server), ["Bearer x0"]);
    let forms = token_forms(&server);
    assert_eq!(forms.len(), 1, "{forms:?}");
    let (at, f) = &forms[0];
    assert_eq!(at, UC_TOKENS);
    assert_eq!(field(f, "grant_type"), Some(EXCHANGE));
    assert_eq!(field(f, "subject_token"), Some("alice-id"));
    assert_eq!(field(f, "requested_token_type"), Some(ACCESS));
    assert_eq!(field(f, "subject_token_type"), Some(ACCESS));
    assert_eq!(field(f, "audience"), None);
    assert_eq!(field(f, "actor_token"), None);
}

#[test]
fn a_delegated_exchange_with_an_actor_is_refused_at_declaration() {
    let mut auth = delegated(None);
    if let RestAuth::Delegated { actor, .. } = &mut auth {
        *actor = Some(("krishiv".into(), SecretString::new("s")));
    }
    let mut c = UnityConfig::new("http://127.0.0.1:1", "main").unwrap();
    c.allow_http = true;
    c.auth = auth;
    let e = c.validate().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivInvalidConfigValue);
    assert!(e.to_string().contains("actorToken"), "{e}");
    // The fake `AuthService` refuses an actor token on its own too (with or without its type).
    let actor_only = [
        ("grant_type".to_owned(), EXCHANGE.to_owned()),
        ("subject_token".to_owned(), "s".to_owned()),
        ("subject_token_type".to_owned(), ACCESS.to_owned()),
        ("requested_token_type".to_owned(), ACCESS.to_owned()),
        ("actor_token".to_owned(), "a".to_owned()),
    ];
    assert!(uc_refuses(&actor_only));
    assert!(!uc_refuses(&actor_only[..4]));
}

/// The server's own exchange has no place for a client login, so a configuration that names one is refused; an
/// identity provider's endpoint takes it.
#[test]
fn a_client_login_needs_a_declared_endpoint() {
    for (endpoint, taken) in [(None, false), (Some("http://127.0.0.1:1/token"), true)] {
        let mut auth = delegated(endpoint.map(|e| Url::parse(e).unwrap()));
        if let RestAuth::Delegated { client, .. } = &mut auth {
            *client = Some(("krishiv".into(), SecretString::new("hidden")));
        }
        let mut c = UnityConfig::new("http://127.0.0.1:1", "main").unwrap();
        c.allow_http = true;
        c.auth = auth;
        let Err(e) = c.validate() else {
            assert!(taken, "{endpoint:?}");
            continue;
        };
        assert!(!taken, "{e}");
        assert_eq!(class(&e), ErrorClass::KrishivInvalidConfigValue);
        let text = e.to_string();
        assert!(
            text.contains("clientId") && !text.contains("hidden"),
            "{text}"
        );
    }
}

/// Review 58e797d8d F3: a declared `tokenEndpoint` is an RFC 8693 endpoint (an IdP), not Unity Catalog's
/// `AuthService`: it gets RFC 8693's form (a `jwt` subject, the `audience`, no `requested_token_type`).
#[test]
fn a_delegated_exchange_takes_a_declared_endpoint_in_rfc8693_form() {
    let (server, _) = uc_and_idp(0);
    let c = client(&server, delegated(Some(idp(&server))));
    c.list_schemas_as(&user(Some("alice-id"))).unwrap();
    assert_eq!(bearers(&server), ["Bearer x0"]);
    let forms = token_forms(&server);
    let (at, f) = &forms[0];
    assert_eq!(at, "/idp/token");
    assert_eq!(field(f, "grant_type"), Some(EXCHANGE));
    assert_eq!(field(f, "subject_token"), Some("alice-id"));
    assert_eq!(
        field(f, "subject_token_type"),
        Some("urn:ietf:params:oauth:token-type:jwt")
    );
    assert_eq!(field(f, "audience"), Some("uc"));
    assert_eq!(field(f, "requested_token_type"), None);
}

/// Review 58e797d8d F3: only the server's own exchange refuses an actor; a declared endpoint may take one, and it
/// is sent there (never to the catalog).
#[test]
fn an_actor_is_taken_with_a_declared_endpoint() {
    let (server, _) = uc_and_idp(0);
    let mut auth = delegated(Some(idp(&server)));
    if let RestAuth::Delegated { actor, .. } = &mut auth {
        *actor = Some(("krishiv".into(), SecretString::new("s")));
    }
    let c = client(&server, auth);
    c.list_schemas_as(&user(Some("alice-id"))).unwrap();
    assert_eq!(bearers(&server), ["Bearer x1"]);
    let forms = token_forms(&server);
    let exchange = forms
        .iter()
        .find(|(_, f)| field(f, "grant_type") == Some(EXCHANGE))
        .unwrap();
    assert_eq!(exchange.0, "/idp/token");
    assert_eq!(field(&exchange.1, "actor_token"), Some("tok-cc0"));
}

#[test]
fn a_delegated_catalog_never_falls_back_to_the_server_identity() {
    let (server, _) = uc_and_idp(0);
    let c = client(&server, delegated(None));
    for caller in [RestCaller::server(), user(None), user(Some("bad-token"))] {
        let e = c.list_schemas_as(&caller).unwrap_err();
        assert_eq!(
            class(&e),
            ErrorClass::KrishivCatalogDelegationUnavailable,
            "{caller:?}: {e}"
        );
        assert!(!e.to_string().contains("bad-token"), "{e}");
    }
    assert!(bearers(&server).is_empty(), "no catalog request at all");
}

#[test]
fn a_delegated_get_table_carries_the_exchanged_token() {
    let server = serve(|r| match path(r) {
        UC_TOKENS => Reply::Json(
            200,
            r#"{"access_token": "x-alice", "token_type": "Bearer", "expires_in": 3600}"#.into(),
        ),
        _ => Reply::Json(404, r#"{"error_code": "TABLE_NOT_FOUND"}"#.into()),
    });
    let c = client(&server, delegated(None));
    assert!(
        c.get_table_as(&user(Some("alice-id")), "default", "t")
            .unwrap()
            .is_none()
    );
    let seen = server.seen();
    let table = seen
        .iter()
        .find(|s| path(s).ends_with("/tables/unity.default.t"))
        .unwrap();
    assert_eq!(table.header("authorization"), Some("Bearer x-alice"));
}

#[test]
fn secrets_are_never_shown() {
    let (server, _) = uc_and_idp(0);
    let c = client(&server, client_credentials(&server, "hunter2", None));
    c.list_schemas().unwrap();
    // `tok-` is not hex, so no pointer address in the transport's `Debug` can hold the token by chance.
    let shown = format!("{c:?}");
    assert!(
        !shown.contains("hunter2") && !shown.contains("tok-cc0"),
        "{shown}"
    );
}
