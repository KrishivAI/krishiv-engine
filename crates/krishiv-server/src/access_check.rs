// SPDX-License-Identifier: Apache-2.0
//! The HTTP client of the platform's session-open check (MCP-E3 PR 1, SES-E1a; design
//! `design/0.3.3-MCP-E3-certificate-session-open.md` r-next §2-§3): `POST` of the JSON request to
//! `krishiv.platform.accessCheck.url` with the compute's member token as `Authorization: Bearer`,
//! one attempt within [`TIMEOUT`]. It implements `krishiv-connect-server`'s
//! [`SessionOpenCheck`]; `krishiv server` hands it to the session manager's gate.
//!
//! - `https://` trusts only `krishiv.platform.accessCheck.caFile`'s roots when set, else the
//!   system's; `http://` only to a loopback IP literal. No user info, query or fragment; no
//!   proxy, no redirect.
//! - The token file is read for every call, so a rotated member token needs no restart; it is
//!   never logged. The CA file is stat'ed on every call and the client rebuilt when it changed
//!   (a bad new file keeps the last good client). A 401 or 403 is logged as the member token
//!   refused, apart from any other status.
//! - `platformd` away: any status but 200, a body over [`MAX_BODY`] or that does not parse to the
//!   answer's shape, a timeout, a transport failure, an
//!   unreadable or empty token file.
//!
//! With `krishiv.platform.accessCheck.grants` it is also the [`GrantKeeper`] of the sessions the check admits (SES-E1b;
//! `design/platform-specs/ai-gateway.md` §4.0): the check asks with `grant: true`, and `session-grants:renew` and
//! `session-grants:close` are beside the check's own path on the same host, with the same token and rules. Without the
//! setting the request is what a platform without grants knows. A grant's lifetime counts from before its request was sent. A grant that cannot be read is not kept; it
//! does not refuse the open it came with.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use futures::future::BoxFuture;
use krishiv_common::config::{
    COMPUTE_ID, Config, ConfigEntry, ConfigValue, PLATFORM_ACCESS_CHECK_CA_FILE,
    PLATFORM_ACCESS_CHECK_GRANTS, PLATFORM_ACCESS_CHECK_TOKEN_FILE, PLATFORM_ACCESS_CHECK_URL,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::principal::Principal;
use krishiv_common::secret::SecretString;
use krishiv_connect_server::auth::SessionOpenCheck;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, CheckKind, DenyReason, Grant,
    PlatformAway,
};
use krishiv_session::session_grant::{
    GrantDenial, GrantError, GrantKeeper, GrantRef, SessionGrant,
};
use serde_json::{Map, Value, json};

/// The whole call's deadline (r-next §2 default; the platform's budget is p99 20 ms).
pub const TIMEOUT: Duration = Duration::from_secs(2);

/// The largest answer body read; a longer one is "away".
pub const MAX_BODY: usize = 64 * 1024;

/// `krishiv.platform.accessCheck.*` and `krishiv.compute.id`, read once at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessCheckConfig {
    /// The check's URL.
    pub url: String,
    /// The member token's file.
    pub token_file: PathBuf,
    /// The roots `https://` trusts; `None`: the system's.
    pub ca_file: Option<PathBuf>,
    /// This compute.
    pub compute_id: String,
    /// Ask for a grant with each session.
    pub grants: bool,
}

impl AccessCheckConfig {
    /// The check's settings, `None` when `krishiv.platform.accessCheck.url` is unset or empty.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a URL that is not `https://` or `http://` to a loopback
    /// IP literal, or that carries user info, a query or a fragment; for `krishiv.platform.accessCheck.tokenFile` unset (the file itself is read per call, so it may be written after the start);
    /// for a URL without an explicitly set `krishiv.compute.id`.
    pub fn from_config(config: &Config) -> Result<Option<Self>, KrishivError> {
        let Some(url) = non_empty(config, &PLATFORM_ACCESS_CHECK_URL) else {
            return Ok(None);
        };
        let url = parse_url(&url)?;
        let Some(compute_id) = non_empty(config, &COMPUTE_ID) else {
            return Err(invalid(
                &COMPUTE_ID,
                "",
                "the platform's session-open check needs this compute's id; set it explicitly",
            ));
        };
        let Some(token_file) = non_empty(config, &PLATFORM_ACCESS_CHECK_TOKEN_FILE) else {
            return Err(invalid(
                &PLATFORM_ACCESS_CHECK_TOKEN_FILE,
                "",
                "the platform's session-open check needs the member token's file",
            ));
        };
        let ca_file = non_empty(config, &PLATFORM_ACCESS_CHECK_CA_FILE).map(PathBuf::from);
        Ok(Some(Self {
            url,
            token_file: PathBuf::from(token_file),
            ca_file,
            compute_id,
            grants: matches!(
                config.get(&PLATFORM_ACCESS_CHECK_GRANTS),
                Some(ConfigValue::Bool(true))
            ),
        }))
    }
}

fn non_empty(config: &Config, entry: &ConfigEntry) -> Option<String> {
    match config.get(entry) {
        Some(ConfigValue::String(s)) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        _ => None,
    }
}

/// `raw` if it is a URL the check may call (module docs).
fn parse_url(raw: &str) -> Result<String, KrishivError> {
    // A URL may hold a credential: never echoed in an error.
    let shown = "<redacted>";
    let entry = &PLATFORM_ACCESS_CHECK_URL;
    let (scheme, rest) = raw.split_once("://").ok_or_else(|| {
        invalid(
            entry,
            shown,
            "expected https://host[:port]/path or http:// to a loopback address",
        )
    })?;
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() {
        return Err(invalid(entry, shown, "the URL names no host"));
    }
    if authority.contains('@') || rest.contains(['?', '#']) {
        return Err(invalid(
            entry,
            shown,
            "the URL may not carry user info, a query or a fragment",
        ));
    }
    match scheme.to_ascii_lowercase().as_str() {
        "https" => Ok(format!("https://{rest}")),
        "http" if is_loopback(authority) => Ok(format!("http://{rest}")),
        "http" => Err(invalid(
            entry,
            shown,
            "http:// is allowed only to a loopback IP address; use https://",
        )),
        _ => Err(invalid(
            entry,
            shown,
            "expected https://, or http:// to a loopback address",
        )),
    }
}

/// Whether `authority` (`host[:port]`) is a loopback IP literal (a name could resolve off the
/// host, where the plaintext call and its token would go).
fn is_loopback(authority: &str) -> bool {
    let host = if let Some(inner) = authority.strip_prefix('[') {
        inner.split(']').next().unwrap_or_default()
    } else {
        authority.rsplit_once(':').map_or(authority, |(h, _)| h)
    };
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn invalid(entry: &ConfigEntry, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", entry.key),
        reason: reason.to_owned(),
    }
    .into()
}

/// The check over HTTP (module docs).
#[derive(Debug)]
pub struct HttpAccessCheck {
    client: Mutex<Built>,
    url: String,
    renew_url: String,
    close_url: String,
    compute_id: String,
    grants: bool,
    token_file: PathBuf,
    ca_file: Option<PathBuf>,
    timeout: Duration,
}

/// The client and the stamp of the CA file it was built from (`None` without a CA file).
#[derive(Debug)]
struct Built {
    client: reqwest::Client,
    ca_stamp: Option<FileStamp>,
}

/// What tells a rewritten CA file: its modification time and length.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    modified: Option<SystemTime>,
    len: u64,
}

impl FileStamp {
    fn of(path: &Path) -> std::io::Result<Self> {
        let meta = std::fs::metadata(path)?;
        Ok(Self {
            modified: meta.modified().ok(),
            len: meta.len(),
        })
    }
}

impl HttpAccessCheck {
    /// A client for `config`, with the [`TIMEOUT`] deadline.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the CA file cannot be read or holds no certificate, or
    /// the client cannot be built.
    pub fn new(config: &AccessCheckConfig) -> Result<Self, KrishivError> {
        Self::with_timeout(config, TIMEOUT)
    }

    /// [`Self::new`] with another deadline (tests).
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn with_timeout(
        config: &AccessCheckConfig,
        timeout: Duration,
    ) -> Result<Self, KrishivError> {
        let built = build(&config.url, config.ca_file.as_deref(), timeout)?;
        Ok(Self {
            client: Mutex::new(built),
            url: config.url.clone(),
            renew_url: beside(&config.url, "session-grants:renew"),
            close_url: beside(&config.url, "session-grants:close"),
            compute_id: config.compute_id.clone(),
            grants: config.grants,
            token_file: config.token_file.clone(),
            ca_file: config.ca_file.clone(),
            timeout,
        })
    }

    /// The client to call with. The platform rewrites the CA file in place during the member's
    /// life (computes.md `update_trust`), so a changed file builds a new client; a file that no
    /// longer reads (a missing one included) or holds no certificate keeps the last good client,
    /// logged once per change.
    fn client(&self) -> reqwest::Client {
        let mut built = self
            .client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(path) = &self.ca_file {
            let now = match FileStamp::of(path) {
                Ok(stamp) => Some(stamp),
                Err(e) => {
                    if built.ca_stamp.take().is_some() {
                        tracing::warn!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            error = %e,
                            "platform access check: the CA file cannot be read; the last good one serves on"
                        );
                    }
                    None
                }
            };
            if now.is_some() && now != built.ca_stamp {
                match build(&self.url, Some(path), self.timeout) {
                    Ok(fresh) => {
                        tracing::info!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            "platform access check: the CA file changed; client rebuilt"
                        );
                        *built = fresh;
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            error = %e,
                            "platform access check: the changed CA file is not usable; the last good one serves on"
                        );
                        built.ca_stamp = now;
                    }
                }
            }
        }
        built.client.clone()
    }

    /// The CA file stamp the current client was built from (tests).
    #[cfg(test)]
    fn built_stamp(&self) -> Option<(Option<SystemTime>, u64)> {
        self.client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ca_stamp
            .as_ref()
            .map(|s| (s.modified, s.len))
    }

    async fn call(&self, request: &AccessCheckRequest) -> Result<AccessCheckAnswer, PlatformAway> {
        let asked_at = Instant::now();
        let mut body = request_body(request);
        if self.grants {
            body["grant"] = json!(true);
        }
        let body = self.post(&self.url, &body).await?;
        parse_answer(&body, asked_at)
    }

    async fn renew_grant(&self, of: GrantRef<'_>) -> Result<SessionGrant, GrantError> {
        let asked_at = Instant::now();
        let body = renewal_body(&self.compute_id, of);
        let answer = match self.post(&self.renew_url, &body).await {
            Ok(answer) => renewed(&answer, asked_at, of.principal),
            Err(away) => Err(Refusal::Away(away)),
        };
        answer.map_err(|refusal| match refusal {
            Refusal::Denied(denial) => GrantError::Denied(denial),
            Refusal::Away(away) => unanswered("renewal", of.session, &away),
        })
    }

    async fn close_grant(
        &self,
        session: &str,
        grant: Option<&SessionGrant>,
    ) -> Result<(), GrantError> {
        let body = grant_body(&self.compute_id, session, grant);
        match self.post(&self.close_url, &body).await {
            Ok(_) => Ok(()),
            Err(away) => Err(unanswered("close", session, &away)),
        }
    }

    /// Posts `body` to `url` with the member token; the answer's body of a 200 (or an empty 204).
    async fn post(&self, url: &str, body: &Value) -> Result<Vec<u8>, PlatformAway> {
        let token = tokio::fs::read_to_string(&self.token_file)
            .await
            .map_err(|e| PlatformAway::new(format!("cannot read the member token file: {e}")))?;
        let token = token.trim();
        if token.is_empty() {
            return Err(PlatformAway::new("the member token file is empty"));
        }
        let mut response = self
            .client()
            .post(url)
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| PlatformAway::new(format!("request failed: {e}")))?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            // The member's own credential refused (an expired or revoked member token, review
            // finding 6), apart from a platform that did not answer.
            return Err(PlatformAway::new(format!(
                "status {status}: platformd refused this compute's member token ({})",
                self.token_file.display()
            )));
        }
        if status != reqwest::StatusCode::OK && status != reqwest::StatusCode::NO_CONTENT {
            return Err(PlatformAway::new(format!("status {status}")));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| PlatformAway::new(format!("reading the answer failed: {e}")))?
        {
            if body.len() + chunk.len() > MAX_BODY {
                return Err(PlatformAway::new("the answer is too long"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

impl GrantKeeper for HttpAccessCheck {
    fn renew<'a>(&'a self, of: GrantRef<'a>) -> BoxFuture<'a, Result<SessionGrant, GrantError>> {
        Box::pin(self.renew_grant(of))
    }

    fn close<'a>(
        &'a self,
        session: &'a str,
        grant: Option<&'a SessionGrant>,
    ) -> BoxFuture<'a, Result<(), GrantError>> {
        Box::pin(self.close_grant(session, grant))
    }
}

/// `route` in place of the last path segment of `url`; at the host's root when `url` has no path.
fn beside(url: &str, route: &str) -> String {
    let host = url.find("://").map_or(0, |i| i + 3);
    let base = match url.rfind('/') {
        Some(i) if i >= host => &url[..i],
        _ => url,
    };
    format!("{base}/{route}")
}

/// The body of a close, which may not know the grant.
fn grant_body(compute_id: &str, session: &str, grant: Option<&SessionGrant>) -> Value {
    let mut body = Map::new();
    body.insert("compute_id".into(), json!(compute_id));
    body.insert("session_id".into(), json!(session));
    if let Some(grant) = grant {
        body.insert("grant_id".into(), json!(grant.expose_secret()));
    }
    Value::Object(body)
}

/// The body of a renewal: a close's, and everyone in the session.
fn renewal_body(compute_id: &str, of: GrantRef<'_>) -> Value {
    let mut body = grant_body(compute_id, of.session, Some(of.grant));
    body["subject"] = json!({"name": of.principal.name});
    if let Some(delegated_by) = &of.principal.delegated_by {
        body["delegated_by"] = json!(delegated_by);
    }
    if let Some(actor) = &of.principal.actor {
        body["actor"] = json!(actor);
    }
    if let Some(acting_app) = &of.principal.acting_app {
        body["acting_app"] = json!(acting_app);
    }
    body
}

/// Why a renewal brought no grant.
enum Refusal {
    Denied(GrantDenial),
    Away(PlatformAway),
}

/// The grant in the answer to a renewal, when it names exactly whom the renewal was for. The tenant is not compared:
/// the platform answers with its own. A denial for a reason this engine does not know is a denial.
fn renewed(body: &[u8], asked_at: Instant, of: &Principal) -> Result<SessionGrant, Refusal> {
    let object = match serde_json::from_slice(body) {
        Ok(Value::Object(object)) => object,
        _ => return Err(Refusal::Away(PlatformAway::new("malformed answer"))),
    };
    match parse_answer(body, asked_at).map_err(Refusal::Away)? {
        AccessCheckAnswer::Denied(DenyReason::UnknownGrant) => {
            Err(Refusal::Denied(GrantDenial::Unknown))
        }
        AccessCheckAnswer::Denied(_) => Err(Refusal::Denied(GrantDenial::NotAllowed)),
        AccessCheckAnswer::Allowed {
            principal,
            actor,
            delegated_by,
            acting_app,
            ..
        } => {
            let same = principal.is_some_and(|p| p.name == of.name)
                && actor == of.actor
                && delegated_by == of.delegated_by
                && acting_app == of.acting_app;
            if !same {
                let away = PlatformAway::new("the renewed grant is for someone else");
                return Err(Refusal::Away(away));
            }
            object
                .get("grant")
                .and_then(|g| grant(g, asked_at))
                .ok_or_else(|| Refusal::Away(PlatformAway::new("the answer has no usable grant")))
        }
    }
}

fn unanswered(what: &str, session: &str, away: &PlatformAway) -> GrantError {
    tracing::debug!(
        target: "krishiv::connect",
        platform_session = session,
        error = %away.detail,
        "platform session grant: the {what} was not answered"
    );
    GrantError::Away
}

impl SessionOpenCheck for HttpAccessCheck {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        Box::pin(self.call(request))
    }
}

/// The client for `url`, trusting only `ca_file`'s roots when set, and the stamp of that file.
fn build(url: &str, ca_file: Option<&Path>, timeout: Duration) -> Result<Built, KrishivError> {
    let ca_stamp = ca_file.and_then(|p| FileStamp::of(p).ok());
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .https_only(url.starts_with("https://"));
    if let Some(path) = ca_file {
        let shown = path.display().to_string();
        let pem = std::fs::read(path).map_err(|e| {
            invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                &format!("cannot read it: {e}"),
            )
        })?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|_| {
            invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                "it is not a PEM bundle of certificates",
            )
        })?;
        if certs.is_empty() {
            return Err(invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                "it holds no certificate",
            ));
        }
        builder = builder.tls_certs_only(certs);
    }
    let client = builder.build().map_err(|e| {
        invalid(
            &PLATFORM_ACCESS_CHECK_URL,
            "<redacted>",
            &format!("cannot build the HTTP client: {e}"),
        )
    })?;
    Ok(Built { client, ca_stamp })
}

/// The request's JSON (r-next §2): `actor`, `jti` and `program` only when set.
#[must_use]
pub fn request_body(request: &AccessCheckRequest) -> Value {
    let mut body = Map::new();
    body.insert("kind".into(), json!(request.kind.as_str()));
    body.insert("compute_id".into(), json!(request.compute_id));
    body.insert("verb".into(), json!(request.verb));
    body.insert("session_id".into(), json!(request.session_id));
    let mut subject = Map::new();
    subject.insert("name".into(), json!(request.subject.name));
    if request.kind == CheckKind::Token {
        subject.insert("tenant".into(), json!(request.subject.tenant));
    }
    if let Some(method) = request.subject.method {
        subject.insert("method".into(), json!(method));
    }
    body.insert("subject".into(), Value::Object(subject));
    if let Some(delegated_by) = &request.subject.delegated_by {
        body.insert("delegated_by".into(), json!(delegated_by));
    }
    if let Some(app) = &request.acting_app {
        body.insert("acting_app".into(), json!(app));
    }
    if let Some(actor) = &request.actor {
        body.insert("actor".into(), json!(actor));
    }
    if let Some(jti) = &request.jti {
        body.insert("jti".into(), json!(jti));
    }
    if let Some(p) = &request.program {
        body.insert(
            "program".into(),
            json!({"name": p.name, "sha256": p.sha256}),
        );
    }
    Value::Object(body)
}

/// The answer in `body`, or "away" when it does not have the answer's shape.
///
/// # Errors
/// [`PlatformAway`] for anything but `{allowed: true, principal?, actor?, delegated_by?, acting_app?, grant?}` or
/// `{allowed: false, reason?}`. A grant that cannot be read is left out: the session opens without one. `asked_at`:
/// a moment before the request was sent, from which a grant's lifetime counts.
pub fn parse_answer(body: &[u8], asked_at: Instant) -> Result<AccessCheckAnswer, PlatformAway> {
    let malformed = |what: &str| PlatformAway::new(format!("malformed answer: {what}"));
    let value: Value = serde_json::from_slice(body).map_err(|_| malformed("not JSON"))?;
    let object = value
        .as_object()
        .ok_or_else(|| malformed("not an object"))?;
    match object.get("allowed") {
        Some(Value::Bool(false)) => {
            let reason = match object.get("reason") {
                None | Some(Value::Null) => DenyReason::unrecognized(None),
                Some(Value::String(s)) => {
                    DenyReason::parse(s).unwrap_or_else(|| DenyReason::unrecognized(Some(s)))
                }
                Some(other) => DenyReason::unrecognized(Some(&other.to_string())),
            };
            Ok(AccessCheckAnswer::Denied(reason))
        }
        Some(Value::Bool(true)) => {
            let principal = match object.get("principal") {
                None | Some(Value::Null) => None,
                Some(p) => Some(principal(p).ok_or_else(|| malformed("principal"))?),
            };
            let actor = optional_string(object, "actor").map_err(|()| malformed("actor"))?;
            let delegated_by =
                optional_string(object, "delegated_by").map_err(|()| malformed("delegated_by"))?;
            let acting_app =
                optional_string(object, "acting_app").map_err(|()| malformed("acting_app"))?;
            let grant = match object.get("grant") {
                None | Some(Value::Null) => None,
                Some(g) => {
                    let read = grant(g, asked_at).map(Grant::new);
                    if read.is_none() {
                        tracing::warn!(
                            target: "krishiv::connect",
                            "platform access check: the answer's grant cannot be read and is not kept"
                        );
                    }
                    read
                }
            };
            Ok(AccessCheckAnswer::Allowed {
                principal,
                actor,
                delegated_by,
                acting_app,
                grant,
            })
        }
        _ => Err(malformed("no boolean `allowed`")),
    }
}

fn optional_string(object: &Map<String, Value>, key: &str) -> Result<Option<String>, ()> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(()),
    }
}

fn principal(value: &Value) -> Option<AnsweredPrincipal> {
    let object = value.as_object()?;
    let name = object.get("name")?.as_str()?.to_owned();
    let tenant = optional_string(object, "tenant").ok()?;
    let groups = match object.get("groups") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|g| g.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()?,
        Some(_) => return None,
    };
    let role = object.get("role")?.as_str()?.to_owned();
    Some(AnsweredPrincipal {
        name,
        tenant,
        groups,
        role,
    })
}

/// `{id, lifetime_seconds}`, the lifetime in seconds from `asked_at`.
fn grant(value: &Value, asked_at: Instant) -> Option<SessionGrant> {
    let object = value.as_object()?;
    let id = SecretString::from(object.get("id")?.as_str()?.to_owned());
    SessionGrant::new(id, object.get("lifetime_seconds")?.as_u64()?, asked_at)
}

#[cfg(test)]
#[path = "access_check_tests.rs"]
mod tests;
