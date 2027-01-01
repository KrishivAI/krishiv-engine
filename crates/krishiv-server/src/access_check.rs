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

use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::config::{
    COMPUTE_ID, Config, ConfigEntry, ConfigValue, PLATFORM_ACCESS_CHECK_CA_FILE,
    PLATFORM_ACCESS_CHECK_TOKEN_FILE, PLATFORM_ACCESS_CHECK_URL,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_connect_server::auth::SessionOpenCheck;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, CheckKind, DenyReason, Grant,
    PlatformAway,
};
use serde_json::{Map, Value, json};

use crate::platform_http::PlatformClient;

/// The whole call's deadline (r-next §2 default; the platform's budget is p99 20 ms).
pub const TIMEOUT: Duration = Duration::from_secs(2);

/// The largest answer body read; a longer one is "away".
pub const MAX_BODY: usize = crate::platform_http::MAX_BODY;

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

pub(crate) fn invalid(entry: &ConfigEntry, value: &str, reason: &str) -> KrishivError {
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
    platform: PlatformClient,
    timeout: Duration,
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
        let platform =
            PlatformClient::new("platform access check", config.url.clone(), config, timeout)?;
        Ok(Self { platform, timeout })
    }

    /// The CA file stamp the current client was built from (tests).
    #[cfg(test)]
    fn built_stamp(&self) -> Option<(Option<std::time::SystemTime>, u64)> {
        self.platform.built_stamp()
    }

    async fn call(&self, request: &AccessCheckRequest) -> Result<AccessCheckAnswer, PlatformAway> {
        let (status, body) = self
            .platform
            .post(request_body(request).to_string(), self.timeout)
            .await
            .map_err(PlatformAway::new)?;
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            // The member's own credential refused (an expired or revoked member token, review
            // finding 6), apart from a platform that did not answer.
            return Err(PlatformAway::new(format!(
                "status {status}: platformd refused this compute's member token ({})",
                self.platform.token_file().display()
            )));
        }
        if status != reqwest::StatusCode::OK {
            return Err(PlatformAway::new(format!("status {status}")));
        }
        parse_answer(&body)
    }
}

impl SessionOpenCheck for HttpAccessCheck {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        Box::pin(self.call(request))
    }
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
/// [`PlatformAway`] for anything but `{allowed: true, principal?, actor?, grant?}` or
/// `{allowed: false, reason}` with a known reason.
pub fn parse_answer(body: &[u8]) -> Result<AccessCheckAnswer, PlatformAway> {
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
            let grant = match object.get("grant") {
                None | Some(Value::Null) => None,
                Some(g) => Some(grant(g).ok_or_else(|| malformed("grant"))?),
            };
            Ok(AccessCheckAnswer::Allowed {
                principal,
                actor,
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

fn grant(value: &Value) -> Option<Grant> {
    let object = value.as_object()?;
    Some(Grant {
        id: object.get("id")?.as_str()?.to_owned(),
        expires: object.get("expires")?.as_str()?.to_owned(),
    })
}

#[cfg(test)]
#[path = "access_check_tests.rs"]
mod tests;
