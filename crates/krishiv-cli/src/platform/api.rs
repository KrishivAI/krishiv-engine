// SPDX-License-Identifier: Apache-2.0
//! What the platform commands share: the failure type and its exit code (design/cli-command-tree.md
//! §3.3), platformd's error body, `GET /api/v1/me`, and the profile and time helpers.

use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use super::http::{BaseUrl, Client, HttpError, Response};
use super::token_store::StoreError;

/// How long one request to platformd may take.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Exit code: the command failed.
pub(crate) const EXIT_FAILED: i32 = 1;
/// Exit code: the command line was wrong or an answer was needed that could not be asked for.
pub(crate) const EXIT_USAGE: i32 = 2;
/// Exit code: not signed in, or the platform refused the sign-in.
pub(crate) const EXIT_AUTH: i32 = 4;

/// A platform command's failure.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PlatformError {
    /// Usage: a missing or contradictory argument.
    #[error("{0}")]
    Usage(String),
    /// Not signed in, or the sign-in was refused, denied or expired.
    #[error("{0}")]
    Auth(String),
    /// The token store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The platform could not be reached or answered something unreadable.
    #[error(transparent)]
    Http(#[from] HttpError),
    /// The platform answered with an error.
    #[error("{0}")]
    Api(Box<ApiError>),
    /// Anything else (stdin unreadable, an answer missing a field).
    #[error("{0}")]
    Other(String),
}

impl PlatformError {
    /// The process exit code.
    pub(crate) fn exit_code(&self) -> i32 {
        match self {
            Self::Usage(_) | Self::Store(StoreError::Storage(_) | StoreError::HostMissing) => {
                EXIT_USAGE
            }
            Self::Auth(_) => EXIT_AUTH,
            Self::Api(e) if matches!(e.status, 401 | 403) => EXIT_AUTH,
            Self::Store(_) | Self::Http(_) | Self::Api(_) | Self::Other(_) => EXIT_FAILED,
        }
    }
}

/// An error answer: `{"error": {"code", "class", "message", ...}}` and the `X-Request-Id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApiError {
    /// The HTTP status.
    pub(crate) status: u16,
    /// `error.code`, e.g. `invalid_request`.
    pub(crate) code: Option<String>,
    /// `error.class`, e.g. `KRISHIV_AUTHORIZATION_PENDING`.
    pub(crate) class: Option<String>,
    /// `error.message`, or a few words when the body is not platformd's error shape.
    pub(crate) message: String,
    /// `error.hint`.
    pub(crate) hint: Option<String>,
    /// The `X-Request-Id` header, the support id.
    pub(crate) request_id: Option<String>,
}

impl ApiError {
    /// Reads the error of a non-2xx answer.
    pub(crate) fn from_response(resp: &Response) -> Self {
        let doc: Option<Value> = serde_json::from_slice(&resp.body).ok();
        let err = doc.as_ref().and_then(|d| d.get("error"));
        let field = |k: &str| {
            err.and_then(|e| e.get(k))
                .and_then(Value::as_str)
                .map(clean)
        };
        let message = field("message").unwrap_or_else(|| format!("HTTP {}", resp.status));
        Self {
            status: resp.status,
            code: field("code"),
            class: field("class"),
            message,
            hint: field("hint"),
            request_id: resp.header("x-request-id").map(clean),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the platform answered {}: {}", self.status, self.message)?;
        if let Some(class) = &self.class {
            write!(f, " [{class}]")?;
        }
        if let Some(hint) = &self.hint {
            write!(f, "\nhint: {hint}")?;
        }
        if let Some(id) = &self.request_id {
            write!(f, "\nsupport id: {id}")?;
        }
        Ok(())
    }
}

/// Text from the server without control characters, so it cannot drive the terminal.
pub(crate) fn clean(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).collect()
}

/// The signed-in principal, from `GET /api/v1/me`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Me {
    /// `usr_...` or `sp_...`.
    pub(crate) id: String,
    /// The display name.
    pub(crate) name: String,
    /// The e-mail address, for a person.
    pub(crate) email: Option<String>,
    /// Whether the principal administers the organization.
    pub(crate) organization_admin: bool,
}

/// `GET /api/v1/me` with `token`; 401 and 403 are [`PlatformError::Auth`].
pub(crate) fn get_me(client: &Client, token: &str) -> Result<Me, PlatformError> {
    let resp = client.send("GET", "/api/v1/me", Some(token), None)?;
    if matches!(resp.status, 401 | 403) {
        let e = ApiError::from_response(&resp);
        return Err(PlatformError::Auth(format!(
            "{} refused the token ({}); run `krishiv login {}`",
            client.base().to_url(),
            e.message,
            client.base().to_url()
        )));
    }
    let doc = json_ok(&resp)?;
    let text = |k: &str| doc.get(k).and_then(Value::as_str).map(clean);
    let id = text("id").ok_or_else(|| missing("/api/v1/me", "id"))?;
    Ok(Me {
        name: text("name").unwrap_or_else(|| id.clone()),
        id,
        email: text("email"),
        organization_admin: doc
            .get("organization_admin")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

/// The JSON body of a 2xx answer, else the answer's [`ApiError`].
pub(crate) fn json_ok(resp: &Response) -> Result<Value, PlatformError> {
    if !(200..300).contains(&resp.status) {
        return Err(PlatformError::Api(Box::new(ApiError::from_response(resp))));
    }
    serde_json::from_slice(&resp.body)
        .map_err(|e| PlatformError::Other(format!("the platform's answer is not JSON: {e}")))
}

/// An answer that lacks a field this CLI needs.
pub(crate) fn missing(route: &str, field: &str) -> PlatformError {
    PlatformError::Other(format!("the platform's answer to {route} has no `{field}`"))
}

/// A client for `host` (`https://...`, a bare host, or `http://` to a loopback host).
pub(crate) fn client_for(host: &str) -> Result<Client, PlatformError> {
    let base = BaseUrl::parse(host).map_err(|e| match e {
        HttpError::BadUrl(..) | HttpError::PlainHttp(_) => PlatformError::Usage(e.to_string()),
        other => PlatformError::Http(other),
    })?;
    Ok(Client::new(base, REQUEST_TIMEOUT)?)
}

/// The profile: `--profile`, else `KRISHIV_PROFILE`, else `default`.
pub(crate) fn profile_name(flag: Option<&str>) -> String {
    flag.map(str::to_owned)
        .or_else(|| std::env::var("KRISHIV_PROFILE").ok())
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| "default".to_owned())
}

/// Prints `result`'s error (if any) on `err` and returns the exit code.
pub(crate) fn finish(result: Result<(), PlatformError>, command: &str, err: &mut dyn Write) -> i32 {
    match result {
        Ok(()) => 0,
        Err(e) => {
            // A closed stderr leaves only the exit code to report the failure.
            let _ = writeln!(err, "krishiv {command}: {e}");
            e.exit_code()
        }
    }
}

/// `now + seconds` as RFC 3339 UTC, e.g. `2027-03-09T12:00:00Z`.
pub(crate) fn rfc3339_after(now: SystemTime, seconds: u64) -> String {
    let base = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    rfc3339(base.saturating_add(seconds))
}

/// Seconds since the Unix epoch as RFC 3339 UTC (the proleptic Gregorian calendar).
pub(crate) fn rfc3339(epoch_seconds: u64) -> String {
    let days = epoch_seconds / 86_400;
    let rem = epoch_seconds % 86_400;
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Days since 1970-01-01 to (year, month, day); Howard Hinnant's `civil_from_days`.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + u64::from(m <= 2);
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_formats_utc() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339(1_796_822_399), "2026-12-09T13:19:59Z");
        assert_eq!(
            rfc3339_after(UNIX_EPOCH + Duration::from_secs(86_399), 1),
            "1970-01-02T00:00:00Z"
        );
    }

    #[test]
    fn error_bodies_are_read_and_cleaned() {
        let resp = Response {
            status: 400,
            headers: vec![("x-request-id".into(), "req_1".into())],
            body: br#"{"error":{"code":"invalid_request","class":"KRISHIV_SLOW_DOWN","message":"Wait\u001b[31m longer","hint":"h"}}"#.to_vec(),
        };
        let e = ApiError::from_response(&resp);
        assert_eq!(e.class.as_deref(), Some("KRISHIV_SLOW_DOWN"));
        assert_eq!(e.code.as_deref(), Some("invalid_request"));
        assert_eq!(e.message, "Wait[31m longer");
        assert_eq!(
            e.to_string(),
            "the platform answered 400: Wait[31m longer [KRISHIV_SLOW_DOWN]\nhint: h\nsupport id: req_1"
        );
        let plain = ApiError::from_response(&Response {
            status: 502,
            headers: vec![],
            body: b"<html>".to_vec(),
        });
        assert_eq!(
            (plain.message.as_str(), plain.class.as_deref()),
            ("HTTP 502", None)
        );
        assert_eq!(PlatformError::Api(Box::new(plain)).exit_code(), EXIT_FAILED);
        let denied = ApiError { status: 403, ..e };
        assert_eq!(PlatformError::Api(Box::new(denied)).exit_code(), EXIT_AUTH);
        assert_eq!(PlatformError::Usage(String::new()).exit_code(), EXIT_USAGE);
    }

    #[test]
    fn plain_http_to_a_remote_host_is_usage() {
        let e = client_for("http://p.example.com").err().unwrap();
        assert_eq!(e.exit_code(), EXIT_USAGE);
    }
}
