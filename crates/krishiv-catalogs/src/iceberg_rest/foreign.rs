// SPDX-License-Identifier: Apache-2.0
//! The tables of a foreign database that a Krishiv platform catalog lends (`type = postgres`): the lists of
//! names, and the credentials of one session with the database. `declared/postgres.rs` reads the tables.
//!
//! - **Credential.** What every call of a REST catalog sends: the catalog's token and, with
//!   `option.actAsUser`, the end user; or the user's own token. The platform decides by it.
//! - **Retries.** A `401` is answered once with a token read again. A request for credentials whose answer is
//!   lost is sent once more with the same `read_id`: the platform gives the same grant.
//! - **Errors** never hold text of the server, neither shown nor logged: only the HTTP status is used.
//! - **The password** leaves the answer's bytes for a `SecretString`, and the bytes are overwritten.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use url::Url;

use krishiv_common::secret::{SecretString, wipe_bytes};

use super::client::{RestClient, check_names, join};
use super::config::RestLimits;
use super::delegated::RestCaller;
use super::encode::path_segment;
use super::error::{RestError, RestLimit};
use super::metric_views::Verb;
use super::transport::Response;
use super::types;

/// The longest page token taken from a listing.
const MAX_PAGE_TOKEN_BYTES: usize = 4096;
/// The most characters of a name taken from an error's details.
const MAX_SHOWN_NAME: usize = 128;
/// The `code` of the platform's own `404`. A proxy or a wrong address answers `404` without it.
const NOT_FOUND: &str = "not_found";

/// Why the platform gave no answer to use.
#[derive(Debug)]
pub(crate) enum ForeignError {
    /// Nothing under the name, or hidden from the caller.
    NotFound,
    /// The caller sees the name and may not read it.
    Denied,
    /// The name fits several that differ only in case.
    Ambiguous(Vec<String>),
    /// The connection was changed or dropped meanwhile.
    Conflict,
    /// Every session of the connection is in use; when to ask again.
    Busy(Option<Duration>),
    /// Anything else.
    Rest(RestError),
}

/// A request for a grant that gave none to use.
#[derive(Debug)]
pub(crate) struct NoGrant {
    /// Why the last answer was no use.
    pub(crate) error: ForeignError,
    /// Whether the platform may hold a grant under the identifier all the same, which then has to
    /// be ended: an answer was lost, also by a proxy and also before the last one, could not be
    /// read or was too large. After nothing but refusals there is none.
    pub(crate) may_be_held: bool,
}

impl From<RestError> for ForeignError {
    fn from(error: RestError) -> Self {
        Self::Rest(error)
    }
}

/// Whether the platform may have given a grant although its answer came to `error`.
fn may_follow_grant(error: &ForeignError) -> bool {
    matches!(
        error,
        ForeignError::Rest(
            RestError::Timeout
                | RestError::Transport(_)
                | RestError::Protocol(_)
                | RestError::Limit(_)
                | RestError::Status {
                    status: 502..=504,
                    ..
                }
        )
    )
}

/// What one session with the database is opened with. It has no `Debug`: it holds the password.
pub(crate) struct Grant {
    /// The table's names as the database holds them.
    pub(crate) schema: String,
    /// See `schema`.
    pub(crate) table: String,
    /// The database server.
    pub(crate) host: String,
    /// See `host`.
    pub(crate) port: u16,
    /// The database on the server.
    pub(crate) database: String,
    /// The role to sign in as.
    pub(crate) user: String,
    /// The role's password.
    pub(crate) password: SecretString,
    /// Whether the certificate has to name the host (`verify-full`), or only to be trusted (`verify-ca`).
    pub(crate) verify_host: bool,
    /// The longest one statement may run.
    pub(crate) statement_timeout: Duration,
    /// The most rows the database may expect to send.
    pub(crate) max_estimated_rows: u64,
    /// When the session has to be closed.
    pub(crate) until: Instant,
}

/// How a session ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// It was read as far as the statement needed.
    Done,
    /// The database failed it.
    Failed {
        /// One of the platform's fixed reasons.
        reason: &'static str,
        /// The SQLSTATE, when the database gave one.
        sqlstate: Option<String>,
    },
}

/// A new `read_id`: a random UUID (version 4).
///
/// # Errors
/// The system gave no random bytes.
pub(crate) fn new_read_id() -> Result<String, RestError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|_| RestError::Protocol("the system gave no random bytes".to_owned()))?;
    let number =
        u128::from_be_bytes(bytes) & !(0xf << 76) & !(0b11 << 62) | (0x4 << 76) | (0b10 << 62);
    let hex = format!("{number:032x}");
    let part = |from: usize, to: usize| hex.get(from..to).unwrap_or_default();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        part(0, 8),
        part(8, 12),
        part(12, 16),
        part(16, 20),
        part(20, 32)
    ))
}

impl RestClient {
    /// The limits of the answers.
    pub(crate) fn limits(&self) -> &RestLimits {
        &self.config.limits
    }

    /// The schemas the caller may see.
    ///
    /// # Errors
    /// [`ForeignError`].
    pub(crate) fn foreign_schemas(&self, caller: &RestCaller) -> Result<Vec<String>, ForeignError> {
        self.foreign_list(caller, &["schemas"])
    }

    /// The tables and views of `schema` the caller may see.
    ///
    /// # Errors
    /// [`ForeignError`]; `NotFound` when there is no such schema, or none the caller may see.
    pub(crate) fn foreign_tables(
        &self,
        caller: &RestCaller,
        schema: &str,
    ) -> Result<Vec<String>, ForeignError> {
        check_names(&[schema.to_owned()], None)?;
        self.foreign_list(caller, &["schemas", &path_segment(schema), "tables"])
    }

    /// Credentials for one session that reads `schema.table`, under the identifier `read_id`.
    ///
    /// # Errors
    /// [`NoGrant`].
    pub(crate) fn foreign_read(
        &self,
        caller: &RestCaller,
        read_id: &str,
        schema: &str,
        table: &str,
    ) -> Result<Grant, NoGrant> {
        let mut lost = false;
        self.ask_grant(caller, read_id, schema, table, &mut lost)
            .map_err(|error| NoGrant {
                may_be_held: lost || may_follow_grant(&error),
                error,
            })
    }

    /// [`RestClient::foreign_read`]; `lost` tells whether an answer before the last one was lost.
    fn ask_grant(
        &self,
        caller: &RestCaller,
        read_id: &str,
        schema: &str,
        table: &str,
        lost: &mut bool,
    ) -> Result<Grant, ForeignError> {
        check_names(&[schema.to_owned()], Some(table))?;
        let url = self.foreign_url(&["reads"])?;
        let body = json!({"read_id": read_id, "schema": schema, "table": table});
        let (mut answer, asked) = self.foreign_post(caller, &url, &body, lost)?;
        if answer.status != 200 && answer.status != 201 {
            return Err(self.foreign_refused(&answer));
        }
        let parsed = types::parse_limited(&answer.body, self.config.limits.max_depth);
        wipe_bytes(&mut answer.body);
        let mut parsed = parsed.map_err(|_| malformed("JSON"))?;
        // Taken out first, so that no later refusal leaves it behind in the parsed answer.
        let password = parsed
            .get_mut("target")
            .and_then(|target| target.get_mut("password"))
            .map(Value::take)
            .and_then(|password| match password {
                Value::String(text) => Some(SecretString::new(text)),
                _ => None,
            });
        grant(&parsed, password, read_id, asked)
    }

    /// Says that the session of `read_id` is closed.
    ///
    /// # Errors
    /// [`ForeignError`]; the platform ends the grant by itself later.
    pub(crate) fn foreign_finish(
        &self,
        caller: &RestCaller,
        read_id: &str,
        outcome: &Outcome,
    ) -> Result<(), ForeignError> {
        let url = self.foreign_url(&["reads", &format!("{read_id}:finish")])?;
        let body = match outcome {
            Outcome::Done => json!({"outcome": "done"}),
            Outcome::Failed { reason, sqlstate } => match sqlstate {
                Some(state) => json!({"outcome": "failed", "reason": reason, "sqlstate": state}),
                None => json!({"outcome": "failed", "reason": reason}),
            },
        };
        let (answer, _) = self.foreign_post(caller, &url, &body, &mut false)?;
        match answer.status {
            200 | 204 => Ok(()),
            _ => Err(self.foreign_refused(&answer)),
        }
    }

    /// `segments`, percent-encoded already, below the catalog's address and warehouse.
    fn foreign_url(&self, segments: &[&str]) -> Result<Url, RestError> {
        let warehouse = self.config.warehouse.as_deref().unwrap_or_default();
        let mut path: Vec<String> = warehouse
            .split('/')
            .filter(|part| !part.is_empty())
            .map(path_segment)
            .collect();
        path.extend(segments.iter().map(|s| (*s).to_owned()));
        let path: Vec<&str> = path.iter().map(String::as_str).collect();
        join(&self.config.uri, &path)
    }

    /// Sends `body`, and once more when the answer is lost; also when the first request began. The
    /// platform may have acted on that one, so what it gives lasts from there, and `lost` is set.
    fn foreign_post(
        &self,
        caller: &RestCaller,
        url: &Url,
        body: &Value,
        lost: &mut bool,
    ) -> Result<(Response, Instant), RestError> {
        let body = serde_json::to_vec(body)
            .map_err(|_| RestError::Protocol("the request is not JSON".to_owned()))?;
        let deadline = self.deadline();
        let asked = Instant::now();
        let mut answer = self.metric_view_call(caller, Verb::Post, url, Some(&body), deadline);
        if matches!(
            answer,
            Err(RestError::Transport(_))
                | Ok(Response {
                    status: 502..=504,
                    ..
                })
        ) {
            *lost = true;
            answer = self.metric_view_call(caller, Verb::Post, url, Some(&body), deadline);
        }
        Ok((answer?, asked))
    }

    /// The names of every page of a listing.
    fn foreign_list(
        &self,
        caller: &RestCaller,
        segments: &[&str],
    ) -> Result<Vec<String>, ForeignError> {
        let limits = &self.config.limits;
        let url = self.foreign_url(segments)?;
        let deadline = self.deadline();
        let mut names = Vec::new();
        let mut seen = HashSet::new();
        let mut next: Option<String> = None;
        for _ in 0..limits.max_pages {
            let mut page = url.clone();
            if let Some(token) = &next {
                page.query_pairs_mut().append_pair("page_token", token);
            }
            let answer = self.metric_view_call(caller, Verb::Get, &page, None, deadline)?;
            if answer.status != 200 {
                return Err(self.foreign_refused(&answer));
            }
            let body = types::parse_limited(&answer.body, limits.max_depth)?;
            let items = body
                .get("items")
                .and_then(Value::as_array)
                .ok_or_else(|| malformed("items"))?;
            if names.len().saturating_add(items.len()) > limits.max_list_entries {
                return Err(RestError::Limit(RestLimit::Entries).into());
            }
            for item in items {
                names.push(text(item, "name")?);
            }
            if body.get("truncated").and_then(Value::as_bool) == Some(true) {
                tracing::warn!(
                    target: "krishiv::catalog",
                    catalog = self.name.as_str(),
                    "a listing of a foreign catalog is not complete; the tables it leaves out can be read by name"
                );
            }
            next = match body.get("next_page_token") {
                None | Some(Value::Null) => return Ok(names),
                Some(Value::String(token)) if token.is_empty() => return Ok(names),
                Some(Value::String(token)) if token.len() <= MAX_PAGE_TOKEN_BYTES => {
                    Some(token.clone())
                }
                Some(_) => return Err(malformed("next_page_token").into()),
            };
            if let Some(token) = &next
                && !seen.insert(token.clone())
            {
                return Err(malformed("next_page_token").into());
            }
        }
        Err(RestError::Limit(RestLimit::Pages).into())
    }

    /// What an answer that is no success means: by its status and `code`, never its text.
    fn foreign_refused(&self, answer: &Response) -> ForeignError {
        let code = self.detail(&answer.body, "code");
        let code = code.as_ref().and_then(Value::as_str);
        match answer.status {
            404 if self.is_not_found(&answer.body) => ForeignError::NotFound,
            403 if code == Some("permission_denied") => ForeignError::Denied,
            409 => ForeignError::Conflict,
            429 => ForeignError::Busy(answer.retry_after),
            400 => match self.ambiguous(&answer.body) {
                Some(names) => ForeignError::Ambiguous(names),
                None => status(400),
            },
            other => status(other),
        }
    }

    /// Whether a `404` is the platform's "there is no such name", by its code only.
    fn is_not_found(&self, body: &[u8]) -> bool {
        self.detail(body, "code")
            .is_some_and(|v| v.as_str() == Some(NOT_FOUND))
    }

    /// `key` of an error body, beside `error` or in it.
    fn detail(&self, body: &[u8], key: &str) -> Option<Value> {
        let body = types::parse_limited(body, self.config.limits.max_depth).ok()?;
        body.get("error")
            .and_then(|e| e.get(key))
            .or_else(|| body.get(key))
            .cloned()
    }

    /// `details.names` of a `400`: the names that differ only in case.
    fn ambiguous(&self, body: &[u8]) -> Option<Vec<String>> {
        let details = self.detail(body, "details")?;
        let names: Vec<String> = details
            .get("names")?
            .as_array()?
            .iter()
            .take(8)
            .filter_map(Value::as_str)
            .map(|name| {
                name.chars()
                    .filter(|c| !c.is_control())
                    .take(MAX_SHOWN_NAME)
                    .collect()
            })
            .collect();
        (names.len() > 1).then_some(names)
    }
}

fn status(status: u16) -> ForeignError {
    ForeignError::Rest(RestError::Status {
        status,
        kind: None,
        message: None,
    })
}

/// An answer whose `field` is missing or wrong. Its text is Krishiv's own.
fn malformed(field: &str) -> RestError {
    RestError::Protocol(format!("an answer without a valid `{field}`"))
}

fn text(value: &Value, field: &str) -> Result<String, RestError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && !text.contains('\0'))
        .map(str::to_owned)
        .ok_or_else(|| malformed(field))
}

fn number(value: &Value, field: &str) -> Result<u64, RestError> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| malformed(field))
}

/// Reads a grant. Every field has to be there; one it does not know is ignored.
fn grant(
    body: &Value,
    password: Option<SecretString>,
    read_id: &str,
    asked: Instant,
) -> Result<Grant, ForeignError> {
    if text(body, "read_id")? != read_id {
        return Err(malformed("read_id").into());
    }
    let target = body.get("target").ok_or_else(|| malformed("target"))?;
    let limits = body.get("limits").ok_or_else(|| malformed("limits"))?;
    let seconds = |value: &Value, field: &str| match number(value, field)? {
        0 => Err(malformed(field)),
        seconds => Ok(Duration::from_secs(seconds)),
    };
    let verify_host = match text(target, "tls")?.as_str() {
        "verify-full" => true,
        "verify-ca" => false,
        _ => return Err(malformed("tls").into()),
    };
    let port = u16::try_from(number(target, "port")?)
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| malformed("port"))?;
    Ok(Grant {
        schema: text(body, "schema")?,
        table: text(body, "table")?,
        host: text(target, "host")?,
        port,
        database: text(target, "database")?,
        user: text(target, "user")?,
        password: password.ok_or_else(|| malformed("password"))?,
        verify_host,
        // PostgreSQL's `statement_timeout` is an `int` of milliseconds.
        statement_timeout: Some(seconds(limits, "statement_timeout_seconds")?)
            .filter(|time| time.as_millis() <= i32::MAX.unsigned_abs().into())
            .ok_or_else(|| malformed("statement_timeout_seconds"))?,
        max_estimated_rows: number(limits, "max_estimated_rows")?,
        // Counted from before the request was sent, so never later than the platform's own end.
        until: asked
            .checked_add(seconds(body, "expires_in_seconds")?)
            .ok_or_else(|| malformed("expires_in_seconds"))?,
    })
}
