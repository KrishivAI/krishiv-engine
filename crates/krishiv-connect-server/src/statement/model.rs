// SPDX-License-Identifier: Apache-2.0
//! The statement API's request bodies and answers (ADR 0067 §3): parsing a `POST /statements` body
//! with every refusal named, and the statement object every answer about a statement carries.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_plan::SqlArgs;
use krishiv_session::QueryId;
use serde_json::{Map, Value, json};

/// The longest wait a request may ask for (HQ4).
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// The wait of a `POST` that names none (HQ4).
pub(crate) const DEFAULT_POST_WAIT: Duration = Duration::from_secs(10);

/// The most bytes of statement text (HQ16, PL8).
pub(crate) const MAX_STATEMENT_BYTES: usize = 1024 * 1024;

/// The settings a request may set on its statement's session in v1 (ADR 0067 §3).
pub(crate) const ALLOWED_SETTINGS: [&str; 3] = [
    "spark.sql.ansi.enabled",
    "spark.sql.session.timeZone",
    "spark.sql.shuffle.partitions",
];

/// What a request asks to happen when its wait runs out (HQ4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnWaitTimeout {
    /// The statement goes on; the answer carries its id and state.
    Continue,
    /// The statement is cancelled.
    Cancel,
}

/// How the result is delivered (HQ6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Kept on the compute and read by chunk.
    Kept,
    /// Sent as the `POST`'s own answer, nothing kept.
    Stream,
}

/// The result's format (HQ8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    /// Arrow IPC stream.
    ArrowStream,
    /// JSON rows, small results only.
    Json,
}

impl Format {
    /// The wire name.
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ArrowStream => "arrow_stream",
            Self::Json => "json",
        }
    }
}

/// The session a statement keeps (ADR 0067, NB-E1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeptSession {
    /// The caller's session id, a UUID as Spark Connect's.
    pub(crate) id: String,
    /// The server-side id the caller saw last (NB-E3); absent on the first statement.
    pub(crate) observed: Option<String>,
}

/// A parsed `POST /statements` body.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SubmitRequest {
    /// The statement or script.
    pub(crate) statement: String,
    /// The catalog to use first.
    pub(crate) catalog: Option<String>,
    /// The schema to use first.
    pub(crate) schema: Option<String>,
    /// Operation tags.
    pub(crate) tags: Vec<String>,
    /// Session settings from [`ALLOWED_SETTINGS`].
    pub(crate) settings: BTreeMap<String, String>,
    /// The values of the statement's parameter markers (HQ10, HQ-E4).
    pub(crate) args: SqlArgs,
    /// How long the `POST` waits.
    pub(crate) wait: Duration,
    /// What happens when the wait runs out.
    pub(crate) on_wait_timeout: OnWaitTimeout,
    /// Kept or streamed.
    pub(crate) disposition: Disposition,
    /// The result's format.
    pub(crate) format: Format,
    /// The kept session, if the request names one.
    pub(crate) session: Option<KeptSession>,
}

/// `session_id` and `server_side_session_id`. A kept session's catalog, schema and settings are
/// its own: the request's are refused.
fn parse_session(body: &Map<String, Value>) -> Result<Option<KeptSession>, RequestError> {
    let id = string_field(body, "session_id")?;
    let observed = string_field(body, "server_side_session_id")?;
    let Some(id) = id else {
        if observed.is_some() {
            return Err(invalid("server_side_session_id needs session_id"));
        }
        return Ok(None);
    };
    if QueryId::parse(&id).is_err() {
        return Err(invalid("session_id must be a UUID"));
    }
    for field in ["catalog", "schema", "settings"] {
        if body.get(field).is_some_and(|v| !v.is_null()) {
            return Err(invalid(format!(
                "{field} cannot be set with session_id; use a statement in the session"
            )));
        }
    }
    Ok(Some(KeptSession { id, observed }))
}

/// Why a request was refused before anything ran: the reason of `KRISHIV_STATEMENT_INVALID_REQUEST`,
/// or text over the size limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RequestError {
    /// `KRISHIV_STATEMENT_INVALID_REQUEST` with this reason.
    Invalid(String),
    /// `KRISHIV_STATEMENT_TOO_LARGE`: the text's length.
    TooLarge(usize),
}

fn invalid(reason: impl Into<String>) -> RequestError {
    RequestError::Invalid(reason.into())
}

/// A wait in whole seconds, 0 to 30.
///
/// # Errors
/// [`RequestError::Invalid`] for anything else.
pub(crate) fn parse_wait(value: &Value, field: &str) -> Result<Duration, RequestError> {
    let secs = value
        .as_u64()
        .filter(|s| *s <= MAX_WAIT.as_secs())
        .ok_or_else(|| {
            invalid(format!(
                "{field} must be a whole number of seconds from 0 to 30"
            ))
        })?;
    Ok(Duration::from_secs(secs))
}

fn string_field(body: &Map<String, Value>, field: &str) -> Result<Option<String>, RequestError> {
    match body.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
        Some(_) => Err(invalid(format!("{field} must be a non-empty string"))),
    }
}

/// Parses a `POST /statements` body (ADR 0067 §3).
///
/// # Errors
/// [`RequestError`] naming the first problem.
pub(crate) fn parse_submit(body: &[u8]) -> Result<SubmitRequest, RequestError> {
    let value: Value =
        serde_json::from_slice(body).map_err(|_| invalid("the body must be a JSON object"))?;
    let Value::Object(body) = value else {
        return Err(invalid("the body must be a JSON object"));
    };
    for key in body.keys() {
        if !matches!(
            key.as_str(),
            "statement"
                | "catalog"
                | "schema"
                | "tags"
                | "settings"
                | "parameters"
                | "wait_timeout"
                | "on_wait_timeout"
                | "disposition"
                | "format"
                | "session_id"
                | "server_side_session_id"
        ) {
            return Err(invalid(format!("unknown field {key}")));
        }
    }
    let statement = match body.get("statement") {
        Some(Value::String(s)) => s.clone(),
        _ => return Err(invalid("statement must be a string")),
    };
    if statement.len() > MAX_STATEMENT_BYTES {
        return Err(RequestError::TooLarge(statement.len()));
    }
    if statement.trim().is_empty() {
        return Err(invalid("statement is empty"));
    }
    let tags = match body.get("tags") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|t| match t {
                Value::String(s) if !s.is_empty() => Ok(s.clone()),
                _ => Err(invalid("tags must be non-empty strings")),
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err(invalid("tags must be an array of strings")),
    };
    // The rules of Connect operation tags (no comma, a count and length limit).
    crate::operation::validate_tags(&tags).map_err(|e| invalid(format!("tags: {e}")))?;
    let settings = match body.get("settings") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(Value::Object(m)) => m
            .iter()
            .map(|(k, v)| {
                if !ALLOWED_SETTINGS.contains(&k.as_str()) {
                    return Err(invalid(format!("the setting {k} cannot be set here")));
                }
                let v = match v {
                    Value::String(s) => s.clone(),
                    Value::Bool(b) => b.to_string(),
                    Value::Number(n) => n.to_string(),
                    _ => {
                        return Err(invalid(format!(
                            "the setting {k} must be a string, number or boolean"
                        )));
                    }
                };
                Ok((k.clone(), v))
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(invalid("settings must be an object")),
    };
    let wait = match body.get("wait_timeout") {
        None | Some(Value::Null) => DEFAULT_POST_WAIT,
        Some(v) => parse_wait(v, "wait_timeout")?,
    };
    let on_wait_timeout = match body.get("on_wait_timeout").and_then(Value::as_str) {
        None if body.get("on_wait_timeout").is_none_or(Value::is_null) => OnWaitTimeout::Continue,
        Some("continue") => OnWaitTimeout::Continue,
        Some("cancel") => OnWaitTimeout::Cancel,
        _ => return Err(invalid("on_wait_timeout must be continue or cancel")),
    };
    let disposition = match body.get("disposition").and_then(Value::as_str) {
        None if body.get("disposition").is_none_or(Value::is_null) => Disposition::Kept,
        Some("kept") => Disposition::Kept,
        Some("stream") => Disposition::Stream,
        _ => return Err(invalid("disposition must be kept or stream")),
    };
    let format = match body.get("format").and_then(Value::as_str) {
        None if body.get("format").is_none_or(Value::is_null) => Format::ArrowStream,
        Some("arrow_stream") => Format::ArrowStream,
        Some("json") => Format::Json,
        _ => return Err(invalid("format must be arrow_stream or json")),
    };
    // A stream is Arrow only (ADR 0067 §5): a JSON stream is refused, not answered in Arrow.
    if disposition == Disposition::Stream && format == Format::Json {
        return Err(invalid(
            "a stream is arrow_stream only; format json needs disposition kept",
        ));
    }
    Ok(SubmitRequest {
        statement,
        catalog: string_field(&body, "catalog")?,
        schema: string_field(&body, "schema")?,
        tags,
        settings,
        args: super::params::parse_parameters(body.get("parameters"))?,
        wait,
        on_wait_timeout,
        disposition,
        format,
        session: parse_session(&body)?,
    })
}

/// A statement's state (HQ5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// Admitted, not started.
    Pending,
    /// Running.
    Running,
    /// Finished with a result.
    Succeeded,
    /// Finished with an error.
    Failed,
    /// Cancelled.
    Cancelled,
    /// Succeeded once; its result is gone.
    Closed,
}

impl State {
    /// The wire name.
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Closed => "closed",
        }
    }

    /// Whether nothing more will change but the result's removal.
    #[must_use]
    pub(crate) fn is_final(self) -> bool {
        !matches!(self, Self::Pending | Self::Running)
    }
}

/// A statement's error as answered (ADR 0067 §3).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ErrorBody {
    /// The Spark or Krishiv error class.
    pub(crate) error_class: String,
    /// Its SQLSTATE.
    pub(crate) sql_state: String,
    /// The message, redacted.
    pub(crate) message: String,
    /// The message's parameters.
    pub(crate) message_parameters: BTreeMap<String, String>,
    /// The id the full error was logged under.
    pub(crate) error_id: String,
}

impl ErrorBody {
    /// The error of a statement that failed: as [`Self::of`], logged at `info`.
    #[must_use]
    pub(crate) fn failed(e: &krishiv_common::error::KrishivError) -> Self {
        let body = Self::of(e);
        tracing::info!(
            target: "krishiv::statement",
            error_id = %body.error_id,
            error = %e,
            "statement failed"
        );
        body
    }

    /// The error of `e` in the form that may leave the engine (`KrishivError::for_client`); the full
    /// error goes to the `debug` log under the same `error_id` (a refusal an unauthenticated caller
    /// can cause at will logs nothing above it).
    #[must_use]
    pub(crate) fn of(e: &krishiv_common::error::KrishivError) -> Self {
        let id = krishiv_common::error::new_error_id();
        tracing::debug!(target: "krishiv::statement", error_id = %id, error = %e, "refused");
        let client = e.for_client_with_id(id.clone());
        let error = client.error();
        Self {
            error_class: error.error_class().name().to_owned(),
            sql_state: error.sql_state().unwrap_or_default().to_owned(),
            message: krishiv_common::redact::redact(error.message()).into_owned(),
            message_parameters: error
                .message_parameters()
                .iter()
                .map(|(k, v)| {
                    (
                        (*k).to_owned(),
                        krishiv_common::redact::redact(v).into_owned(),
                    )
                })
                .collect(),
            error_id: id,
        }
    }

    /// The JSON object.
    #[must_use]
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "error_class": self.error_class,
            "sql_state": self.sql_state,
            "message": self.message,
            "message_parameters": self.message_parameters,
            "error_id": self.error_id,
        })
    }
}

/// One column of the manifest's schema.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Column {
    /// The name.
    pub(crate) name: String,
    /// The Spark SQL type string.
    pub(crate) type_name: String,
    /// Whether it may be null.
    pub(crate) nullable: bool,
    /// The Spark type, when the field names one (the JSON values of intervals need its fields).
    pub(crate) spark: Option<krishiv_types::DataType>,
}

/// One chunk of a kept result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Chunk {
    /// The index.
    pub(crate) index: usize,
    /// The first row's offset in the result.
    pub(crate) row_offset: u64,
    /// Rows.
    pub(crate) rows: u64,
    /// Bytes of the chunk's Arrow stream.
    pub(crate) bytes: u64,
}

/// A succeeded statement's manifest (ADR 0067 §3).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Manifest {
    /// The format asked for.
    pub(crate) format: Format,
    /// The columns.
    pub(crate) columns: Vec<Column>,
    /// The chunks in order.
    pub(crate) chunks: Vec<Chunk>,
}

impl Manifest {
    /// Rows of the whole result.
    #[must_use]
    pub(crate) fn total_rows(&self) -> u64 {
        self.chunks.iter().map(|c| c.rows).sum()
    }

    /// Bytes of the whole result.
    #[must_use]
    pub(crate) fn total_bytes(&self) -> u64 {
        self.chunks.iter().map(|c| c.bytes).sum()
    }

    /// The JSON object.
    #[must_use]
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "format": self.format.as_str(),
            "schema": {"fields": self.columns.iter().map(|c| json!({
                "name": c.name, "type": c.type_name, "nullable": c.nullable,
            })).collect::<Vec<_>>()},
            "total_rows": self.total_rows(),
            "total_bytes": self.total_bytes(),
            "truncated": false,
            "chunks": self.chunks.iter().map(|c| json!({
                "index": c.index, "row_offset": c.row_offset, "rows": c.rows, "bytes": c.bytes,
            })).collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(body: &str) -> String {
        match parse_submit(body.as_bytes()) {
            Err(RequestError::Invalid(r)) => r,
            other => panic!("expected a refusal of {body}, got {other:?}"),
        }
    }

    #[test]
    fn a_minimal_body_takes_every_default() {
        let r = parse_submit(br#"{"statement": "SELECT 1"}"#).unwrap();
        assert_eq!(r.statement, "SELECT 1");
        assert_eq!(r.wait, DEFAULT_POST_WAIT);
        assert_eq!(r.on_wait_timeout, OnWaitTimeout::Continue);
        assert_eq!(r.disposition, Disposition::Kept);
        assert_eq!(r.format, Format::ArrowStream);
        assert!(r.tags.is_empty() && r.settings.is_empty());
        assert_eq!((r.catalog, r.schema), (None, None));
    }

    #[test]
    fn every_field_parses() {
        let r = parse_submit(
            br#"{"statement": "SELECT 1", "catalog": "c", "schema": "s", "tags": ["a"],
                 "settings": {"spark.sql.ansi.enabled": false, "spark.sql.shuffle.partitions": 4},
                 "wait_timeout": 0, "on_wait_timeout": "cancel", "disposition": "kept",
                 "format": "json"}"#,
        )
        .unwrap();
        assert_eq!(r.catalog.as_deref(), Some("c"));
        assert_eq!(r.schema.as_deref(), Some("s"));
        assert_eq!(r.tags, ["a"]);
        assert_eq!(r.settings["spark.sql.ansi.enabled"], "false");
        assert_eq!(r.settings["spark.sql.shuffle.partitions"], "4");
        assert_eq!(r.wait, Duration::ZERO);
        assert_eq!(r.on_wait_timeout, OnWaitTimeout::Cancel);
        assert_eq!(r.disposition, Disposition::Kept);
        assert_eq!(r.format, Format::Json);
        let r = parse_submit(br#"{"statement": "SELECT 1", "disposition": "stream"}"#).unwrap();
        assert_eq!(
            (r.disposition, r.format),
            (Disposition::Stream, Format::ArrowStream)
        );
    }

    #[test]
    fn bad_bodies_are_refused_with_a_reason() {
        assert!(refused("[1]").contains("JSON object"));
        assert!(refused("{").contains("JSON object"));
        assert!(refused(r#"{"statement": " "}"#).contains("empty"));
        assert!(refused(r#"{"statement": 1}"#).contains("string"));
        assert!(refused(r#"{"statement": "x", "nope": 1}"#).contains("unknown field nope"));
        assert!(refused(r#"{"statement": "x", "session_id": "a"}"#).contains("UUID"));
        assert!(
            refused(r#"{"statement": "x", "server_side_session_id": "a"}"#)
                .contains("needs session_id")
        );
        assert!(
            refused(
                r#"{"statement": "x", "session_id": "0f0e0d0c-0b0a-4908-8706-050403020100",
                    "schema": "s"}"#
            )
            .contains("cannot be set with session_id")
        );
        assert!(refused(r#"{"statement": "x", "wait_timeout": 31}"#).contains("0 to 30"));
        assert!(refused(r#"{"statement": "x", "wait_timeout": -1}"#).contains("0 to 30"));
        assert!(refused(r#"{"statement": "x", "wait_timeout": 1.5}"#).contains("0 to 30"));
        assert!(
            refused(r#"{"statement": "x", "on_wait_timeout": "stop"}"#)
                .contains("continue or cancel")
        );
        assert!(
            refused(r#"{"statement": "x", "disposition": "files"}"#).contains("kept or stream")
        );
        assert!(refused(r#"{"statement": "x", "format": "csv"}"#).contains("arrow_stream or json"));
        assert!(
            refused(r#"{"statement": "x", "disposition": "stream", "format": "json"}"#)
                .contains("arrow_stream only")
        );
        assert!(
            refused(r#"{"statement": "x", "settings": {"spark.sql.x": "1"}}"#)
                .contains("cannot be set")
        );
        assert!(refused(r#"{"statement": "x", "tags": [""]}"#).contains("non-empty"));
        assert!(refused(r#"{"statement": "x", "tags": ["a,b"]}"#).contains("','"));
        assert!(refused(r#"{"statement": "x", "catalog": ""}"#).contains("catalog"));
    }

    #[test]
    fn text_over_one_mebibyte_is_too_large() {
        let body = json!({"statement": "x".repeat(MAX_STATEMENT_BYTES + 1)}).to_string();
        assert_eq!(
            parse_submit(body.as_bytes()),
            Err(RequestError::TooLarge(MAX_STATEMENT_BYTES + 1))
        );
        let body = json!({"statement": "x".repeat(MAX_STATEMENT_BYTES)}).to_string();
        assert!(parse_submit(body.as_bytes()).is_ok());
    }

    #[test]
    fn the_manifest_sums_its_chunks() {
        let m = Manifest {
            format: Format::ArrowStream,
            columns: vec![Column {
                name: "id".into(),
                type_name: "bigint".into(),
                nullable: false,
                spark: None,
            }],
            chunks: vec![
                Chunk {
                    index: 0,
                    row_offset: 0,
                    rows: 3,
                    bytes: 100,
                },
                Chunk {
                    index: 1,
                    row_offset: 3,
                    rows: 2,
                    bytes: 50,
                },
            ],
        };
        let j = m.to_json();
        assert_eq!(j["total_rows"], 5);
        assert_eq!(j["total_bytes"], 150);
        assert_eq!(j["schema"]["fields"][0]["type"], "bigint");
        assert_eq!(j["chunks"][1]["row_offset"], 3);
    }
}
