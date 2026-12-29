// SPDX-License-Identifier: Apache-2.0
//! One `krishiv::audit` record for each tool call. No record holds a token, a statement's text or
//! a literal: a statement is named by the hash of its text with the literals masked.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use axum::http::request::Parts;
use futures::future::BoxFuture;
use krishiv_mcp::http::{CallerTools, status_answer};
use krishiv_mcp::tools::Answer;
use krishiv_session::auth::McpCaller;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::PrincipalTools;

/// The one tool that needs no session.
const SERVER_STATUS: &str = "server_status";

/// Hands each call to the caller's tools and records it.
pub(super) struct AuditedTools {
    tools: Arc<dyn PrincipalTools>,
}

impl AuditedTools {
    pub(super) fn new(tools: Arc<dyn PrincipalTools>) -> Self {
        Self { tools }
    }
}

impl CallerTools for AuditedTools {
    fn call<'a>(
        &'a self,
        parts: &'a Parts,
        name: &'a str,
        args: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer> {
        Box::pin(async move {
            let Some(caller) = parts.extensions.get::<McpCaller>() else {
                // The route always puts the caller there; without one nothing may run.
                return Answer {
                    text: "the request has no caller".to_owned(),
                    is_error: true,
                    structured: None,
                    not_run: false,
                };
            };
            let mut record = Record {
                caller,
                tool: name,
                fingerprint: args.get("sql").and_then(Value::as_str).map(fingerprint),
                started: Instant::now(),
                end: End::cancelled(),
            };
            let answer = if name == SERVER_STATUS {
                status_answer()
            } else {
                self.tools.call(caller, name, args).await
            };
            record.end = End::of(&answer);
            answer
        })
    }

    fn can_write(&self, parts: &Parts) -> bool {
        (parts.extensions.get::<McpCaller>()).is_some_and(|caller| self.tools.can_write(caller))
    }

    fn unknown_tool(&self, parts: &Parts) {
        if let Some(caller) = parts.extensions.get::<McpCaller>() {
            not_run(caller, "unknown_tool");
        }
    }
}

/// Written when dropped, so a call whose client went away is recorded too.
struct Record<'a> {
    caller: &'a McpCaller,
    tool: &'a str,
    fingerprint: Option<String>,
    started: Instant,
    end: End,
}

impl Drop for Record<'_> {
    fn drop(&mut self) {
        tracing::info!(
            target: "krishiv::audit",
            principal = ?self.caller.principal,
            jti = ?self.caller.token_id,
            issuer = self.caller.issuer.as_str(),
            tool = self.tool,
            statement = self.fingerprint.as_deref(),
            outcome = self.end.outcome,
            error_class = self.end.error_class.as_deref(),
            rows = self.end.rows,
            bytes = self.end.bytes,
            elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "MCP tool call"
        );
    }
}

/// How a call ended.
#[derive(Debug, PartialEq, Eq)]
struct End {
    outcome: &'static str,
    error_class: Option<String>,
    rows: Option<u64>,
    /// The size of the answer's text.
    bytes: usize,
}

impl End {
    fn cancelled() -> Self {
        Self {
            outcome: "cancelled",
            error_class: None,
            rows: None,
            bytes: 0,
        }
    }

    fn of(answer: &Answer) -> Self {
        Self {
            outcome: match answer {
                Answer { not_run: true, .. } => "not_run",
                Answer { is_error: true, .. } => "error",
                _ => "ok",
            },
            error_class: answer.is_error.then(|| error_class(&answer.text)).flatten(),
            rows: (answer.structured.as_ref())
                .and_then(|result| result.get("rows_shown"))
                .and_then(Value::as_u64),
            bytes: answer.text.len(),
        }
    }
}

/// The class of an error answer, which is one line of JSON. An answer in words has none.
fn error_class(text: &str) -> Option<String> {
    let error: Value = serde_json::from_str(text).ok()?;
    Some(error.get("error_class")?.as_str()?.to_owned())
}

/// The SHA-256 of the statement with its literals masked, in hex.
fn fingerprint(sql: &str) -> String {
    let digest = Sha256::digest(krishiv_sql::mask_literals(sql).as_bytes());
    digest.iter().fold(String::new(), |mut hex, byte| {
        // Writing to a `String` cannot fail.
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

/// Records a request over a limit. Its body was not read, so the tool is not known.
pub(super) fn over_limit(caller: &McpCaller) {
    not_run(caller, "over_limit");
}

/// Records a request that reached no tool.
fn not_run(caller: &McpCaller, outcome: &'static str) {
    tracing::info!(
        target: "krishiv::audit",
        principal = ?caller.principal,
        jti = ?caller.token_id,
        issuer = caller.issuer.as_str(),
        tool = "-",
        outcome,
        "MCP tool call"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fingerprint_does_not_depend_on_the_literals() {
        let one = fingerprint("SELECT * FROM t WHERE name = 'ann'");
        assert_eq!(one, fingerprint("SELECT * FROM t WHERE name = 'bob'"));
        assert_ne!(one, fingerprint("SELECT * FROM u WHERE name = 'ann'"));
        assert_eq!(one.len(), 64);
    }

    #[test]
    fn an_end_has_the_error_class_and_the_rows() {
        let failed = Answer {
            text: "{\"error_class\":\"TABLE_OR_VIEW_NOT_FOUND\",\"message\":\"m\"}\n".to_owned(),
            is_error: true,
            structured: None,
            not_run: false,
        };
        let end = End::of(&failed);
        assert_eq!(end.outcome, "error");
        assert_eq!(end.error_class.as_deref(), Some("TABLE_OR_VIEW_NOT_FOUND"));
        let read = Answer {
            text: "a\n1\n".to_owned(),
            is_error: false,
            structured: Some(serde_json::json!({"rows_shown": 1})),
            not_run: false,
        };
        let end = End::of(&read);
        assert_eq!((end.outcome, end.rows, end.bytes), ("ok", Some(1), 4));
        let gated = Answer {
            text: "-- not executed\n".to_owned(),
            is_error: false,
            structured: None,
            not_run: true,
        };
        assert_eq!(End::of(&gated).outcome, "not_run");
        let refused = Answer {
            text: "{\"error_class\":\"KRISHIV_MCP_COST_LIMIT\",\"message\":\"m\"}\n".to_owned(),
            is_error: true,
            structured: None,
            not_run: true,
        };
        let end = End::of(&refused);
        assert_eq!(end.outcome, "not_run");
        assert_eq!(end.error_class.as_deref(), Some("KRISHIV_MCP_COST_LIMIT"));
    }
}
