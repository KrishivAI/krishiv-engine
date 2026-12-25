// SPDX-License-Identifier: Apache-2.0
//! What a refusal of the gateway means for the engine: which refusals are worth another try, and which are not.

use std::time::Duration;

use krishiv_ai_sdk::{ProviderError, ProviderErrorKind};
use serde_json::Value;

/// The start of the gateway's error classes.
const CLASS_PREFIX: &str = "KRISHIV_GATEWAY_";

/// The error of an answer with `status`, which is not a success, or of an error inside a stream (status 200).
///
/// `body` is the gateway's `{"error": {"message", "krishiv_error_class", "support_id"}}`; anything else, such as
/// the page of a proxy in between, is judged by the status alone and is not shown. The text of the error holds the
/// class and the support id, so that a user can quote them. `secrets` (the token, at least) are removed from it.
///
/// Budget and rate limits both answer 429. Only a rate limit passes, so only it can be retried.
#[must_use]
pub fn response_error(
    status: u16,
    body: &[u8],
    retry_after: Option<Duration>,
    secrets: &[&str],
) -> ProviderError {
    let body: Value = serde_json::from_slice(body).unwrap_or_default();
    let field = |name: &str| {
        body.get("error")
            .and_then(|e| e.get(name))
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    let class = field("krishiv_error_class").and_then(|c| c.strip_prefix(CLASS_PREFIX));
    let kind = class
        .and_then(kind_of_class)
        .unwrap_or_else(|| kind_of_status(status));
    let mut text = match (field("message"), class) {
        (Some(message), Some(class)) => format!("[{CLASS_PREFIX}{class}] {message}"),
        (None, Some(class)) => format!("[{CLASS_PREFIX}{class}] the AI gateway refused the call"),
        (Some(message), None) => format!("the AI gateway answered with status {status}: {message}"),
        (None, None) => format!("the AI gateway answered with status {status}"),
    };
    if let Some(id) = field("support_id") {
        // First, because a long message is cut at its end.
        text = format!("(support id {id}) {text}");
    }
    let error = ProviderError::new(kind, &text, secrets);
    match retry_after {
        Some(wait) if kind.is_retryable() => error.with_retry_after(wait),
        _ => error,
    }
}

fn kind_of_class(class: &str) -> Option<ProviderErrorKind> {
    Some(match class {
        "UNAUTHENTICATED" => ProviderErrorKind::Authentication,
        "RATE_LIMITED" | "TOO_MANY_STREAMS" => ProviderErrorKind::RateLimited,
        "PROVIDER_ERROR" | "UNAVAILABLE" | "STREAM_IDLE" => ProviderErrorKind::Unavailable,
        "UNSUPPORTED_FEATURE" => ProviderErrorKind::Unsupported,
        "BUDGET_EXCEEDED"
        | "MODEL_NOT_FOUND"
        | "NOT_PERMITTED"
        | "GUARDRAIL_BLOCKED"
        | "REQUEST_TOO_LARGE"
        | "WRONG_MODEL_KIND"
        | "PROMPT_NOT_FOUND"
        | "PROMPT_INVALID"
        | "TOOL_UNCLASSIFIED"
        | "MCP_TOOL_DISABLED"
        | "MCP_TOOL_REFUSED_FOR_AGENT" => ProviderErrorKind::InvalidRequest,
        _ => return None,
    })
}

fn kind_of_status(status: u16) -> ProviderErrorKind {
    match status {
        401 => ProviderErrorKind::Authentication,
        429 => ProviderErrorKind::RateLimited,
        408 | 500..=599 => ProviderErrorKind::Unavailable,
        400..=499 => ProviderErrorKind::InvalidRequest,
        // A redirect, or a success that is none.
        _ => ProviderErrorKind::InvalidResponse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(class: &str) -> Vec<u8> {
        format!(
            r#"{{"error":{{"message":"no","type":"x","krishiv_error_class":"KRISHIV_GATEWAY_{class}","support_id":"req-7"}}}}"#
        )
        .into_bytes()
    }

    #[test]
    fn the_class_decides_before_the_status() {
        use ProviderErrorKind as K;
        for (status, class, kind) in [
            (401, "UNAUTHENTICATED", K::Authentication),
            (429, "RATE_LIMITED", K::RateLimited),
            (429, "BUDGET_EXCEEDED", K::InvalidRequest),
            (403, "NOT_PERMITTED", K::InvalidRequest),
            (400, "GUARDRAIL_BLOCKED", K::InvalidRequest),
            (400, "UNSUPPORTED_FEATURE", K::Unsupported),
            (503, "PROVIDER_ERROR", K::Unavailable),
            (200, "STREAM_IDLE", K::Unavailable),
            (429, "A_LATER_CLASS", K::RateLimited),
            (409, "A_LATER_CLASS", K::InvalidRequest),
        ] {
            let e = response_error(status, &body(class), None, &[]);
            assert_eq!(e.kind(), kind, "{class}");
            assert!(e.message().contains(class), "{e}");
            assert!(e.message().contains("req-7"), "{e}");
        }
    }

    #[test]
    fn a_wait_is_kept_only_when_the_call_can_be_repeated() {
        let wait = Some(Duration::from_secs(3));
        let e = response_error(429, &body("RATE_LIMITED"), wait, &[]);
        assert_eq!(e.retry_after(), wait);
        let e = response_error(429, &body("BUDGET_EXCEEDED"), wait, &[]);
        assert_eq!((e.retry_after(), e.is_retryable()), (None, false));
    }

    #[test]
    fn a_body_that_is_not_the_gateways_is_not_shown() {
        for text in [
            "<html>proxy page</html>",
            "",
            "[1]",
            r#"{"error":"proxy page"}"#,
        ] {
            let e = response_error(502, text.as_bytes(), None, &[]);
            assert_eq!(e.kind(), ProviderErrorKind::Unavailable);
            assert_eq!(e.message(), "the AI gateway answered with status 502");
        }
        let e = response_error(302, b"", None, &[]);
        assert_eq!(e.kind(), ProviderErrorKind::InvalidResponse);
    }

    #[test]
    fn a_token_that_comes_back_is_removed() {
        let body = br#"{"error":{"message":"bad token eyJ-secret-token"}}"#;
        let e = response_error(401, body, None, &["eyJ-secret-token"]);
        assert!(!e.message().contains("eyJ"), "{e}");
    }
}
