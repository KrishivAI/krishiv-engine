// SPDX-License-Identifier: Apache-2.0
//! The token endpoint's answers (RFC 6749 §5, RFC 8693 §2.2): an `OAuthTokenResponse` and the OAuth `error` code of
//! a refusal (never `error_description`). Parsed by hand from a `serde_json::Value`: a required field missing or of
//! the wrong type is a protocol error, an unknown field is ignored.

use krishiv_common::secret::SecretString;
use serde_json::{Map, Value};

use crate::http::body::parse_limited;
use crate::http::error::HttpError;

/// The nesting limit for bodies parsed only for an error code (an error body is never refused, only ignored).
const ERROR_BODY_DEPTH: usize = 64;

fn protocol(what: &str) -> HttpError {
    HttpError::Protocol(what.to_owned())
}

fn take_string(
    m: &mut Map<String, Value>,
    key: &str,
    what: &str,
) -> Result<Option<String>, HttpError> {
    match m.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(protocol(&format!("`{key}` of {what} is not a string"))),
    }
}

/// An `OAuthTokenResponse`: the token and how long it lives.
#[derive(Debug)]
pub(crate) struct TokenResponse {
    pub(crate) access_token: SecretString,
    pub(crate) expires_in: Option<u64>,
}

pub(crate) fn token_response(v: Value) -> Result<TokenResponse, HttpError> {
    let Value::Object(mut m) = v else {
        return Err(protocol("the token response is not an object"));
    };
    let access_token = take_string(&mut m, "access_token", "the token response")?
        .map(SecretString::from)
        .ok_or_else(|| protocol("the token response has no access_token"))?;
    let token_type = take_string(&mut m, "token_type", "the token response")?
        .ok_or_else(|| protocol("the token response has no token_type"))?;
    if !token_type.eq_ignore_ascii_case("bearer") {
        return Err(protocol("the token response is not a bearer token"));
    }
    let expires_in = match m.remove("expires_in") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| protocol("`expires_in` is not a non-negative integer"))?,
        ),
    };
    Ok(TokenResponse {
        access_token,
        expires_in,
    })
}

/// The OAuth `error` code of a token endpoint's error body (never `error_description`).
pub(crate) fn oauth_error(body: &[u8]) -> Option<String> {
    let Ok(Value::Object(mut m)) = parse_limited(body, ERROR_BODY_DEPTH) else {
        return None;
    };
    take_string(&mut m, "error", "an OAuth error")
        .ok()
        .flatten()
        // A code is a short ASCII token; anything else is not one.
        .filter(|c| c.len() <= 64 && c.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn tokens_and_oauth_errors() {
        let t =
            token_response(json!({"access_token": "a", "token_type": "Bearer", "expires_in": 60}))
                .unwrap();
        assert_eq!(
            (t.access_token.expose_secret(), t.expires_in),
            ("a", Some(60))
        );
        assert!(token_response(json!({"access_token": "a", "token_type": "mac"})).is_err());
        assert!(token_response(json!({"token_type": "bearer"})).is_err());
        assert_eq!(
            oauth_error(br#"{"error":"invalid_client","error_description":"x"}"#).as_deref(),
            Some("invalid_client")
        );
        assert_eq!(oauth_error(br#"{"error":"has a token eyJ..."}"#), None);
    }
}
