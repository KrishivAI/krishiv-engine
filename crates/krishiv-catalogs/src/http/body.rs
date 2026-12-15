// SPDX-License-Identifier: Apache-2.0
//! Bodies the REST catalogs send and read: Java `URLEncoder` form bodies, and JSON parsed only after a depth
//! pre-scan, so the parser never recurses past the limit.

use std::fmt::Write as _;

use serde_json::Value;

use super::error::{HttpError, HttpLimit};

/// One form value as Java's `URLEncoder` writes it: alphanumerics and `.-*_` as they are, a space as `+`, every
/// other byte of the UTF-8 form as `%XX`.
#[must_use]
pub(crate) fn form_value(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for &b in text.as_bytes() {
        match b {
            b' ' => out.push('+'),
            b if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'*' | b'_') => {
                out.push(char::from(b));
            }
            b => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

/// A form body from `(key, value)` pairs, in order.
#[must_use]
pub(crate) fn form_body(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", form_value(k), form_value(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// Whether a JSON text nests objects and arrays no deeper than `max_depth`. Strings (with their escapes) are
/// skipped, so brackets inside them do not count. Does not validate the JSON: the parser does that after.
#[must_use]
pub(crate) fn json_depth_within(bytes: &[u8], max_depth: usize) -> bool {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    for &b in bytes {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > max_depth {
                    return false;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    true
}

/// Parses a body nested at most `max_depth` deep (pre-scanned, so the parser never recurses past it).
pub(crate) fn parse_limited(body: &[u8], max_depth: usize) -> Result<Value, HttpError> {
    if !json_depth_within(body, max_depth) {
        return Err(HttpError::Limit(HttpLimit::Depth));
    }
    serde_json::from_slice(body).map_err(|e| HttpError::Protocol(format!("not JSON: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn form_values_follow_java_url_encoder() {
        assert_eq!(form_value("client_credentials"), "client_credentials");
        assert_eq!(form_value("a b*c~d"), "a+b*c%7Ed");
        assert_eq!(form_value("PRINCIPAL_ROLE:ALL"), "PRINCIPAL_ROLE%3AALL");
        assert_eq!(
            form_body(&[("grant_type", "client_credentials"), ("scope", "catalog")]),
            "grant_type=client_credentials&scope=catalog"
        );
    }

    #[test]
    fn depth_counts_brackets_outside_strings_only() {
        assert!(json_depth_within(br#"{"a":[1,{"b":2}]}"#, 3));
        assert!(!json_depth_within(br#"{"a":[1,{"b":2}]}"#, 2));
        assert!(json_depth_within(br#"{"a":"[[[[{{{{\"]]]"}"#, 1));
        let deep = format!("{}{}", "[".repeat(65), "]".repeat(65));
        assert!(!json_depth_within(deep.as_bytes(), 64));
        let ok = format!("{}{}", "[".repeat(64), "]".repeat(64));
        assert!(json_depth_within(ok.as_bytes(), 64));
    }
}
