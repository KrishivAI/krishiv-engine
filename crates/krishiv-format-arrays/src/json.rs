// SPDX-License-Identifier: Apache-2.0
//! JSON of Zarr metadata, with the bare `NaN` and `Infinity` Python writes.

use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use crate::error::bad_metadata;

/// Tokens Python's `json` writes that JSON does not have; the longest first.
const BARE: [&[u8]; 3] = [b"-Infinity", b"Infinity", b"NaN"];

/// Parses `bytes`; a bare `NaN`, `Infinity` or `-Infinity` becomes the string
/// of that name, which is how Zarr itself spells them.
pub(crate) fn parse(what: &str, bytes: &[u8]) -> FormatResult<Value> {
    serde_json::from_slice(bytes)
        .or_else(|first| match quote_bare_floats(bytes) {
            Some(fixed) => serde_json::from_slice(&fixed),
            None => Err(first),
        })
        .map_err(|e| bad_metadata(format!("{what} is not valid JSON: {e}")))
}

/// `value` as an object.
pub(crate) fn object<'a>(what: &str, value: &'a Value) -> FormatResult<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| bad_metadata(format!("{what} is not a JSON object")))
}

/// The member `name` of `map`.
pub(crate) fn member<'a>(map: &'a Map<String, Value>, name: &str) -> FormatResult<&'a Value> {
    map.get(name)
        .ok_or_else(|| bad_metadata(format!("the Zarr metadata has no `{name}`")))
}

/// `value` as a list of unsigned integers.
pub(crate) fn lengths(what: &str, value: &Value) -> FormatResult<Vec<u64>> {
    value
        .as_array()
        .and_then(|items| items.iter().map(Value::as_u64).collect())
        .ok_or_else(|| bad_metadata(format!("`{what}` is not a list of lengths")))
}

/// The name and the `configuration` of an extension point, which is an object
/// or only a name.
pub(crate) fn named<'a>(
    what: &str,
    value: &'a Value,
) -> FormatResult<(&'a str, Map<String, Value>)> {
    let bad = || bad_metadata(format!("an entry of the Zarr `{what}` has no valid name"));
    if let Value::String(name) = value {
        return Ok((name, Map::new()));
    }
    let map = value.as_object().ok_or_else(bad)?;
    let name = map.get("name").and_then(Value::as_str).ok_or_else(bad)?;
    match map.get("configuration") {
        None => Ok((name, Map::new())),
        Some(Value::Object(config)) => Ok((name, config.clone())),
        Some(_) => Err(bad()),
    }
}

/// `bytes` with the bare floats quoted; `None` when there are none.
fn quote_bare_floats(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(bytes.len());
    let (mut in_string, mut escaped, mut found) = (false, false, false);
    let mut rest = bytes;
    while let Some((&b, tail)) = rest.split_first() {
        // A key is never a float: there the token stays and fails to parse.
        let value = |t: &&&[u8]| {
            rest.strip_prefix(**t)
                .is_some_and(|after| !after.trim_ascii_start().starts_with(b":"))
        };
        if !in_string && let Some(token) = BARE.iter().find(value) {
            out.push(b'"');
            out.extend_from_slice(token);
            out.push(b'"');
            rest = rest.get(token.len()..).unwrap_or_default();
            found = true;
            continue;
        }
        if escaped {
            escaped = false;
        } else if b == b'\\' {
            escaped = in_string;
        } else if b == b'"' {
            in_string = !in_string;
        }
        out.push(b);
        rest = tail;
    }
    found.then_some(out)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::parse;

    #[test]
    fn bare_floats_become_strings_and_text_is_kept() {
        let v = parse(
            "t",
            br#"{"a": NaN, "b": [-Infinity, Infinity], "c": "is NaN \" NaN"}"#,
        );
        assert_eq!(
            v.unwrap(),
            json!({"a": "NaN", "b": ["-Infinity", "Infinity"], "c": "is NaN \" NaN"})
        );
    }

    #[test]
    fn broken_json_is_an_error() {
        assert!(parse("t", b"{\"a\": Na}").is_err());
        assert!(parse("t", b"").is_err());
        assert!(parse("t", b"{NaN : 1}").is_err());
    }
}
