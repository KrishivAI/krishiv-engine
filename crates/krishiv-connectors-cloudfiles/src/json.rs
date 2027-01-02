// SPDX-License-Identifier: Apache-2.0
//! Parsing JSON that somebody else wrote.

use serde_json::Value;

/// Deeper than any answer or event is.
const MAX_DEPTH: usize = 32;

/// The JSON of `text`, unless it is not JSON or nests too deeply.
pub(crate) fn parse(text: &[u8]) -> Option<Value> {
    if depth_within(text, MAX_DEPTH) {
        serde_json::from_slice(text).ok()
    } else {
        None
    }
}

/// Whether a JSON text nests no deeper than `max`, so that the parser cannot recurse past it.
fn depth_within(json: &[u8], max: usize) -> bool {
    let (mut depth, mut in_string, mut escaped) = (0_usize, false, false);
    for &b in json {
        match b {
            _ if escaped => escaped = false,
            b'\\' if in_string => escaped = true,
            b'"' => in_string = !in_string,
            _ if in_string => {}
            b'{' | b'[' => {
                depth += 1;
                if depth > max {
                    return false;
                }
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn depth_ignores_brackets_in_strings() {
        assert!(depth_within(br#"{"a":"[[[\"[["}"#, 1));
        assert!(depth_within(b"[[],[]]", 2));
        assert!(!depth_within(b"[[[]]]", 2));
    }

    #[test]
    fn text_that_nests_too_deeply_is_not_parsed() {
        let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        assert!(parse(nested(MAX_DEPTH).as_bytes()).is_some());
        assert!(parse(nested(MAX_DEPTH + 1).as_bytes()).is_none());
    }
}
