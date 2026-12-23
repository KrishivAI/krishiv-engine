// SPDX-License-Identifier: Apache-2.0
//! Vortex's errors as the engine's. Vortex reports an encoding this build does
//! not register only as text, so its name is read from the message.

use std::fmt;

use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_io::FormatError;

/// How the pinned Vortex names an encoding missing from the registry, for
/// arrays and for layouts. `Unknown encoding index` is another case: an index
/// outside the file's own table, which is corruption.
const UNKNOWN: [&str; 2] = ["Unknown encoding: ", "Unknown layout encoding: "];

/// Longest encoding id repeated in an error: the id comes from the file.
const MAX_ID: usize = 64;

/// `e`, raised while reading `what`, as `corrupt`; or as an unsupported
/// feature when the file uses an encoding this build does not know.
pub(crate) fn vortex_error(
    what: &str,
    corrupt: fn(String) -> FormatError,
    e: &dyn fmt::Display,
) -> FormatError {
    let text = e.to_string();
    match unknown_encoding(&text) {
        Some(id) => FormatError::Failed(
            KrishivUnsupportedFeature {
                feature: format!("the Vortex encoding {id}"),
            }
            .into(),
        ),
        None => corrupt(format!("{what}: {text}")),
    }
}

fn unknown_encoding(text: &str) -> Option<&str> {
    let rest = UNKNOWN
        .iter()
        .find_map(|marker| text.split_once(marker))
        .map(|(_, rest)| rest)?;
    let len = rest
        .bytes()
        .take(MAX_ID)
        .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        .count();
    (len > 0).then(|| &rest[..len])
}

#[cfg(test)]
mod tests {
    use super::unknown_encoding;

    #[test]
    fn only_a_registry_miss_names_an_encoding() {
        let id = |text| unknown_encoding(text);
        assert_eq!(
            id("Other error: Unknown encoding: vortex.new\nBacktrace:"),
            Some("vortex.new")
        );
        assert_eq!(id("Unknown layout encoding: a.b_c-1 (x)"), Some("a.b_c-1"));
        assert_eq!(id("Unknown encoding index: 7"), None);
        assert_eq!(id("Unknown layout encoding index: 7"), None);
        assert_eq!(id("Unknown encoding: \u{e9}"), None);
        assert_eq!(
            id(&format!("Unknown encoding: {}", "a".repeat(200))).map(str::len),
            Some(64)
        );
    }
}
