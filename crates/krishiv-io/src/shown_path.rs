// SPDX-License-Identifier: Apache-2.0
//! Paths as Spark's messages and metadata columns print them.
//!
//! Spark 4.2.0 prints a local file two ways: a Hadoop `Path` (`file:/a b/f`,
//! footer errors and directory listings) and the file's URI
//! (`file:///a%20b/f`, every error its scan raises).

use std::borrow::Cow;

/// The path as a scan's error prints it, from [`FileRef::display_path`](crate::FileRef::display_path):
/// a local `file:/<path>` becomes `file:///<path quoted as a URI>`; any other path is unchanged.
#[must_use]
pub fn scan_path(display: &str) -> Cow<'_, str> {
    match display.strip_prefix("file:/") {
        Some(rest) if !rest.starts_with('/') => Cow::Owned(format!("file:///{}", uri_path(rest))),
        _ => Cow::Borrowed(display),
    }
}

/// Quotes a path as `java.net.URI` does: unreserved and path punctuation
/// stay, other non-ASCII characters stay literal, everything else (space,
/// `%`, controls, `#`, `?`, ...) is percent-encoded as UTF-8.
#[must_use]
pub fn uri_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for c in path.chars() {
        let keep = if c.is_ascii() {
            c.is_ascii_alphanumeric() || "-._~!$&'()*+,;=:@/".contains(c)
        } else {
            !c.is_control() && !c.is_whitespace()
        };
        if keep {
            out.push(c);
        } else {
            let mut buf = [0u8; 4];
            for b in c.encode_utf8(&mut buf).bytes() {
                out.push_str(&format!("%{b:02X}"));
            }
        }
    }
    out
}
