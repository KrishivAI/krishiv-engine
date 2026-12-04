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

/// The text of an `object_store` path, whose segments percent-encode the
/// characters stores reject (`%` among them, so decoding is unambiguous).
#[must_use]
pub fn decode_store_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (bytes[i], hex) {
            (b'%', Some(b)) => {
                out.push(b);
                i += 3;
            }
            (b, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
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
