// SPDX-License-Identifier: Apache-2.0
//! Canary-value harness for the secret acceptance matrix (design §Acceptance). A `Canary` is a
//! unique secret value; every surface that could show it (EXPLAIN, profiles, logs, `system.*`
//! tables, history, events, debug bundles, errors, plan-codec bytes) is handed to
//! [`Canary::assert_absent`], which looks for the value as written and in the encodings a
//! formatter tends to apply (base64, hex, percent and URL encoding, JSON and Debug escapes). Test support only.

use std::fmt::Write as _;
use std::io;
use std::sync::{Arc, Mutex};

/// A secret value that must never appear in an output surface.
pub(crate) struct Canary {
    value: String,
}

impl Canary {
    /// A canary whose text is unlikely to occur by chance; `tag` says which test made it.
    pub(crate) fn new(tag: &str) -> Self {
        Self {
            value: format!("cnry-{tag}-9f3a\"\\/+=é7c1"),
        }
    }

    /// The value to hand to a provider.
    pub(crate) fn value(&self) -> &str {
        &self.value
    }

    /// Every form of the value a surface might print, each at least 8 bytes long.
    pub(crate) fn forms(&self) -> Vec<(&'static str, Vec<u8>)> {
        let v = self.value.as_bytes();
        let mut forms = vec![
            ("raw", v.to_vec()),
            ("base64", base64(v, false).into_bytes()),
            ("base64url", base64(v, true).into_bytes()),
            ("hex", hex(v, false).into_bytes()),
            ("HEX", hex(v, true).into_bytes()),
            ("percent", percent(v).into_bytes()),
            ("url", url_encode(v).into_bytes()),
            ("debug", escape_debug(&self.value).into_bytes()),
            ("json", json_escape(&self.value, false).into_bytes()),
            ("json slash", json_escape(&self.value, true).into_bytes()),
            ("reversed", v.iter().rev().copied().collect()),
        ];
        // A formatter that cuts the value keeps its head: the first 12 bytes must not show either.
        forms.push(("prefix", v[..12.min(v.len())].to_vec()));
        // Inside a longer base64 text (`user:password`) the value may start at any of three
        // positions of a group.
        for (name, url, before) in [
            ("base64 at 0", false, 0),
            ("base64 at 1", false, 1),
            ("base64 at 2", false, 2),
            ("base64url at 0", true, 0),
            ("base64url at 1", true, 1),
            ("base64url at 2", true, 2),
        ] {
            forms.push((name, base64_inner(v, url, before).into_bytes()));
        }
        forms
    }

    /// The names of the forms found in `surface`, empty when it is clean.
    pub(crate) fn found_in(&self, surface: &[u8]) -> Vec<&'static str> {
        self.forms()
            .into_iter()
            .filter(|(_, form)| contains(surface, form))
            .map(|(name, _)| name)
            .collect()
    }

    /// Fail the test, naming the surface and form, when `surface` holds the value.
    pub(crate) fn assert_absent(&self, name: &str, surface: impl AsRef<[u8]>) {
        let found = self.found_in(surface.as_ref());
        assert!(
            found.is_empty(),
            "the canary leaked into {name} as {found:?}"
        );
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn base64(bytes: &[u8], url: bool) -> String {
    let table: &[u8; 64] = if url {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    } else {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    };
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(char::from(table[(n >> (18 - 6 * i) & 63) as usize]));
        }
    }
    out
}

/// The characters of a base64 text that `bytes` alone decide when `before` bytes precede them in
/// their group of three, whatever those bytes and the following ones are.
fn base64_inner(bytes: &[u8], url: bool, before: usize) -> String {
    let mut padded = vec![0; before];
    padded.extend_from_slice(bytes);
    let (start, end) = ((before * 8).div_ceil(6), padded.len() * 8 / 6);
    base64(&padded, url)[start..end].to_owned()
}

fn hex(bytes: &[u8], upper: bool) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = if upper {
            write!(s, "{b:02X}")
        } else {
            write!(s, "{b:02x}")
        };
        s
    })
}

fn percent(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        if b.is_ascii_alphanumeric() {
            s.push(char::from(*b));
        } else {
            let _ = write!(s, "%{b:02X}");
        }
        s
    })
}

/// RFC 3986 form encoding: unreserved bytes (`A-Z a-z 0-9 - . _ ~`) stay, every other byte is `%XX`.
fn url_encode(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, &b| {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
        out
    })
}

fn escape_debug(s: &str) -> String {
    let d = format!("{s:?}");
    d[1..d.len() - 1].to_owned()
}

/// ASCII JSON; `slash` also escapes `/`, which JSON allows and some writers do.
fn json_escape(s: &str, slash: bool) -> String {
    let mut out = String::new();
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '/' if slash => out.push_str("\\/"),
            c if u32::from(c) > 0x7e => {
                let mut units = [0u16; 2];
                for u in c.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{u:04x}");
                }
            }
            c => out.push(c),
        }
    }
    out
}

/// A `tracing` writer that keeps every byte written, for the "tracing at every level" case:
/// install it with `tracing_subscriber::fmt().with_max_level(TRACE).with_writer(capture.writer())`
/// under `tracing::subscriber::with_default`, run the query, then scan [`LogCapture::bytes`].
#[derive(Clone, Default)]
pub(crate) struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl LogCapture {
    /// Everything logged so far.
    pub(crate) fn bytes(&self) -> Vec<u8> {
        self.0.lock().map(|b| b.clone()).unwrap_or_default()
    }

    /// A writer factory for `with_writer`.
    pub(crate) fn writer(&self) -> impl Fn() -> LogCapture + Clone + 'static {
        let this = self.clone();
        move || this.clone()
    }
}

impl io::Write for LogCapture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Ok(mut b) = self.0.lock() {
            b.extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_form_is_caught_and_clean_text_passes() {
        let c = Canary::new("t");
        for (name, form) in c.forms() {
            let mut surface = b"prefix ".to_vec();
            surface.extend_from_slice(&form);
            assert!(c.found_in(&surface).contains(&name), "{name} not caught");
        }
        c.assert_absent("a clean log", "query finished in 12 ms, 3 rows");
    }

    #[test]
    #[should_panic(expected = "leaked into the EXPLAIN text")]
    fn a_leak_names_its_surface() {
        let c = Canary::new("t");
        c.assert_absent("the EXPLAIN text", format!("password = {}", c.value()));
    }

    #[test]
    fn a_value_inside_a_base64_text_is_caught_at_every_position() {
        let c = Canary::new("t");
        for (before, name) in ["", "u", "u:"].iter().zip(["at 0", "at 1", "at 2"]) {
            let text = base64(format!("{before}{}@host", c.value()).as_bytes(), false);
            let found = c.found_in(text.as_bytes());
            assert!(
                found.contains(&format!("base64 {name}").as_str()),
                "{before:?}: {found:?}"
            );
        }
    }

    #[test]
    fn json_with_and_without_escaped_slashes_is_caught() {
        let c = Canary::new("t");
        assert_eq!(
            c.found_in(br#"{"pw":"cnry-t-9f3a\"\\/+=\u00e97c1"}"#),
            ["json"]
        );
        assert_eq!(
            c.found_in(br#"{"pw":"cnry-t-9f3a\"\\\/+=\u00e97c1"}"#),
            ["json slash"]
        );
    }

    #[test]
    fn encoders_match_known_vectors() {
        assert_eq!(base64(b"foobar", false), "Zm9vYmFy");
        assert_eq!(base64(b"ab", false), "YWI");
        assert_eq!(base64(&[0xfb, 0xff], true), "-_8");
        assert_eq!(hex(b"\x01\xab", true), "01AB");
        assert_eq!(percent(b"a b/"), "a%20b%2F");
        assert_eq!(url_encode(b"a-b_c.d~e f"), "a-b_c.d~e%20f");
        let c = Canary::new("t");
        let url = c
            .forms()
            .into_iter()
            .find(|(n, _)| *n == "url")
            .map(|(_, f)| f);
        assert_eq!(
            url.as_deref(),
            Some(&b"cnry-t-9f3a%22%5C%2F%2B%3D%C3%A97c1"[..])
        );
    }

    #[test]
    fn the_capture_sees_tracing_at_every_level() {
        let c = Canary::new("log");
        let cap = LogCapture::default();
        let sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(cap.writer())
            .finish();
        tracing::subscriber::with_default(sub, || {
            tracing::trace!("secret {}", c.value());
        });
        assert!(!c.found_in(&cap.bytes()).is_empty());
    }
}
