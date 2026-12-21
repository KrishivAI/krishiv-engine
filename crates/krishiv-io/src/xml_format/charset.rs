// SPDX-License-Identifier: Apache-2.0
//! The text of an XML file: its charset (a byte order mark, else the XML
//! declaration's `encoding`, else the `encoding`/`charset` option, else
//! UTF-8), decoded without damage, and without the byte order mark.

use crate::error::{FormatError, FormatResult};
use crate::text::Charset;

/// The `encoding` of an XML declaration at the start of `bytes`, if any.
fn declared(bytes: &[u8]) -> Option<String> {
    let head = &bytes[..bytes.len().min(512)];
    let head = String::from_utf8_lossy(head);
    // The declaration's target is exactly `xml`: `<?xml-stylesheet` is a processing instruction.
    let decl = head
        .trim_start()
        .strip_prefix("<?xml")
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_whitespace()))?;
    let decl = &decl[..decl.find("?>")?];
    let at = decl.find("encoding")?;
    let rest = decl[at + "encoding".len()..]
        .trim_start()
        .strip_prefix('=')?;
    let rest = rest.trim_start();
    let quote = rest.chars().next().filter(|c| matches!(c, '"' | '\''))?;
    let body = &rest[1..];
    Some(body[..body.find(quote)?].to_owned())
}

/// Whether `bytes` are well-formed in `charset`, for the UTF-16 and UTF-32
/// charsets (their decoder replaces what is malformed). True for the others.
fn wide_is_valid(bytes: &[u8], charset: Charset) -> bool {
    let (wide, big_endian, rest) = match (charset, bytes) {
        (Charset::Utf8 | Charset::Latin1 | Charset::Ascii, _) => return true,
        (Charset::Utf16, [0xFF, 0xFE, rest @ ..]) => (false, false, rest),
        (Charset::Utf16, [0xFE, 0xFF, rest @ ..]) => (false, true, rest),
        (Charset::Utf16Le, _) => (false, false, bytes),
        (Charset::Utf16 | Charset::Utf16Be, _) => (false, true, bytes),
        (Charset::Utf32, [0xFF, 0xFE, 0, 0, rest @ ..]) | (Charset::Utf32Le, rest) => {
            (true, false, rest)
        }
        (Charset::Utf32, [0, 0, 0xFE, 0xFF, rest @ ..])
        | (Charset::Utf32 | Charset::Utf32Be, rest) => (true, true, rest),
    };
    if wide {
        let (units, odd) = rest.as_chunks::<4>();
        odd.is_empty()
            && units.iter().all(|u| {
                let n = if big_endian {
                    u32::from_be_bytes(*u)
                } else {
                    u32::from_le_bytes(*u)
                };
                char::from_u32(n).is_some()
            })
    } else {
        let (units, odd) = rest.as_chunks::<2>();
        let units = units.iter().map(|u| {
            if big_endian {
                u16::from_be_bytes(*u)
            } else {
                u16::from_le_bytes(*u)
            }
        });
        odd.is_empty() && char::decode_utf16(units).all(|c| c.is_ok())
    }
}

/// `bytes` as the text of an XML file whose charset the option `fallback`
/// names (UTF-8 when unset).
///
/// # Errors
/// An encoding the declaration names that is not implemented, and bytes that
/// are not valid in the charset (they would otherwise read as U+FFFD).
pub(crate) fn decode(bytes: Vec<u8>, fallback: Charset) -> FormatResult<String> {
    let charset = if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        Charset::Utf8
    // No mark, but the NULs of a wide `<?xml`: the declaration cannot be read as ASCII-compatible text.
    } else if bytes.starts_with(&[b'<', 0, 0, 0]) {
        Charset::Utf32Le
    } else if bytes.starts_with(&[0, 0, 0, b'<']) {
        Charset::Utf32Be
    } else if bytes.starts_with(&[b'<', 0, b'?', 0]) {
        Charset::Utf16Le
    } else if bytes.starts_with(&[0, b'<', 0, b'?']) {
        Charset::Utf16Be
    // Before UTF-16: the little-endian UTF-32 mark starts with the UTF-16 one.
    } else if bytes.starts_with(&[0xFF, 0xFE, 0, 0]) || bytes.starts_with(&[0, 0, 0xFE, 0xFF]) {
        Charset::Utf32
    } else if bytes.starts_with(&[0xFE, 0xFF]) || bytes.starts_with(&[0xFF, 0xFE]) {
        Charset::Utf16
    } else if let Some(name) = declared(&bytes) {
        Charset::parse(Some(&name)).map_err(FormatError::Other)?
    } else {
        fallback
    };
    let text = match charset {
        Charset::Utf8 => String::from_utf8(bytes)
            .map_err(|e| FormatError::Corrupt(format!("the XML file is not valid UTF-8: {e}")))?,
        Charset::Ascii if !bytes.is_ascii() => {
            return Err(FormatError::Corrupt(
                "the XML file has bytes that are not US-ASCII".to_owned(),
            ));
        }
        other if !wide_is_valid(&bytes, other) => {
            return Err(FormatError::Corrupt(
                "the XML file is not valid UTF-16 or UTF-32".to_owned(),
            ));
        }
        other => other.decode(&bytes).into_owned(),
    };
    Ok(match text.strip_prefix('\u{FEFF}') {
        Some(rest) => rest.to_owned(),
        None => text,
    })
}
