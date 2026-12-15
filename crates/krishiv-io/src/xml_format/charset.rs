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
    let decl = head.trim_start().strip_prefix("<?xml")?;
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

/// `bytes` as the text of an XML file whose charset the option `fallback`
/// names (UTF-8 when unset).
///
/// # Errors
/// An encoding the declaration names that is not implemented, and bytes that
/// are not valid in the charset (they would otherwise read as U+FFFD).
pub(crate) fn decode(bytes: Vec<u8>, fallback: Charset) -> FormatResult<String> {
    let charset = if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        Charset::Utf8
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
        other => other.decode(&bytes).into_owned(),
    };
    Ok(match text.strip_prefix('\u{FEFF}') {
        Some(rest) => rest.to_owned(),
        None => text,
    })
}
