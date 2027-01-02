// SPDX-License-Identifier: Apache-2.0
//! The one form in which a pipeline's `storage` location is stored, compared and used.
//!
//! A pipeline is identified by its storage, and no storage may contain another, so two ways to write one place must
//! be one string. Everything after [`canonical_storage`] uses its result, never what the caller sent: a check on
//! one form and a write to another would miss each other.

use std::fmt::Write as _;

use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, PIPELINE_CATALOG_LOCATION, PIPELINE_MANAGED_STORAGE_ROOT,
};
use krishiv_common::error::{KrishivError, KrishivPipelineStorageInvalid};

use super::store::contains;

/// The canonical form of `krishiv.pipeline.managedStorageRoot`, `None` when it is not set.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a value that is no storage location. The error never repeats it.
pub(crate) fn managed_root(config: &Config) -> Result<Option<String>, KrishivError> {
    location(config, &PIPELINE_MANAGED_STORAGE_ROOT)
}

/// The canonical form of `krishiv.pipeline.catalogLocation`, `None` when it is not set.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a value that is no storage location, or that equals, contains or lies under
/// the managed storage root, where callers without a right on the path deploy. The error never repeats it.
pub(crate) fn catalog_location(config: &Config) -> Result<Option<String>, KrishivError> {
    let entry = &PIPELINE_CATALOG_LOCATION;
    let Some(catalog) = location(config, entry)? else {
        return Ok(None);
    };
    if managed_root(config)?.is_some_and(|root| overlap(&root, &catalog)) {
        return Err(crate::egress::invalid(
            entry.key,
            "(redacted)",
            "it must not contain, equal or lie under krishiv.pipeline.managedStorageRoot",
        ));
    }
    Ok(Some(catalog))
}

fn location(config: &Config, entry: &ConfigEntry) -> Result<Option<String>, KrishivError> {
    let Some(uri) = config.get(entry).and_then(ConfigValue::as_str) else {
        return Ok(None);
    };
    canonical_storage(uri).map(Some).map_err(|_| {
        crate::egress::invalid(
            entry.key,
            "(redacted)",
            "it must be a storage URI, such as s3://bucket/pipelines",
        )
    })
}

/// Whether one of two canonical locations contains the other.
fn overlap(a: &str, b: &str) -> bool {
    contains(a, b) || contains(b, a)
}

/// Whether `storage`, in its canonical form, would share files with the server's pipeline catalog.
pub(super) fn holds_catalog(config: &Config, storage: &str) -> bool {
    catalog_location(config)
        .ok()
        .flatten()
        .is_some_and(|catalog| overlap(&catalog, storage))
}

/// Whether `storage`, in its canonical form, is a direct child folder of the managed storage root.
pub(super) fn is_managed(config: &Config, storage: &str) -> bool {
    managed_root(config).ok().flatten().is_some_and(|root| {
        storage
            .strip_prefix(&root)
            .and_then(|rest| rest.strip_prefix('/'))
            .is_some_and(|child| !child.is_empty() && !child.contains('/'))
    })
}

/// The canonical form of a storage URI.
///
/// - `s3a` and `s3n` are `s3`; `abfs`, `wasb` and `wasbs` are `abfss`, on the `dfs` endpoint of the account;
///   `file:/a` is `file:///a`.
/// - The scheme and the bucket or host are in lower case.
/// - In the path, escapes of unreserved characters are decoded, other escapes are in upper case, and characters a
///   URI cannot hold are escaped. One `/` at the end is dropped.
///
/// # Errors
/// `KRISHIV_PIPELINE_STORAGE_INVALID` for a location that an object store could read in two ways (`.`, `..` or
/// empty segments, escaped slashes), or that holds a query, a fragment or credentials, or that names no bucket or
/// Azure account. The error never repeats the location, which can hold a secret.
pub(crate) fn canonical_storage(uri: &str) -> Result<String, KrishivError> {
    if uri.contains(['?', '#']) {
        return Err(invalid("it has a query or a fragment"));
    }
    if uri.contains('\\') || uri.chars().any(char::is_control) {
        return Err(invalid("it has a backslash or a control character"));
    }
    let Some((scheme, rest)) = uri.split_once(':').filter(|(scheme, _)| is_scheme(scheme)) else {
        return Err(invalid(
            "it has no scheme; write it as a URI, such as s3://bucket/path or file:///path",
        ));
    };
    let scheme = scheme.to_ascii_lowercase();
    let (authority, path) = match rest.strip_prefix("//") {
        Some(rest) => rest.split_at(rest.find('/').unwrap_or(rest.len())),
        None if scheme == "file" && rest.starts_with('/') => ("", rest),
        None => return Err(invalid("the scheme is not followed by ://")),
    };
    let (scheme, authority) = match scheme.as_str() {
        "file" if authority.is_empty() => ("file", String::new()),
        "file" => return Err(invalid("a file location cannot name a host")),
        "s3" | "s3a" | "s3n" => ("s3", bucket(authority)?),
        "abfs" | "abfss" | "wasb" | "wasbs" => ("abfss", azure(authority)?),
        "az" | "azure" | "adl" => return Err(no_account()),
        other => (other, bucket(authority)?),
    };
    let path = canonical_path(path)?;
    if scheme == "file" && path.is_empty() {
        return Err(invalid("it is the root of the file system"));
    }
    Ok(format!("{scheme}://{authority}{path}"))
}

fn is_scheme(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_alphabetic())
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

/// A bucket or host, without user information.
fn bucket(authority: &str) -> Result<String, KrishivError> {
    if authority.contains('@') {
        return Err(credentials());
    }
    host(authority)
}

fn host(text: &str) -> Result<String, KrishivError> {
    if text.is_empty() {
        return Err(invalid("it names no bucket or host"));
    }
    if text.contains('%') || text.contains(char::is_whitespace) {
        return Err(invalid("its bucket or host has an escape or a space"));
    }
    Ok(text.to_lowercase())
}

/// `container@account.dfs.<suffix>`: one container is one place on the `blob` and the `dfs` endpoint.
fn azure(authority: &str) -> Result<String, KrishivError> {
    let (container, account) = authority.split_once('@').ok_or_else(no_account)?;
    if container.contains(':') || account.contains('@') {
        return Err(credentials());
    }
    let (container, account) = (host(container)?, host(account)?);
    Ok(match account.split_once(".blob.") {
        Some((name, suffix)) if !name.contains('.') => format!("{container}@{name}.dfs.{suffix}"),
        _ => format!("{container}@{account}"),
    })
}

/// The path that canonical storage URI names: a local file system and an object store both take
/// a path or key as written, so the URI's escapes are read back here. `%2F` is no separator and
/// stays; so does a path whose bytes are no UTF-8.
pub(crate) fn located(uri: &str) -> std::borrow::Cow<'_, str> {
    if !uri.contains('%') {
        return uri.into();
    }
    let mut pieces = uri.split('%');
    let mut out = pieces.next().unwrap_or_default().as_bytes().to_vec();
    for piece in pieces {
        let byte = piece
            .get(..2)
            .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            .filter(|byte| *byte != b'/');
        match byte {
            Some(byte) => {
                out.push(byte);
                out.extend_from_slice(piece.get(2..).unwrap_or_default().as_bytes());
            }
            None => {
                out.push(b'%');
                out.extend_from_slice(piece.as_bytes());
            }
        }
    }
    String::from_utf8(out).map_or_else(|_| uri.into(), Into::into)
}

/// The path with one spelling per character, empty for the root.
fn canonical_path(path: &str) -> Result<String, KrishivError> {
    let mut out = String::with_capacity(path.len());
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            if is_path_byte(byte) {
                out.push(char::from(byte));
            } else {
                push_escape(&mut out, byte);
            }
            continue;
        }
        let digit = |b: Option<u8>| b.and_then(|b| char::from(b).to_digit(16));
        let value = digit(bytes.next())
            .zip(digit(bytes.next()))
            .and_then(|(high, low)| u8::try_from(high * 16 + low).ok())
            .ok_or_else(|| invalid("it has a % that starts no escape; write a % as %25"))?;
        match value {
            b'/' | b'\\' => return Err(invalid("it has an escaped slash or backslash")),
            0..=0x1f | 0x7f => return Err(invalid("it has an escaped control character")),
            // What a path holds unescaped is written so: `located` reads both as one key.
            value if is_path_byte(value) => out.push(char::from(value)),
            value => push_escape(&mut out, value),
        }
    }
    if out.ends_with('/') {
        out.pop();
    }
    // The path is empty or starts with a slash, so the first piece is not a segment.
    if out
        .split('/')
        .skip(1)
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(invalid("it has an empty, . or .. path segment"));
    }
    Ok(out)
}

/// RFC 3986 `unreserved`.
fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

/// RFC 3986 `pchar` and the slash: what a path holds unescaped.
fn is_path_byte(byte: u8) -> bool {
    is_unreserved(byte)
        || matches!(
            byte,
            b'/' | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
        )
}

fn push_escape(out: &mut String, byte: u8) {
    // Writing to a `String` cannot fail.
    let _ = write!(out, "%{byte:02X}");
}

fn credentials() -> KrishivError {
    invalid("it has user information; configure credentials for the store instead")
}

fn no_account() -> KrishivError {
    invalid(
        "it names no Azure storage account; write it as abfss://container@account.dfs.core.windows.net/path",
    )
}

fn invalid(reason: &str) -> KrishivError {
    KrishivPipelineStorageInvalid {
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
