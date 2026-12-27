// SPDX-License-Identifier: Apache-2.0
//! Secret references in settings (ADR 0038): `env:NAME` or `file:/path`, never a value
//! in a configuration dump. A `file:` secret readable by group or others refuses startup
//! (threat model T-A3).

use std::path::PathBuf;

use crate::error::{KrishivError, KrishivInvalidConfigValue};
use crate::secret::SecretString;

/// The longest secret accepted, in bytes: the longest bearer token the server hashes
/// (design §3.3's JWT cap), so every configured secret can be presented.
pub const MAX_SECRET_BYTES: usize = 16 * 1024;

/// Where a secret comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SecretRef {
    /// `env:NAME`: the environment variable `NAME`.
    Env(String),
    /// `file:/path`: the file's contents, one trailing line break removed.
    File(PathBuf),
    /// A value given inline. Only Spark's `spark.connect.authenticate.token` takes one, so a
    /// Spark configuration works unchanged.
    Inline(SecretString),
}

impl SecretRef {
    /// Parses the setting `key = raw`. Without `allow_inline` a value that is not a reference
    /// is refused (its text is never echoed).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for an empty reference or an inline value where none is
    /// allowed.
    pub fn parse(key: &str, raw: &str, allow_inline: bool) -> Result<Self, KrishivError> {
        if let Some(name) = raw.strip_prefix("env:") {
            if name.is_empty() {
                return Err(invalid(
                    key,
                    "env:",
                    "an environment variable name is required",
                ));
            }
            return Ok(Self::Env(name.to_owned()));
        }
        if let Some(path) = raw.strip_prefix("file:") {
            if path.is_empty() {
                return Err(invalid(key, "file:", "a file path is required"));
            }
            return Ok(Self::File(PathBuf::from(path)));
        }
        if allow_inline {
            return Ok(Self::Inline(SecretString::new(raw)));
        }
        Err(invalid(
            key,
            crate::secret::REDACTED,
            "a secret must be a reference, env:NAME or file:/path (ADR 0038)",
        ))
    }

    /// The secret.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the variable is unset, the file cannot be read, or
    /// the file is readable by group or others.
    pub fn resolve(&self, key: &str) -> Result<SecretString, KrishivError> {
        match self {
            Self::Env(name) => std::env::var(name).map(SecretString::new).map_err(|_| {
                invalid(
                    key,
                    &format!("env:{name}"),
                    "the environment variable is not set",
                )
            }),
            Self::File(path) => {
                // A token plus one line break (CRLF) at most: a longer file is refused before
                // the line break is removed, so it is never cut to fit.
                let most = MAX_SECRET_BYTES + 2;
                let secret = read_private_file(key, path, most)?;
                let mut text = secret.expose_secret().to_owned();
                if text.ends_with('\n') {
                    text.pop();
                    if text.ends_with('\r') {
                        text.pop();
                    }
                }
                Ok(SecretString::new(text))
            }
            Self::Inline(secret) => Ok(secret.clone()),
        }
    }

    /// Whether this is an inline value.
    #[must_use]
    pub fn is_inline(&self) -> bool {
        matches!(self, Self::Inline(_))
    }
}

/// The contents of the private file `path` (a secret, or a TLS key), at most `most` bytes.
///
/// The path is checked before it is opened, so a FIFO or device is refused instead of blocking
/// startup in `open`; the handle is checked again, so the file checked is the file read. A file
/// readable by group or others, or longer than `most`, is refused.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a file that is refused or cannot be read.
pub fn read_private_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
) -> Result<SecretString, KrishivError> {
    read_checked_file(key, path, most, check_private)
}

/// The contents of the file `path` as [`read_private_file`] reads it, with `check` deciding from
/// the file's metadata whether it is private enough. `check` gets the key and the path as shown in
/// errors.
///
/// # Errors
///
/// The errors of [`read_private_file`], and those of `check`.
pub fn read_checked_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
    check: fn(&str, &str, &std::fs::Metadata) -> Result<(), KrishivError>,
) -> Result<SecretString, KrishivError> {
    use std::io::Read as _;
    let shown = format!("file:{}", path.display());
    let unreadable =
        |e: std::io::Error| invalid(key, &shown, &format!("cannot be read: {}", e.kind()));
    check(key, &shown, &std::fs::metadata(path).map_err(unreadable)?)?;
    let file = std::fs::File::open(path).map_err(unreadable)?;
    check(key, &shown, &file.metadata().map_err(unreadable)?)?;
    let mut bytes = Vec::new();
    file.take(most as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() > most {
        return Err(invalid(
            key,
            &shown,
            &format!("the file is longer than {most} bytes"),
        ));
    }
    let text =
        String::from_utf8(bytes).map_err(|_| invalid(key, &shown, "the file is not UTF-8"))?;
    Ok(SecretString::new(text))
}

/// Refuses a secret file that group or others may read.
#[cfg(unix)]
fn check_private(key: &str, shown: &str, meta: &std::fs::Metadata) -> Result<(), KrishivError> {
    use std::os::unix::fs::PermissionsExt;
    if !meta.is_file() {
        return Err(invalid(key, shown, "not a regular file"));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        return Err(invalid(
            key,
            shown,
            "the file is readable by group or others; make it mode 0600 or 0400",
        ));
    }
    Ok(())
}

/// Other platforms have no mode bits to check.
#[cfg(not(unix))]
fn check_private(_key: &str, _shown: &str, _meta: &std::fs::Metadata) -> Result<(), KrishivError> {
    Ok(())
}

/// `KRISHIV_INVALID_CONFIG_VALUE` for `key`; `shown` must never be a secret.
#[must_use]
pub fn invalid(key: &str, shown: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{shown}'"),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reference_is_parsed_and_a_bare_value_is_refused_without_its_text() {
        let parse = |raw| SecretRef::parse("k", raw, false);
        assert_eq!(parse("env:A").unwrap(), SecretRef::Env("A".to_owned()));
        assert_eq!(parse("file:/a").unwrap(), SecretRef::File("/a".into()));
        assert!(parse("env:").is_err() && parse("file:").is_err());
        let e = parse("hunter2").unwrap_err().to_string();
        assert!(!e.contains("hunter2"), "{e}");
        assert!(SecretRef::parse("k", "hunter2", true).unwrap().is_inline());
    }

    #[test]
    fn an_unset_variable_is_refused_by_name() {
        let e = SecretRef::Env("KRISHIV_TEST_UNSET_SECRET".to_owned())
            .resolve("k")
            .unwrap_err()
            .to_string();
        assert!(e.contains("KRISHIV_TEST_UNSET_SECRET"), "{e}");
    }
}
