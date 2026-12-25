// SPDX-License-Identifier: Apache-2.0
//! Secret references in server settings (ADR 0038): `env:NAME` or `file:/path`, never a value
//! in a configuration dump. A `file:` secret readable by group or others refuses startup
//! (threat model T-A3).

use std::path::PathBuf;

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::secret::SecretString;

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
            krishiv_common::secret::REDACTED,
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
                let most = super::tokens::MAX_SECRET_BYTES + 2;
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
pub(crate) fn read_private_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
) -> Result<SecretString, KrishivError> {
    read_checked(key, path, most, check_private)
}

/// The contents of the TLS private key file `path`, at most `most` bytes: as [`read_private_file`],
/// and a file of root that its group may read is accepted too. That is how Kubernetes mounts a
/// Secret for a pod that does not run as root, and it renews such a file in place.
#[cfg(feature = "tls")]
pub(crate) fn read_key_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
) -> Result<SecretString, KrishivError> {
    read_checked(key, path, most, check_key)
}

/// The contents of `path`, which `check` accepts both before and after it is opened.
fn read_checked(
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

/// The contents of the public file `path` (a certificate chain or CA file), at most `most`
/// bytes: a regular file (checked before it is opened, so a FIFO cannot block startup).
#[cfg(feature = "tls")]
pub(crate) fn read_public_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
) -> Result<Vec<u8>, KrishivError> {
    use std::io::Read as _;
    let shown = format!("file:{}", path.display());
    let unreadable =
        |e: std::io::Error| invalid(key, &shown, &format!("cannot be read: {}", e.kind()));
    let regular = |m: &std::fs::Metadata| {
        if m.is_file() {
            Ok(())
        } else {
            Err(invalid(key, &shown, "not a regular file"))
        }
    };
    regular(&std::fs::metadata(path).map_err(unreadable)?)?;
    let file = std::fs::File::open(path).map_err(unreadable)?;
    regular(&file.metadata().map_err(unreadable)?)?;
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
    Ok(bytes)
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

/// Refuses a TLS key file that [`key_mode_is_safe`] does not accept.
#[cfg(all(unix, feature = "tls"))]
fn check_key(key: &str, shown: &str, meta: &std::fs::Metadata) -> Result<(), KrishivError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if !meta.is_file() {
        return Err(invalid(key, shown, "not a regular file"));
    }
    if key_mode_is_safe(meta.uid(), meta.permissions().mode()) {
        return Ok(());
    }
    Err(invalid(
        key,
        shown,
        "the key file is readable by group or others; make it mode 0600 or 0400 (a file of root may be \
         0440: for a Kubernetes Secret volume set `defaultMode: 0440`)",
    ))
}

#[cfg(all(not(unix), feature = "tls"))]
fn check_key(key: &str, shown: &str, meta: &std::fs::Metadata) -> Result<(), KrishivError> {
    check_private(key, shown, meta)
}

/// Whether a TLS key file of `owner` with `mode` is private enough: nothing for group and others,
/// or, when root owns it, at most read for the group. Only root can put a user in root's group or
/// change such a file, so the group is one the machine's administrator chose.
#[cfg(all(unix, feature = "tls"))]
fn key_mode_is_safe(owner: u32, mode: u32) -> bool {
    mode & 0o077 == 0 || (owner == 0 && mode & 0o037 == 0)
}

/// `KRISHIV_INVALID_CONFIG_VALUE` for `key`; `shown` must never be a secret.
pub(crate) fn invalid(key: &str, shown: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{shown}'"),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(all(test, unix, feature = "tls"))]
mod tests {
    use super::key_mode_is_safe;

    #[test]
    fn a_tls_key_may_be_group_readable_only_when_root_owns_it() {
        for (owner, mode) in [
            (0, 0o440),
            (0, 0o400),
            (0, 0o640),
            (1000, 0o600),
            (1000, 0o400),
        ] {
            assert!(
                key_mode_is_safe(owner, 0o100_000 | mode),
                "{owner} {mode:o}"
            );
        }
        for (owner, mode) in [
            (1000, 0o440),
            (1000, 0o640),
            (0, 0o460),
            (0, 0o450),
            (0, 0o444),
            (0, 0o644),
            (0, 0o441),
        ] {
            assert!(
                !key_mode_is_safe(owner, 0o100_000 | mode),
                "{owner} {mode:o}"
            );
        }
    }
}
