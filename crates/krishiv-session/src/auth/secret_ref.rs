// SPDX-License-Identifier: Apache-2.0
//! Secret references of the server's settings (`krishiv_common::secret_ref`), and the reader of
//! the public files (certificates) next to them.

#[cfg(feature = "tls")]
use krishiv_common::error::KrishivError;
#[cfg(feature = "tls")]
use krishiv_common::secret::SecretString;
pub use krishiv_common::secret_ref::SecretRef;
pub(crate) use krishiv_common::secret_ref::invalid;
#[cfg(feature = "tls")]
pub(crate) use krishiv_common::secret_ref::read_private_file;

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

/// The contents of the TLS private key file `path`, at most `most` bytes: as [`read_private_file`],
/// and a file of root that its group may read is accepted too. That is how Kubernetes mounts a
/// Secret for a pod that does not run as root, and it renews such a file in place.
#[cfg(feature = "tls")]
pub(crate) fn read_key_file(
    key: &str,
    path: &std::path::Path,
    most: usize,
) -> Result<SecretString, KrishivError> {
    krishiv_common::secret_ref::read_checked_file(key, path, most, check_key)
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

/// Without Unix file modes there is nothing to check.
#[cfg(all(not(unix), feature = "tls"))]
#[expect(clippy::unnecessary_wraps, reason = "the signature of the Unix check")]
fn check_key(_key: &str, _shown: &str, _meta: &std::fs::Metadata) -> Result<(), KrishivError> {
    Ok(())
}

/// Whether a TLS key file of `owner` with `mode` is private enough: nothing for group and others,
/// or, when root owns it, at most read for the group. Only root can put a user in root's group or
/// change such a file, so the group is one the machine's administrator chose.
#[cfg(all(unix, feature = "tls"))]
fn key_mode_is_safe(owner: u32, mode: u32) -> bool {
    mode & 0o077 == 0 || (owner == 0 && mode & 0o037 == 0)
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
