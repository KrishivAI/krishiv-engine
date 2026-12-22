// SPDX-License-Identifier: Apache-2.0
//! Key to file for the `file` and `kubernetes` secret providers (design §2): the key grammar and
//! the failures; `unix` walks from the directory to the file without leaving it, checks the mode
//! of the file it opened, and walks again when a kubelet `..data` swap removed the file meanwhile.
//! Off Unix every read is refused.

use std::path::Path;

/// The largest secret file, in bytes (design §2: key files and chains).
pub(crate) const MAX_SECRET_FILE_BYTES: usize = 64 * 1024;

/// How the provider's directory is laid out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Layout {
    /// An ordinary directory; the file may not be readable by group or others (`mode & 077`).
    File,
    /// A kubelet mount (`<key> -> ..data/<key>`); only others-access and group-write are refused
    /// (`mode & 027`), because `fsGroup` mounts are root:<gid> 0440.
    Kubernetes,
}

/// Why a key could not be read. The server log gets the detail; the caller maps these to
/// `KRISHIV_SECRET_NOT_FOUND` (`BadKey`, `NotFound`) or `KRISHIV_SECRET_UNAVAILABLE` (the rest).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PathFailure {
    /// The key is not in the grammar.
    BadKey,
    /// No such file.
    NotFound,
    /// The provider's directory is missing or, for `kubernetes`, has no `..data` link.
    Unavailable(String),
    /// A link leaves the directory or is absolute.
    Escapes,
    /// Not a regular file, or its mode is refused; the text names the fix.
    Mode(String),
    /// Longer than [`MAX_SECRET_FILE_BYTES`] or not UTF-8.
    Content(String),
}

/// `[A-Za-z0-9_.-]+`, not starting with `.` (so a key cannot reach `..data`).
pub(crate) fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && !key.starts_with('.')
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// The value of `key` under `root`, with one trailing line break removed. Links are followed only
/// while they are relative and stay inside `root`.
pub(crate) fn read_key(root: &Path, key: &str, layout: Layout) -> Result<String, PathFailure> {
    if !valid_key(key) {
        return Err(PathFailure::BadKey);
    }
    #[cfg(unix)]
    return unix::read(root, key, layout);
    // Without Unix modes and `openat` neither the mode nor the containment can be checked.
    #[cfg(not(unix))]
    return Err(PathFailure::Unavailable(format!(
        "{}: the {layout:?} secret provider needs a Unix system",
        root.display()
    )));
}

#[cfg(unix)]
mod unix;

#[cfg(all(test, unix))]
mod tests;
