// SPDX-License-Identifier: Apache-2.0
//! Key to file for the `file` and `kubernetes` secret providers (design §2): the key grammar, the
//! containment check, the mode check, and the open of the *resolved* name with a bounded retry
//! when a kubelet `..data` swap removes the directory between the check and the open.

use std::io::Read as _;
use std::path::{Path, PathBuf};

/// The largest secret file, in bytes (design §2: key files and chains).
pub(crate) const MAX_SECRET_FILE_BYTES: usize = 64 * 1024;

/// Resolutions tried before a vanished file is reported missing (design §2).
const MAX_TRIES: usize = 3;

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
    /// The resolved file is outside the resolved directory.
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

/// The value of `key` under `root`, with one trailing line break removed.
pub(crate) fn read_key(root: &Path, key: &str, layout: Layout) -> Result<String, PathFailure> {
    if !valid_key(key) {
        return Err(PathFailure::BadKey);
    }
    let root = root
        .canonicalize()
        .map_err(|e| PathFailure::Unavailable(format!("{}: {}", root.display(), e.kind())))?;
    if layout == Layout::Kubernetes && std::fs::symlink_metadata(root.join("..data")).is_err() {
        return Err(PathFailure::Unavailable(format!(
            "{}: no `..data` link; `provider = kubernetes` is for a kubelet mount",
            root.display()
        )));
    }
    for _ in 0..MAX_TRIES {
        let Some(resolved) = resolve(&root, key)? else {
            return Err(PathFailure::NotFound);
        };
        match open_checked(&resolved, layout) {
            Err(Gone) => {}
            Ok(result) => return result,
        }
    }
    Err(PathFailure::NotFound)
}

/// The file vanished between the check and the open: resolve again.
struct Gone;

/// The resolved path of `key`, inside `root`; `None` when there is no such file.
fn resolve(root: &Path, key: &str) -> Result<Option<PathBuf>, PathFailure> {
    match root.join(key).canonicalize() {
        Ok(resolved) if resolved.starts_with(root) => Ok(Some(resolved)),
        Ok(_) => Err(PathFailure::Escapes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(PathFailure::Unavailable(format!("{}: {}", key, e.kind()))),
    }
}

/// Opens the resolved name (the file that was checked is the file that is read) and reads it.
fn open_checked(path: &Path, layout: Layout) -> Result<Result<String, PathFailure>, Gone> {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Gone),
        Err(e) => return Ok(Err(PathFailure::Unavailable(format!("{}", e.kind())))),
    };
    let meta = match file.metadata() {
        Ok(m) => m,
        Err(e) => return Ok(Err(PathFailure::Unavailable(format!("{}", e.kind())))),
    };
    if let Err(f) = check_mode(&meta, layout) {
        return Ok(Err(f));
    }
    let mut bytes = Vec::new();
    if let Err(e) = file
        .take(MAX_SECRET_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
    {
        return Ok(Err(PathFailure::Unavailable(format!("{}", e.kind()))));
    }
    if bytes.len() > MAX_SECRET_FILE_BYTES {
        return Ok(Err(PathFailure::Content(format!(
            "longer than {MAX_SECRET_FILE_BYTES} bytes"
        ))));
    }
    let Ok(mut text) = String::from_utf8(bytes) else {
        return Ok(Err(PathFailure::Content("not UTF-8".to_owned())));
    };
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    Ok(Ok(text))
}

#[cfg(unix)]
fn check_mode(meta: &std::fs::Metadata, layout: Layout) -> Result<(), PathFailure> {
    use std::os::unix::fs::PermissionsExt;
    if !meta.is_file() {
        return Err(PathFailure::Mode("not a regular file".to_owned()));
    }
    let mode = meta.permissions().mode();
    match layout {
        Layout::File if mode & 0o077 != 0 => Err(PathFailure::Mode(
            "readable by group or others; make it mode 0600 or 0400".to_owned(),
        )),
        Layout::Kubernetes if mode & 0o027 != 0 => Err(PathFailure::Mode(
            "readable by others or writable by the group; set `defaultMode: 0440` on the volume"
                .to_owned(),
        )),
        _ => Ok(()),
    }
}

#[cfg(not(unix))]
fn check_mode(meta: &std::fs::Metadata, _layout: Layout) -> Result<(), PathFailure> {
    if meta.is_file() {
        Ok(())
    } else {
        Err(PathFailure::Mode("not a regular file".to_owned()))
    }
}

#[cfg(test)]
mod tests;
