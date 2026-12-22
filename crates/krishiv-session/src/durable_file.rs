// SPDX-License-Identifier: Apache-2.0
//! Small state files a server rewrites whole: the exclusive lock beside one, and its atomic replacement.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};

/// Takes the exclusive lock on `<path>.lock`, held until the returned file is dropped. A second opener (another
/// process) would keep a copy of its own and lose writes.
///
/// # Errors
/// `WouldBlock` when another opener holds the lock, or the I/O error.
pub(crate) fn lock_beside(path: &Path) -> io::Result<std::fs::File> {
    let mut name = path.as_os_str().to_os_string();
    name.push(".lock");
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    owner_only(&mut options);
    let lock = options.open(PathBuf::from(name))?;
    lock.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
        std::fs::TryLockError::Error(e) => e,
    })?;
    Ok(lock)
}

/// Writes `bytes` to a temporary file beside `path` (owner-only on Unix), syncs it, renames it over `path` and syncs
/// the directory.
///
/// # Errors
/// The I/O error. `path` then holds its old contents, or the new ones when only the directory sync failed.
pub(crate) fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write as _;
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    // A fresh name, created exclusively: a file or link planted at a fixed name is never followed or reused, and the
    // new file gets its mode.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut tmp_name: OsString = name.to_os_string();
    tmp_name.push(format!(
        ".tmp.{}.{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let tmp = dir.join(tmp_name);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    owner_only(&mut options);
    let mut file = options.open(&tmp)?;
    let written = file
        .write_all(bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| {
            drop(file);
            std::fs::rename(&tmp, path)
        });
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    sync_dir(dir)
}

/// Creates `path` with `bytes`, owner-only on Unix, and syncs it and its directory. Never overwrites or follows
/// anything already at `path`.
///
/// # Errors
/// `AlreadyExists` when something is at `path`, or the I/O error (the partial file is removed).
#[cfg(feature = "oidc")]
pub(crate) fn create(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write as _;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    owner_only(&mut options);
    let mut file = options.open(path)?;
    if let Err(e) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(e);
    }
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    sync_dir(dir)
}

#[cfg(unix)]
fn owner_only(options: &mut std::fs::OpenOptions) {
    use std::os::unix::fs::OpenOptionsExt as _;
    options.mode(0o600);
}

#[cfg(not(unix))]
fn owner_only(_options: &mut std::fs::OpenOptions) {}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir).and_then(|d| d.sync_all())
}

/// Other platforms cannot open a directory to sync it.
#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}
