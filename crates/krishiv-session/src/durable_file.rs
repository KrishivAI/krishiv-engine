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

/// How many taken temporary names [`write_beside`] passes over before it gives up.
const MAX_TAKEN_NAMES: u32 = 1024;

/// Writes `bytes` to a temporary file beside `path` (owner-only on Unix), syncs it, renames it over `path` and syncs
/// the directory.
///
/// # Errors
/// The I/O error. `path` then holds its old contents, or the new ones when only the directory sync failed.
pub(crate) fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = write_beside(path, bytes)?;
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    sync_dir(parent(path))
}

/// Creates `path` with `bytes`, as [`replace`] but never over anything already there: of two processes that create
/// one path, one wins. A crash leaves the whole file or none.
///
/// # Errors
/// `AlreadyExists` when something is at `path`, or the I/O error (the file can then exist, when only the directory
/// sync failed).
pub(crate) fn create_whole(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = write_beside(path, bytes)?;
    // A rename would replace the file of another process; a second link to the same file never does.
    let linked = std::fs::hard_link(&tmp, path);
    let _ = std::fs::remove_file(&tmp);
    linked?;
    sync_dir(parent(path))
}

/// Creates the directory `dir` and its missing parents, for the owner only on Unix, and syncs the directory each is in.
///
/// # Errors
/// The I/O error.
pub(crate) fn create_dir(dir: &Path) -> io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let above = parent(dir);
    create_dir(above)?;
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    match builder.create(dir) {
        // Another thread or process made it.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && dir.is_dir() => {}
        made => made?,
    }
    sync_dir(above)
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Writes `bytes` to a new temporary file beside `path`, owner-only on Unix, and syncs it.
fn write_beside(path: &Path, bytes: &[u8]) -> io::Result<PathBuf> {
    use std::io::Write as _;
    let dir = parent(path);
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    // A fresh name, created exclusively: a file or link planted at a fixed name is never followed or reused, and the
    // new file gets its mode.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    owner_only(&mut options);
    // A name that is taken (left by a crashed process with this id, or planted) is passed over, up to a limit.
    let mut tries = 0;
    let (tmp, mut file) = loop {
        let mut tmp_name: OsString = name.to_os_string();
        tmp_name.push(format!(
            ".tmp.{}.{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let tmp = dir.join(tmp_name);
        match options.open(&tmp) {
            Ok(file) => break (tmp, file),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && tries < MAX_TAKEN_NAMES => {
                tries += 1;
            }
            Err(e) => return Err(e),
        }
    };
    if let Err(e) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(tmp)
}

/// Creates `path` with `bytes`, owner-only on Unix, and syncs it and its directory. Never overwrites or follows
/// anything already at `path`.
///
/// # Errors
/// `AlreadyExists` when something is at `path`, or the I/O error (the file is removed, also when only the
/// directory sync failed: a retry then starts afresh).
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
    if let Err(e) = sync_dir(parent(path)) {
        let _ = std::fs::remove_file(path);
        return Err(e);
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_taken_temporary_name_is_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        // Whatever the counter is now, some of the next names are taken.
        let planted = |n: u32| {
            dir.path()
                .join(format!("state.tmp.{}.{n}", std::process::id()))
        };
        for n in 0..64 {
            std::fs::write(planted(n), b"planted").unwrap();
        }
        replace(&path, b"new").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        for n in 0..64 {
            assert_eq!(std::fs::read(planted(n)).unwrap(), b"planted");
        }
    }

    #[cfg(all(unix, feature = "oidc"))]
    #[test]
    fn a_created_file_is_removed_when_its_directory_cannot_be_synced() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let mode = |m| std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(m));
        // Write and search, no read: files can be made, but the directory cannot be opened to sync it.
        mode(0o300).unwrap();
        // Root reads any directory, so there is no failure to see.
        let unreadable = std::fs::File::open(dir.path()).is_err();
        let created = create(&dir.path().join("key"), b"secret");
        mode(0o700).unwrap();
        assert_eq!(created.is_err(), unreadable);
        assert_eq!(dir.path().join("key").exists(), !unreadable);
    }
}
