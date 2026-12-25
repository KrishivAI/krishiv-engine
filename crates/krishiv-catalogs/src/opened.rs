// SPDX-License-Identifier: Apache-2.0
//! The local files and directories a no-server catalog (the SQL catalog's metadata files, a file-system catalog's
//! warehouse) opens are checked against the location policy as what was opened, not as the path it was opened by
//! (#1324): a link swapped between a check of the path and the open could otherwise land outside the allowed
//! folders.

use std::fs::File;
use std::path::{Path, PathBuf};

use krishiv_common::error::{KrishivCatalogFailure, KrishivError};

use crate::location::{LocationPolicy, check_location};

/// Passes the file or directory that `file` is, not the path it was opened by, through `policy`: its real path as
/// the system gives it for the open descriptor ([`real_path`]). No path is looked up again.
/// `what` names the entry in a failure ("metadata file", "warehouse directory").
///
/// # Errors
/// `KRISHIV_CATALOG_LOCATION_REFUSED` from the policy; `KRISHIV_CATALOG_FAILURE` when the open entry cannot be
/// identified, always so on a Unix other than Linux and Apple's.
pub(crate) fn check_opened(
    catalog: &str,
    file: &File,
    relation: &str,
    policy: &dyn LocationPolicy,
    what: &str,
) -> Result<(), KrishivError> {
    #[cfg(unix)]
    {
        let real = real_path(file).map_err(|e| {
            failure(
                catalog,
                relation,
                format!("its {what} cannot be identified ({})", e.kind()),
            )
        })?;
        check_location(
            catalog,
            relation,
            &format!("file://{}", real.display()),
            policy,
        )
    }
    #[cfg(not(unix))]
    {
        let _ = (catalog, file, relation, policy, what);
        Ok(())
    }
}

/// The real path of what `file` is, from its descriptor: `/proc/self/fd` on Linux, `F_GETPATH` on Apple's systems.
#[cfg(unix)]
fn real_path(file: &File) -> std::io::Result<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
    }
    #[cfg(target_vendor = "apple")]
    {
        use std::os::unix::ffi::OsStringExt;
        let path = rustix::fs::getpath(file)?;
        Ok(PathBuf::from(std::ffi::OsString::from_vec(
            path.into_bytes(),
        )))
    }
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    {
        let _ = file;
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

/// The names of the entries of the open directory `dir` (`at` its path, for the systems that list by path only), with
/// whether each is a directory, links followed. Names that are not UTF-8 are left out.
///
/// # Errors
/// The listing's.
pub(crate) fn list(dir: &File, at: &Path) -> std::io::Result<Vec<(String, bool)>> {
    let mut out = Vec::new();
    #[cfg(unix)]
    {
        let _ = at;
        for entry in rustix::fs::Dir::read_from(dir)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            if name != "." && name != ".." {
                let is_dir = kind(dir, name) == Some(rustix::fs::FileType::Directory);
                out.push((name.to_owned(), is_dir));
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        for entry in std::fs::read_dir(at)? {
            let Ok(name) = entry?.file_name().into_string() else {
                continue;
            };
            let is_dir = std::fs::metadata(at.join(&name)).is_ok_and(|m| m.is_dir());
            out.push((name, is_dir));
        }
    }
    Ok(out)
}

/// Whether `name` in the open directory `dir` (`at` its path) is a regular file, links followed.
pub(crate) fn has_file(dir: &File, at: &Path, name: &str) -> bool {
    #[cfg(unix)]
    {
        let _ = at;
        kind(dir, name) == Some(rustix::fs::FileType::RegularFile)
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        at.join(name).is_file()
    }
}

/// The type of the entry `name` of the open directory `dir`, links followed; `None` when it cannot be read.
#[cfg(unix)]
fn kind(dir: &File, name: &str) -> Option<rustix::fs::FileType> {
    let stat = rustix::fs::statat(dir, name, rustix::fs::AtFlags::empty()).ok()?;
    Some(rustix::fs::FileType::from_raw_mode(stat.st_mode))
}

/// A path that names what `file` is (a directory opened earlier): on Linux `/proc/self/fd/<fd>`, so the entries
/// opened below it are found inside the open directory whatever its path names by now; elsewhere `path` itself.
pub(crate) fn anchored(file: &File, path: &Path) -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let _ = path;
        PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        path.to_path_buf()
    }
}

/// Opens `path` to read without blocking: a FIFO put where a file or folder is expected would otherwise hold
/// the open until a writer came. The caller checks the type of what it opened.
///
/// # Errors
/// The open's.
pub(crate) fn open_nonblocking(path: &Path) -> std::io::Result<File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    options.open(path)
}

/// `KRISHIV_CATALOG_FAILURE` of `catalog` for `relation`.
pub(crate) fn failure(catalog: &str, relation: &str, reason: String) -> KrishivError {
    KrishivCatalogFailure {
        catalog: format!("`{}`", catalog.replace('`', "``")),
        relation_name: relation.to_owned(),
        reason,
    }
    .into()
}
