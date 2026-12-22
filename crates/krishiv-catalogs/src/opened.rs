// SPDX-License-Identifier: Apache-2.0
//! The local files and directories a no-server catalog (the SQL catalog's metadata files, a file-system catalog's
//! warehouse) opens are checked against the location policy as what was opened, not as the path it was opened by
//! (#1324): a link swapped between a check of the path and the open could otherwise land outside the allowed
//! folders.

use std::fs::File;
use std::path::{Path, PathBuf};

use krishiv_common::error::{KrishivCatalogFailure, KrishivError};

use crate::location::{LocationPolicy, check_location};

/// Passes the file or directory that `file` is, not the path it was opened by, through `policy`: on Linux its real
/// path from `/proc/self/fd`; elsewhere the entry the path names now must be the open one (same device and inode).
/// `what` names the entry in a failure ("metadata file", "warehouse directory").
///
/// # Errors
/// `KRISHIV_CATALOG_LOCATION_REFUSED` from the policy; `KRISHIV_CATALOG_FAILURE` when the open entry cannot be
/// identified or the path names another entry by now.
pub(crate) fn check_opened(
    catalog: &str,
    file: &File,
    path: &Path,
    relation: &str,
    policy: &dyn LocationPolicy,
    what: &str,
) -> Result<(), KrishivError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let real = std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()));
        let uri = real.map(|p| format!("file://{}", p.display()));
        let uri = uri.map_err(|e| {
            failure(
                catalog,
                relation,
                format!("its {what} cannot be identified ({})", e.kind()),
            )
        })?;
        let _ = path;
        check_location(catalog, relation, &uri, policy)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        use std::os::unix::fs::MetadataExt;
        check_location(
            catalog,
            relation,
            &format!("file://{}", path.display()),
            policy,
        )?;
        let same = match (file.metadata(), std::fs::metadata(path)) {
            (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
            _ => false,
        };
        if same {
            Ok(())
        } else {
            Err(failure(
                catalog,
                relation,
                format!("its {what} changed while it was opened"),
            ))
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (catalog, file, path, relation, policy, what);
        Ok(())
    }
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
