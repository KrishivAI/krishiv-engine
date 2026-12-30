// SPDX-License-Identifier: Apache-2.0
//! The commit of an Iceberg file-system catalog: a staged metadata file becomes `v<N+1>.metadata.json`.
//!
//! * The commit point is one `link(2)` of the staged file to the new version's name. It creates the name or fails
//!   because the name exists, so of two writers on one base exactly one wins. There is no fallback to a rename:
//!   `rename(2)` replaces an existing file, which would lose the other writer's commit. A file system without hard
//!   links is refused.
//! * The version hint is written after the commit point and only as a help: a reader follows a later version than
//!   the hint names, so a failure to write it is logged and the commit stands.
//! * Limit: Java's `HadoopTableOperations` commits by a rename, and on a local file system a rename may replace an
//!   existing file. Writers of this build are safe among themselves; a concurrent Spark writer on the same local
//!   warehouse can overwrite a version this build just made.

use std::io::{ErrorKind, Write as _};
use std::path::Path;

use krishiv_common::error::KrishivError;

use super::{Dir, HINT, HadoopWarehouse, is_entry_name, version_of};
use crate::opened::{check_opened, open_nonblocking};

/// How a [`HadoopWarehouse::commit`] ended.
#[derive(Debug)]
pub(crate) enum HadoopCommit {
    /// The staged file is the table's new current version.
    Committed,
    /// The table is no longer at the base version; nothing changed.
    Conflict,
    /// Nothing changed, for the reason given.
    Failed(String),
    /// The new version may or may not exist.
    Unknown(String),
}

/// Whether the two paths name one file (same device and inode).
#[cfg(unix)]
fn same_file(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::symlink_metadata(a), std::fs::symlink_metadata(b)) {
        (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
        _ => false,
    }
}

/// Not known on this platform.
#[cfg(not(unix))]
fn same_file(_: &Path, _: &Path) -> bool {
    false
}

/// What a failed link of `staged` to `target` means.
fn link_failure(e: &std::io::Error, staged: &Path, target: &Path) -> HadoopCommit {
    // A network file system can apply a link, lose the answer, and report "exists" for its own retry.
    if same_file(staged, target) {
        return HadoopCommit::Committed;
    }
    match e.kind() {
        ErrorKind::AlreadyExists => HadoopCommit::Conflict,
        ErrorKind::Unsupported | ErrorKind::PermissionDenied | ErrorKind::CrossesDevices => {
            HadoopCommit::Failed(format!(
                "its new metadata version could not be linked ({e}); a commit needs a file system with hard links"
            ))
        }
        ErrorKind::NotFound | ErrorKind::StorageFull | ErrorKind::ReadOnlyFilesystem => {
            HadoopCommit::Failed(format!(
                "its new metadata version could not be linked ({e})"
            ))
        }
        _ => HadoopCommit::Unknown(format!("the link of its new metadata version failed ({e})")),
    }
}

impl HadoopWarehouse {
    /// Makes the file `staged` of the table's `metadata/` directory its next version, when the current version is
    /// still the file `base` (both are file names). The staged name is gone after a commit; it is left alone
    /// otherwise.
    ///
    /// # Errors
    /// Those of [`Self::current`], from before anything changed.
    pub(crate) fn commit(
        &self,
        namespace: &[String],
        name: &str,
        base: &str,
        staged: &str,
    ) -> Result<HadoopCommit, KrishivError> {
        let relation = self.relation(namespace, Some(name));
        if !is_entry_name(name) || !is_entry_name(staged) {
            return Ok(HadoopCommit::Failed(
                "the table or its staged metadata file has no usable file name".to_owned(),
            ));
        }
        let Some((dir, _)) = self.metadata_dir(namespace, name, &relation)? else {
            return Ok(HadoopCommit::Failed("the table is gone".to_owned()));
        };
        self.commit_in(&dir, &relation, base, staged)
    }

    /// [`Self::commit`] for the table whose directory is the warehouse root itself (a table opened by its path).
    /// `relation` is how errors name the table.
    ///
    /// # Errors
    /// Those of [`Self::current_at_root`], from before anything changed.
    pub(crate) fn commit_at_root(
        &self,
        relation: &str,
        base: &str,
        staged: &str,
    ) -> Result<HadoopCommit, KrishivError> {
        if !is_entry_name(staged) {
            return Ok(HadoopCommit::Failed(
                "its staged metadata file has no usable file name".to_owned(),
            ));
        }
        let gone = || Ok(HadoopCommit::Failed("the table is gone".to_owned()));
        let root = self.local()?;
        let Some(table) = self.open_dir(root, relation)? else {
            return gone();
        };
        let Some(dir) = self.open_dir(&table.at.join("metadata"), relation)? else {
            return gone();
        };
        self.commit_in(&dir, relation, base, staged)
    }

    /// The commit in the open metadata directory `dir`.
    fn commit_in(
        &self,
        dir: &Dir,
        relation: &str,
        base: &str,
        staged: &str,
    ) -> Result<HadoopCommit, KrishivError> {
        let Some(expected) = version_of(base) else {
            return Ok(HadoopCommit::Failed(format!(
                "its metadata file `{base}` is not a version of a file-system catalog"
            )));
        };
        let current = self.version(dir, relation)?;
        if current != Some(expected) || Self::version_file(dir, expected).as_deref() != Some(base) {
            return Ok(HadoopCommit::Conflict);
        }
        let Some(next) = expected.checked_add(1) else {
            return Ok(HadoopCommit::Failed(
                "its version number is the last there is".to_owned(),
            ));
        };
        let from = dir.at.join(staged);
        // The link below would name whatever entry this is, so a symbolic link must not pass.
        if !std::fs::symlink_metadata(&from).is_ok_and(|m| m.is_file()) {
            return Ok(HadoopCommit::Failed(format!(
                "its staged metadata file `{staged}` is not a regular file of the table's `metadata` directory"
            )));
        }
        let file = match open_nonblocking(&from) {
            Ok(f) => f,
            Err(e) => {
                return Ok(HadoopCommit::Failed(format!(
                    "its staged metadata file cannot be opened ({e})"
                )));
            }
        };
        check_opened(
            &self.catalog,
            &file,
            relation,
            &*self.policy,
            "staged metadata file",
        )?;
        // The content must be on disk before a name makes it the table.
        if let Err(e) = file.sync_all() {
            return Ok(HadoopCommit::Failed(format!(
                "its staged metadata file cannot be written to disk ({e})"
            )));
        }
        let target = dir.at.join(format!("v{next}.metadata.json"));
        if let Err(e) = std::fs::hard_link(&from, &target) {
            match link_failure(&e, &from, &target) {
                HadoopCommit::Committed => {}
                other => return Ok(other),
            }
        }
        self.after_commit(dir, relation, next, staged);
        Ok(HadoopCommit::Committed)
    }

    /// The steps after the commit point. None of them can undo it, so a failure is only logged.
    fn after_commit(&self, dir: &Dir, relation: &str, version: u64, staged: &str) {
        let warn = |what: &str, e: &std::io::Error| {
            tracing::warn!(relation, version, error = %e, "the commit stands, but {what}");
        };
        if let Err(e) = dir.file.sync_all() {
            warn("its directory was not flushed to disk", &e);
        }
        // Two writers finishing out of order must not move the hint back: one at a time reads and
        // writes it. Where a directory cannot be locked, the check alone narrows that window.
        let _turn = std::fs::File::open(&dir.at).and_then(|d| d.lock().map(|()| d));
        let behind = self
            .hint(dir, relation)
            .is_ok_and(|h| h.is_none_or(|h| h < version));
        if behind {
            let temporary = dir.at.join(format!("{staged}.{HINT}"));
            let written = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)
                .and_then(|mut f| f.write_all(version.to_string().as_bytes()))
                .and_then(|()| std::fs::rename(&temporary, dir.at.join(HINT)));
            if let Err(e) = written {
                let _ = std::fs::remove_file(&temporary);
                warn("its version hint was not written", &e);
            }
        }
        if let Err(e) = std::fs::remove_file(dir.at.join(staged)) {
            warn("its staged metadata file was not removed", &e);
        }
    }
}
