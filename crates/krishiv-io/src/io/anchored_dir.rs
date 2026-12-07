// SPDX-License-Identifier: Apache-2.0
//! [`AnchoredDir`]: a local directory opened once, without following a link, and then named through
//! its descriptor (Linux, `/proc/self/fd/<n>`), for code that takes a directory as a path and creates
//! and opens files below it by name (the spill files of a checkpoint). A link swapped into the checked
//! path after the open leads nowhere: the descriptor names the directory that was opened.
//!
//! Needs `/proc` mounted: without it the files cannot be made by the descriptor's path.
//!
//! The caller keeps the value alive for as long as anything uses [`AnchoredDir::path`]: a closed
//! descriptor number may be reused.

use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};

use rustix::fs::{CWD, Mode, OFlags, mkdirat, openat};
use rustix::io::Errno;

use super::beneath::AnchorError;

const DIR: OFlags = OFlags::PATH
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// A directory held open by descriptor. See the module docs.
#[derive(Debug)]
pub struct AnchoredDir {
    fd: OwnedFd,
}

impl AnchoredDir {
    /// Opens `dir` (absolute, links already resolved) one component at a time from `/` with
    /// `O_NOFOLLOW`, creating the missing components (mode 0700) the same way.
    ///
    /// # Errors
    /// [`AnchorError::Swapped`] when a component is a link or not a directory (it changed since the
    /// path was checked); [`AnchorError::Io`] otherwise.
    pub fn open(dir: &Path) -> Result<Self, AnchorError> {
        let swapped = || AnchorError::Swapped(dir.display().to_string());
        if !dir.is_absolute() {
            return Err(AnchorError::Io(std::io::Error::other(
                "the directory is not absolute and normalized",
            )));
        }
        let mut fd = openat(CWD, "/", DIR, Mode::empty()).map_err(|e| AnchorError::Io(e.into()))?;
        for c in dir.components() {
            let name = match c {
                Component::RootDir => continue,
                Component::Normal(n) => n,
                _ => {
                    return Err(AnchorError::Io(std::io::Error::other(
                        "the directory is not absolute and normalized",
                    )));
                }
            };
            fd = match openat(&fd, name, DIR, Mode::empty()) {
                Ok(next) => next,
                Err(Errno::NOENT) => {
                    match mkdirat(&fd, name, Mode::from_raw_mode(0o700)) {
                        Ok(()) | Err(Errno::EXIST) => {}
                        Err(e) => return Err(AnchorError::Io(e.into())),
                    }
                    openat(&fd, name, DIR, Mode::empty()).map_err(|e| match e {
                        Errno::LOOP | Errno::NOTDIR => swapped(),
                        e => AnchorError::Io(e.into()),
                    })?
                }
                Err(Errno::LOOP | Errno::NOTDIR | Errno::MLINK) => return Err(swapped()),
                Err(e) => return Err(AnchorError::Io(e.into())),
            };
        }
        Ok(Self { fd })
    }

    /// The directory as a path that follows this descriptor, valid while `self` lives.
    #[must_use]
    pub fn path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.fd.as_raw_fd()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_made_through_the_path_lands_in_the_opened_directory_after_a_swap() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let (real, elsewhere) = (root.join("real"), root.join("elsewhere"));
        std::fs::create_dir(&real).unwrap();
        std::fs::create_dir(&elsewhere).unwrap();
        let anchored = AnchoredDir::open(&real.join("made/deeper")).unwrap();
        // `real` is moved away and a link to another directory put in its place.
        std::fs::rename(&real, root.join("moved")).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &real).unwrap();
        std::fs::write(anchored.path().join("f"), b"x").unwrap();
        assert!(root.join("moved/made/deeper/f").exists());
        assert_eq!(std::fs::read_dir(&elsewhere).unwrap().count(), 0);
    }

    #[test]
    fn a_link_on_the_path_is_swapped() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::create_dir(root.join("t")).unwrap();
        std::os::unix::fs::symlink(root.join("t"), root.join("l")).unwrap();
        assert!(matches!(
            AnchoredDir::open(&root.join("l/x")),
            Err(AnchorError::Swapped(_))
        ));
    }
}
