// SPDX-License-Identifier: Apache-2.0
//! Replacing a file of a durable [`BeneathStore`](super::BeneathStore) only while it is still the
//! one that was read (`PutMode::Update`).
//!
//! The file system has no such call, so a lock makes it one step: every publish that can replace a
//! name, and every delete, holds an exclusive `flock` on the directory the name stands in. The lock
//! ends with its descriptor, so also with a process that is killed. It holds between the processes
//! of one machine; those of other machines that share the directory are not kept out.
//!
//! The e-tag is made of inode, time of change (microseconds) and size, and an inode number comes back
//! after a delete. So a file that replaces another gets a time of change at least a microsecond
//! later than the other's, also when the clock went back: the e-tags of one name never repeat while
//! the name exists.
//!
//! Stores that are not durable take no lock, so they offer no conditional overwrite, and a name that
//! one of them writes must not be updated by a durable one.

use std::fs::File;
use std::os::fd::OwnedFd;

use object_store::path::Path;
use object_store::{Result as StoreResult, UpdateVersion};
use rustix::fs::{
    AtFlags, FileType, FlockOperation, Mode, Stat, Timespec, Timestamps, flock, fstat, futimens,
    openat, statat,
};
use rustix::io::Errno;

use super::{LIST_FLAGS, STORE, errno, io_err, meta_of, modified};

/// How a staging file gets its final name.
#[derive(Debug, Clone, Copy)]
pub(super) enum Publish<'a> {
    /// The name must be free.
    Create,
    /// Whatever stands there is replaced.
    Replace,
    /// The file there must be the one of this version.
    Update(&'a UpdateVersion),
}

/// The lock on a directory; dropped, it is free.
#[derive(Debug)]
pub(super) struct DirLock {
    _dir: OwnedFd,
}

/// Waits for the lock on `dir`. `None` where the file system has no such lock; it then has none for
/// anyone, and [`check`] refuses every update.
pub(super) fn lock(dir: &OwnedFd) -> Result<Option<DirLock>, Errno> {
    // A descriptor of its own: a lock belongs to one opening, and an `O_PATH` one takes none.
    let dir = openat(dir, ".", LIST_FLAGS, Mode::empty())?;
    loop {
        match flock(&dir, FlockOperation::LockExclusive) {
            Ok(()) => return Ok(Some(DirLock { _dir: dir })),
            Err(Errno::INTR) => {}
            Err(Errno::BADF | Errno::INVAL | Errno::OPNOTSUPP | Errno::NOSYS) => return Ok(None),
            Err(e) => return Err(e),
        }
    }
}

/// The file at `name` in `dir`, a link as itself.
pub(super) fn found(dir: &OwnedFd, name: &str) -> Result<Option<Stat>, Errno> {
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => Ok(Some(st)),
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Fails unless `found`, read under the lock (`locked`), is the file that `read` names.
pub(super) fn check(
    location: &Path,
    found: Option<&Stat>,
    read: &UpdateVersion,
    locked: bool,
) -> StoreResult<()> {
    if !locked {
        return Err(object_store::Error::NotImplemented {
            operation: "a conditional overwrite on a file system without directory locks"
                .to_owned(),
            implementer: STORE.to_owned(),
        });
    }
    let Some(expected) = &read.e_tag else {
        return Err(io_err(std::io::Error::other(
            "a conditional overwrite needs the e-tag of the file that was read",
        )));
    };
    let there = found
        .filter(|st| FileType::from_raw_mode(st.st_mode) == FileType::RegularFile)
        .and_then(|st| meta_of(location.clone(), st).e_tag);
    // No file here has a version, so one that is asked for is another store's.
    if there.as_ref() == Some(expected) && read.version.is_none() {
        return Ok(());
    }
    Err(object_store::Error::Precondition {
        path: location.to_string(),
        source: format!(
            "the file is {}, not {expected}",
            there.as_deref().unwrap_or("missing")
        )
        .into(),
    })
}

/// Makes the time of change of `file` at least a microsecond later than that of `old`, which it
/// replaces. Returns whether it changed anything.
pub(super) fn make_newer(file: &File, old: &Stat, location: &Path) -> StoreResult<bool> {
    let micros = |st: &Stat| modified(st).timestamp_micros();
    let is_newer = || Ok(micros(&fstat(file)?) > micros(old));
    let failed = |e: Errno| errno(location, e);
    if is_newer().map_err(failed)? {
        return Ok(false);
    }
    // Some file systems keep whole seconds, or every other one.
    for step in [1, 1_000_000, 2_000_000] {
        let at = micros(old).saturating_add(step);
        let time = Timespec {
            tv_sec: at.div_euclid(1_000_000),
            tv_nsec: at.rem_euclid(1_000_000) * 1_000,
        };
        futimens(
            file,
            &Timestamps {
                last_access: time,
                last_modification: time,
            },
        )
        .map_err(failed)?;
        if is_newer().map_err(failed)? {
            return Ok(true);
        }
    }
    Err(io_err(std::io::Error::other(
        "the file system does not keep the time of change of a file",
    )))
}

#[cfg(test)]
mod tests;
