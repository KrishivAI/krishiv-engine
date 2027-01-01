// SPDX-License-Identifier: Apache-2.0
//! Writes of a [`BeneathStore`] that outlive a power failure, and the directory syncs they need.
//!
//! A synced file can still be lost: its *name* stands in its directory, and the directory's own name
//! in the one above. So a durable create syncs the file, gives it its name, and then syncs its
//! directory and every directory above it, up to and including the anchor (the name of the first
//! directory a write made stands there). [`BeneathStore::sync_above`] does the directories above the
//! anchor, for names that an earlier process made and did not sync.
//!
//! **What may be skipped.** A directory above the file's own is left out only when this store has
//! synced it since the name below it was made: it remembers which directory (device, inode, time of
//! birth) it found under each name when it synced the parent. That the name exists proves nothing.
//! Where a directory's time of birth is unknown, nothing is skipped. Not seen: another process that
//! moves a directory away and back.
//!
//! **A failed sync is final.** The kernel reports a write-back error once and may then call the same
//! pages clean, so a second sync that succeeds proves nothing. After one failure every later durable
//! write and directory sync of the store fails with [`SyncFailed`]; a new store has to sync what it
//! finds. A create that finds the name taken syncs the directories before it answers "already
//! exists", so that answer never stands for a name that a power failure may take back.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::{Mutex, OnceLock, PoisonError};

use object_store::Result as StoreResult;
use object_store::path::Path;
use rustix::fs::{Access, AtFlags, FileType, Mode, OFlags, accessat, fstat, openat};
use rustix::io::Errno;

use super::{BeneathStore, DIR_FLAGS, LIST_FLAGS, STORE, blocking, errno};

/// The source of an error after a failed sync: what was written before may be lost in a power
/// failure, and this store makes nothing durable any more. See the module docs.
#[derive(Debug, Clone)]
pub struct SyncFailed(String);

impl fmt::Display for SyncFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "a sync to disk failed, so nothing more is written here: {}",
            self.0
        )
    }
}

impl std::error::Error for SyncFailed {}

impl BeneathStore {
    /// Whether `e`, an error of such a store, comes back however often the call is repeated: a sync
    /// failed before ([`SyncFailed`]), or the store may not go there (`PermissionDenied`: a symbolic
    /// link on the path, or the rights of the files).
    #[must_use]
    pub fn is_final_error(e: &object_store::Error) -> bool {
        let mut next: Option<&(dyn std::error::Error + 'static)> = Some(e);
        while let Some(e) = next {
            if e.is::<SyncFailed>()
                || matches!(
                    e.downcast_ref(),
                    Some(object_store::Error::PermissionDenied { .. })
                )
            {
                return true;
            }
            next = e.source();
        }
        false
    }
}

impl From<SyncFailed> for object_store::Error {
    fn from(e: SyncFailed) -> Self {
        Self::Generic {
            store: STORE,
            source: Box::new(e),
        }
    }
}

/// One directory, told apart from a later one of the same name and inode number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Identity {
    device: (u32, u32),
    inode: u64,
    born: (i64, u32),
}

/// `None` where the file system or the kernel does not say when it was made.
#[cfg(target_os = "linux")]
fn identity(dir: &OwnedFd) -> Option<Identity> {
    use rustix::fs::{StatxFlags, statx};
    let wanted = StatxFlags::BTIME.union(StatxFlags::INO);
    let st = statx(dir, "", AtFlags::EMPTY_PATH, wanted).ok()?;
    (st.stx_mask & wanted.bits() == wanted.bits()).then_some(Identity {
        device: (st.stx_dev_major, st.stx_dev_minor),
        inode: st.stx_ino,
        born: (st.stx_btime.tv_sec, st.stx_btime.tv_nsec),
    })
}

#[cfg(not(target_os = "linux"))]
fn identity(_dir: &OwnedFd) -> Option<Identity> {
    None
}

/// A directory and the one that holds its name.
type Name = (Identity, Identity);

/// Sees each file and directory open for its sync, before the sync; an error stands for a sync that failed.
#[cfg(feature = "test-sync")]
type SyncHook = Box<dyn Fn(&File) -> std::io::Result<()> + Send + Sync>;

/// The hook of the tests of other crates, if there is one.
#[cfg(feature = "test-sync")]
#[derive(Default)]
struct Hook(OnceLock<SyncHook>);

#[cfg(feature = "test-sync")]
impl fmt::Debug for Hook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hook({})", self.0.get().is_some())
    }
}

/// What a store has synced, shared by its clones.
#[derive(Debug, Default)]
pub(super) struct Syncs {
    /// By path below the anchor: the directory found there when its parent was last synced.
    known: Mutex<HashMap<Vec<String>, Name>>,
    failed: OnceLock<SyncFailed>,
    #[cfg(feature = "test-sync")]
    hook: Hook,
    #[cfg(test)]
    pub(super) probe: Mutex<Probe>,
}

/// What the tests see and break.
#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct Probe {
    /// The inode of each synced file and directory, in order.
    pub(super) synced: Vec<u64>,
    /// The inode whose next sync fails.
    pub(super) fail: Option<u64>,
}

impl Syncs {
    /// Fails once a sync has failed.
    pub(super) fn usable(&self) -> StoreResult<()> {
        match self.failed.get() {
            Some(e) => Err(e.clone().into()),
            None => Ok(()),
        }
    }

    /// Syncs `file`, or remembers for good that it failed, unless `ignored` accepts the failure.
    /// `what` names the write in the error.
    fn sync(
        &self,
        file: &File,
        what: &Path,
        ignored: impl FnOnce(&std::io::Error) -> bool,
    ) -> StoreResult<()> {
        self.usable()?;
        let e = match self.hooked(file).and_then(|()| self.sync_once(file)) {
            Ok(()) => return Ok(()),
            Err(e) if ignored(&e) => return Ok(()),
            Err(e) => e,
        };
        let failed = SyncFailed(format!("{what}: {e}"));
        let _ = self.failed.set(failed.clone());
        Err(failed.into())
    }

    #[cfg(feature = "test-sync")]
    fn hooked(&self, file: &File) -> std::io::Result<()> {
        self.hook.0.get().map_or(Ok(()), |hook| hook(file))
    }

    #[cfg(not(feature = "test-sync"))]
    #[expect(
        clippy::unused_self,
        clippy::unnecessary_wraps,
        reason = "the form with `test-sync` calls a hook"
    )]
    fn hooked(&self, _file: &File) -> std::io::Result<()> {
        Ok(())
    }

    #[cfg(not(test))]
    #[expect(
        clippy::unused_self,
        reason = "the tests' form records and breaks syncs"
    )]
    fn sync_once(&self, file: &File) -> std::io::Result<()> {
        file.sync_all()
    }

    #[cfg(test)]
    fn sync_once(&self, file: &File) -> std::io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let inode = file.metadata()?.ino();
        let mut probe = self.probe.lock().unwrap_or_else(PoisonError::into_inner);
        if probe.fail == Some(inode) {
            probe.fail = None;
            return Err(std::io::Error::other("injected"));
        }
        probe.synced.push(inode);
        drop(probe);
        file.sync_all()
    }

    fn known(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<String>, Name>> {
        // Every update is one insert, so a panic elsewhere leaves nothing half done.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether this user may make names in `dir`.
fn writable(dir: impl AsFd) -> Result<bool, Errno> {
    match accessat(dir, ".", Access::WRITE_OK, AtFlags::EACCESS) {
        Ok(()) => Ok(true),
        Err(Errno::ACCESS | Errno::PERM | Errno::ROFS) => Ok(false),
        Err(e) => Err(e),
    }
}

/// `dir` opened for a sync. `None` when this user may neither read nor write it: then no process of
/// this user made a name in it. One that may be written but not read cannot be synced, an error.
fn open_for_sync(dir: &OwnedFd) -> Result<Option<File>, Errno> {
    match openat(dir, ".", LIST_FLAGS, Mode::empty()) {
        Ok(fd) => Ok(Some(File::from(fd))),
        Err(e @ (Errno::ACCESS | Errno::PERM)) => {
            if writable(dir)? {
                Err(e)
            } else {
                Ok(None)
            }
        }
        Err(e) => Err(e),
    }
}

/// Which directories a [`SyncPlan`] leaves out.
enum Skip<'a> {
    /// Those this store has synced since the name below was made (a create).
    Known,
    /// Those already synced by this call: it is asked about names it found, not made.
    Done(&'a mut HashSet<Vec<String>>),
}

/// The directories to sync after a file got its name, open already: a directory that cannot be
/// opened fails the write before there is a name.
#[derive(Debug)]
pub(super) struct SyncPlan {
    store: BeneathStore,
    dirs: Vec<PlannedDir>,
    location: Path,
}

#[derive(Debug)]
struct PlannedDir {
    dir: File,
    /// The directory below it whose name this sync makes durable.
    below: Option<(Vec<String>, Name)>,
}

impl SyncPlan {
    /// Syncs `file` (its bytes, before it gets its name).
    pub(super) fn sync_file(&self, file: &File) -> StoreResult<()> {
        self.store.inner.syncs.sync(file, &self.location, |_| false)
    }

    /// Syncs the directories.
    pub(super) fn sync_dirs(&self) -> StoreResult<()> {
        let syncs = &self.store.inner.syncs;
        for planned in &self.dirs {
            sync_dir(syncs, &planned.dir, &self.location)?;
            if let Some((path, name)) = &planned.below {
                syncs.known().insert(path.clone(), *name);
            }
        }
        // Another write's sync of one of these directories may have failed meanwhile.
        syncs.usable()
    }
}

/// Syncs the directory `dir`. A file system that has no sync for directories (`EINVAL`: an
/// automounter's, for one) is an error only where this user can make names.
fn sync_dir(syncs: &Syncs, dir: &File, location: &Path) -> StoreResult<()> {
    let unsupported = |e: &std::io::Error| e.raw_os_error() == Some(Errno::INVAL.raw_os_error());
    let may_ignore = |e: &std::io::Error| unsupported(e) && writable(dir) == Ok(false);
    syncs.sync(dir, location, may_ignore)
}

/// A file that was there, opened for a sync.
struct Found {
    /// Its directory below the anchor.
    dir: Vec<String>,
    /// The directories from the anchor down to its own.
    chain: Vec<OwnedFd>,
    file: File,
}

impl BeneathStore {
    /// This store with durable writes: a write that succeeds is on disk with its name. "Already
    /// exists" means that the found file's name is on disk; its bytes are if a durable store wrote
    /// it. Deletes are not synced: after a power failure a deleted file may be back. See the module
    /// docs of `beneath/sync.rs`. Only this form offers `PutMode::Update`, by a lock that the
    /// processes of one machine share (`beneath/replace.rs`).
    #[must_use]
    pub fn durable(&self) -> Self {
        Self {
            inner: std::sync::Arc::clone(&self.inner),
            durable: true,
        }
    }

    /// This store with `hook` called before each sync, with the open file or directory; an error is
    /// taken as a failure of that sync. The clones of the store share it, and only the first counts.
    #[cfg(feature = "test-sync")]
    #[must_use]
    pub fn with_sync_hook(
        self,
        hook: impl Fn(&File) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        let _ = self.inner.syncs.hook.0.set(Box::new(hook));
        self
    }

    /// The directories from the anchor down to `rel`, each opened below the one before it.
    fn chain(&self, rel: &[String], create: bool) -> Result<Vec<OwnedFd>, Errno> {
        let mut chain = vec![self.dir(&[], false)?];
        for name in rel {
            let Some(parent) = chain.last() else { break };
            let next = super::step(parent, name, create)?;
            chain.push(next);
        }
        Ok(chain)
    }

    fn plan(
        &self,
        rel: &[String],
        chain: &[OwnedFd],
        mut skip: Skip<'_>,
        location: &Path,
    ) -> StoreResult<SyncPlan> {
        let mut dirs = Vec::new();
        for (depth, fd) in chain.iter().enumerate() {
            let below = chain
                .get(depth + 1)
                .and_then(|next| Some((identity(fd)?, identity(next)?)))
                .map(|name| (rel[..=depth].to_vec(), name));
            let skipped = match &mut skip {
                Skip::Known => below
                    .as_ref()
                    .is_some_and(|(path, name)| self.inner.syncs.known().get(path) == Some(name)),
                Skip::Done(done) => !done.insert(rel[..depth].to_vec()),
            };
            if skipped {
                continue;
            }
            if let Some(dir) = open_for_sync(fd).map_err(|e| errno(location, e))? {
                dirs.push(PlannedDir { dir, below });
            }
        }
        Ok(SyncPlan {
            store: self.clone(),
            dirs,
            location: location.clone(),
        })
    }

    /// The parent directory of `location`, made if it is missing, the final name, and the syncs that
    /// make a name in it durable.
    pub(super) fn durable_parent(
        &self,
        location: &Path,
    ) -> StoreResult<(OwnedFd, String, SyncPlan)> {
        self.inner.syncs.usable()?;
        let mut rel = self.rel(location)?;
        let Some(name) = rel.pop() else {
            return Err(super::violation(
                location,
                "the anchor itself is not an object",
            ));
        };
        let mut chain = self.chain(&rel, true).map_err(|e| errno(location, e))?;
        let plan = self.plan(&rel, &chain, Skip::Known, location)?;
        let Some(parent) = chain.pop() else {
            return Err(errno(location, Errno::NOENT));
        };
        Ok((parent, name, plan))
    }

    /// Makes the directory `dir` and those above it that are missing, and syncs each from the anchor
    /// down to `dir`, whether it was made or found.
    ///
    /// # Errors
    /// [`SyncFailed`] as the source when a sync fails or one has failed before; `PermissionDenied`
    /// for a link or a file on the way, and for a directory that can be written but not read.
    pub async fn make_dir_synced(&self, dir: &Path) -> StoreResult<()> {
        self.sync_found(vec![dir.clone()], true).await
    }

    /// Syncs each of `dirs` and every directory above them, up to and including the anchor: for
    /// files that a process finds and did not write, before it relies on them.
    ///
    /// # Errors
    /// As [`Self::make_dir_synced`]; `NotFound` for a directory that does not exist.
    pub async fn sync_dirs(&self, dirs: Vec<Path>) -> StoreResult<()> {
        self.sync_found(dirs, false).await
    }

    async fn sync_found(&self, dirs: Vec<Path>, create: bool) -> StoreResult<()> {
        let store = self.clone();
        blocking(move || {
            store.inner.syncs.usable()?;
            let mut done = HashSet::new();
            for dir in &dirs {
                let rel = store.rel(dir)?;
                let chain = store.chain(&rel, create).map_err(|e| errno(dir, e))?;
                store
                    .plan(&rel, &chain, Skip::Done(&mut done), dir)?
                    .sync_dirs()?;
            }
            Ok(())
        })
        .await
    }

    /// Syncs the anchor and every directory above it, up to the file system's root: an earlier
    /// process may have made some of them and stopped before it synced them. One that this user may
    /// neither read nor write is left out.
    ///
    /// # Errors
    /// As [`Self::make_dir_synced`].
    pub async fn sync_above(&self) -> StoreResult<()> {
        let store = self.clone();
        blocking(move || store.sync_to_root()).await
    }

    fn sync_to_root(&self) -> StoreResult<()> {
        let at = self.base_path()?;
        let failed = |e| errno(&at, e);
        let mut dir = self.dir(&[], false).map_err(failed)?;
        let mut depth = 0;
        loop {
            if let Some(open) = open_for_sync(&dir).map_err(failed)? {
                sync_dir(&self.inner.syncs, &open, &at)?;
            }
            // `..` of an open directory follows no name, and the root is its own parent. A
            // directory mounted on its own child looks the same, so the depth counts too.
            let parent = openat(&dir, "..", DIR_FLAGS, Mode::empty()).map_err(failed)?;
            let (here, above) = (
                fstat(&dir).map_err(failed)?,
                fstat(&parent).map_err(failed)?,
            );
            let same = here.st_dev == above.st_dev && here.st_ino == above.st_ino;
            if same && depth >= self.inner.base.len() {
                return Ok(());
            }
            dir = parent;
            depth += 1;
        }
    }

    /// Syncs a file this process found and did not write, and every directory above it up to the
    /// file system's root: for one file that a decision rests on. Bytes whose write-back failed
    /// before this call may be reported as synced.
    ///
    /// # Errors
    /// As [`Self::make_dir_synced`]; `NotFound` for a file that does not exist;
    /// `PermissionDenied` for a link or anything else that is not a file.
    pub async fn sync_file(&self, location: &Path) -> StoreResult<()> {
        let store = self.clone();
        let location = location.clone();
        blocking(move || {
            store.inner.syncs.usable()?;
            let found = store.open_found(&location)?;
            let mut done = HashSet::new();
            let plan = store.plan(&found.dir, &found.chain, Skip::Done(&mut done), &location)?;
            plan.sync_file(&found.file)?;
            plan.sync_dirs()?;
            store.sync_to_root()
        })
        .await
    }

    /// Syncs the bytes of files this process found and did not write, and nothing of their names:
    /// [`Self::sync_dirs`] does those, once for all files of a directory. A file that is gone by
    /// now is left out.
    ///
    /// # Errors
    /// As [`Self::sync_file`], but for a file that does not exist.
    pub async fn sync_files(&self, files: Vec<Path>) -> StoreResult<()> {
        let store = self.clone();
        blocking(move || {
            store.inner.syncs.usable()?;
            for location in &files {
                match store.open_found(location) {
                    Ok(found) => store.inner.syncs.sync(&found.file, location, |_| false)?,
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        })
        .await
    }

    /// Opens a file that exists, following no link.
    fn open_found(&self, location: &Path) -> StoreResult<Found> {
        let failed = |e| errno(location, e);
        let mut dir = self.rel(location)?;
        let Some(name) = dir.pop() else {
            return Err(super::violation(
                location,
                "the anchor itself is not an object",
            ));
        };
        let chain = self.chain(&dir, false).map_err(failed)?;
        let Some(parent) = chain.last() else {
            return Err(failed(Errno::NOENT));
        };
        // Non-blocking, so a FIFO is not waited on.
        let flags = OFlags::RDONLY
            .union(OFlags::NOFOLLOW)
            .union(OFlags::NONBLOCK)
            .union(OFlags::CLOEXEC);
        let file = openat(parent, name.as_str(), flags, Mode::empty()).map_err(failed)?;
        let kind = FileType::from_raw_mode(fstat(&file).map_err(failed)?.st_mode);
        if kind != FileType::RegularFile {
            return Err(super::violation(location, "it is not a file"));
        }
        Ok(Found {
            dir,
            chain,
            file: File::from(file),
        })
    }
}

#[cfg(test)]
mod tests;
