// SPDX-License-Identifier: Apache-2.0
//! Reads and writes confined to `krishiv.io.local.allowedRoots` (ADR 0046 §3a): a path is resolved,
//! the result is checked against the roots, and *that* resolved path is opened with no link
//! followed. Everything a read then uses (type, size, names, bytes) comes from the open
//! descriptor, so what is read is what was checked. A write opens its directory the same way and
//! creates, fills and names its file through that descriptor ([`Staged`]). When a component
//! changes in between, the path is resolved again.
//!
//! What remains is what [`super::beneath`] documents too: a directory renamed within the file
//! system while it is open keeps its descriptor. Without `openat2` (old Linux kernels, other Unix
//! systems) the resolved path is opened one component at a time, each with `O_NOFOLLOW`.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::File;
use std::io::ErrorKind;
use std::ops::Range;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, MultipartUpload, ObjectMeta, PutPayload,
    PutResult, Result as StoreResult,
};
use rustix::fs::{
    AtFlags, CWD, Dir, FileType, Mode, OFlags, Stat, mkdirat, openat, statat, unlinkat,
};
use rustix::io::Errno;

use super::beneath::{DIR_FLAGS, LIST_FLAGS, SETTLE_PASSES, Staged, errno};
use super::local_listing::{
    Pass, STORE, advise_no_read_ahead, gone, id_of, io_err, meta_from, meta_of, read_range_uninit,
    read_ranges_of, version_of,
};
use super::staging::is_staging;

/// How a file is opened for reading. `NONBLOCK` so that a FIFO fails the type check instead of
/// hanging; it has no effect on a regular file.
const FILE_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NONBLOCK)
    .union(OFlags::NOFOLLOW);

/// How a link's target is opened to learn its type and size, without needing read permission.
#[cfg(any(target_os = "linux", target_os = "android"))]
const STAT_FLAGS: OFlags = OFlags::PATH.union(OFlags::CLOEXEC).union(OFlags::NOFOLLOW);
#[cfg(not(any(target_os = "linux", target_os = "android")))]
const STAT_FLAGS: OFlags = FILE_FLAGS;

/// How often a path that keeps changing is resolved again before the read fails.
const PASSES: usize = 8;
/// Links followed while looking for the existing part of a path that does not resolve (Linux's
/// own limit).
const MAX_LINKS: usize = 40;

const OUTSIDE: &str = "the path is outside the allowed roots";
const LINK_OUT: &str = "the listing met a link out of the allowed roots";

/// The source of the `PermissionDenied` a confined read or write fails with.
#[derive(Debug)]
struct OutsideRoots(&'static str);

impl fmt::Display for OutsideRoots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for OutsideRoots {}

/// Whether `e` says that a read or write left the allowed roots (as opposed to a file the operating
/// system would not open, or a write below an anchor that [`super::beneath`] refused).
pub(super) fn is_refusal(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::PermissionDenied { source, .. } if source.is::<OutsideRoots>())
}

fn refusal(path: impl Into<String>, why: &'static str) -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: path.into(),
        source: Box::new(OutsideRoots(why)),
    }
}

/// Why a path was not opened.
#[derive(Debug)]
pub(super) enum OpenError {
    /// The path leaves the roots. `missing`: nothing exists there.
    Outside { missing: bool },
    /// A path inside the roots that could not be opened.
    Io(std::io::Error),
}

impl From<Errno> for OpenError {
    fn from(e: Errno) -> Self {
        Self::Io(e.into())
    }
}

/// The directories reads and writes stay in.
#[derive(Debug, Clone)]
pub(super) struct Roots {
    /// Canonical, as `std::fs::canonicalize` gives them.
    dirs: Arc<[PathBuf]>,
    /// A canonical directory that counts as outside them.
    kept_out: Option<Arc<FsPath>>,
}

/// One level of a listing.
#[derive(Debug, Default)]
pub(super) struct Level {
    pub(super) files: Vec<ObjectMeta>,
    pub(super) dirs: Vec<Path>,
}

impl Roots {
    pub(super) fn new(dirs: Vec<PathBuf>) -> Self {
        Self {
            dirs: dirs.into(),
            kept_out: None,
        }
    }

    pub(super) fn keeping_out(mut self, dir: PathBuf) -> Self {
        self.kept_out = Some(dir.into());
        self
    }

    /// Whether the directory `path`, no link itself, is the one kept out. A listing passes over it, so that what lies
    /// beside it can be listed.
    fn is_kept_out(&self, path: &FsPath) -> bool {
        self.kept_out.as_ref().is_some_and(|dir| {
            path.file_name() == dir.file_name()
                && std::fs::canonicalize(path).is_ok_and(|at| *at == **dir)
        })
    }

    fn holds(&self, target: &FsPath) -> bool {
        let kept_out = self
            .kept_out
            .as_ref()
            .is_some_and(|dir| target.starts_with(dir));
        !kept_out && self.dirs.iter().any(|root| target.starts_with(root))
    }

    /// Opens what `path` resolves to if that is inside the roots. `between` runs after each check
    /// and before the open (a test hook).
    fn open(
        &self,
        path: &FsPath,
        flags: OFlags,
        between: &mut dyn FnMut(),
    ) -> Result<File, OpenError> {
        let mut last = Errno::LOOP;
        for _ in 0..PASSES {
            let target = match std::fs::canonicalize(path) {
                Ok(target) => target,
                Err(e) => return Err(self.unresolved(path, e)),
            };
            if !self.holds(&target) {
                return Err(OpenError::Outside { missing: false });
            }
            between();
            match open_exact(&target, flags) {
                Ok(file) => return Ok(file),
                Err(
                    e @ (Errno::NOENT | Errno::LOOP | Errno::NOTDIR | Errno::MLINK | Errno::AGAIN),
                ) => last = e,
                Err(e) => return Err(OpenError::Io(e.into())),
            }
        }
        Err(match last {
            Errno::LOOP | Errno::MLINK => OpenError::Outside { missing: false },
            e => OpenError::Io(e.into()),
        })
    }

    /// The error for a `path` that does not resolve: the I/O error when its existing part is
    /// inside the roots, else a refusal, so that the answer does not tell what exists outside.
    fn unresolved(&self, path: &FsPath, e: std::io::Error) -> OpenError {
        let mut at = path.to_owned();
        let mut links = 0;
        let existing = loop {
            if let Ok(target) = std::fs::canonicalize(&at) {
                break Some(target);
            }
            match std::fs::read_link(&at) {
                Ok(link) if links < MAX_LINKS => {
                    links += 1;
                    at.pop();
                    at.push(link);
                }
                _ => {
                    if !at.pop() {
                        break None;
                    }
                }
            }
        };
        if existing.is_some_and(|target| self.holds(&target)) {
            OpenError::Io(e)
        } else {
            OpenError::Outside {
                missing: e.kind() == ErrorKind::NotFound,
            }
        }
    }

    /// Opens a regular file for reading.
    fn open_file(
        &self,
        path: &FsPath,
        location: &Path,
        between: &mut dyn FnMut(),
    ) -> StoreResult<(File, ObjectMeta)> {
        let not_found = |e: std::io::Error| object_store::Error::NotFound {
            path: location.to_string(),
            source: Box::new(e),
        };
        let file = self.open(path, FILE_FLAGS, between).map_err(|e| match e {
            OpenError::Outside { .. } => refusal(location.to_string(), OUTSIDE),
            OpenError::Io(e) if e.kind() == ErrorKind::NotFound => not_found(e),
            OpenError::Io(e) => io_err(e),
        })?;
        let m = file.metadata().map_err(io_err)?;
        if !m.is_file() {
            return Err(not_found(std::io::Error::other("not a regular file")));
        }
        Ok((file, meta_of(location.clone(), &m)))
    }

    /// `ObjectStore::get_opts` over one confined descriptor.
    pub(super) fn get(
        &self,
        path: &FsPath,
        location: &Path,
        options: &GetOptions,
        between: &mut dyn FnMut(),
    ) -> StoreResult<GetResult> {
        let (file, meta) = self.open_file(path, location, between)?;
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            Some(r) => r
                .as_range(meta.size)
                .map_err(|e| object_store::Error::Generic {
                    store: STORE,
                    source: Box::new(e),
                })?,
            None => 0..meta.size,
        };
        let mut bytes = None;
        if !options.head && matches!(options.range, Some(GetRange::Bounded(_))) {
            let len = range.end.saturating_sub(range.start);
            advise_no_read_ahead(&file, len);
            bytes = usize::try_from(len)
                .ok()
                .and_then(|len| read_range_uninit(&file, range.start, len));
        }
        let payload = match bytes {
            Some(bytes) => GetResultPayload::Stream(
                futures::stream::once(std::future::ready(Ok(bytes))).boxed(),
            ),
            None => GetResultPayload::File(file, path.to_owned()),
        };
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }

    /// Reads `ranges` through one confined descriptor; `None` when one of them cannot be read
    /// whole.
    pub(super) fn get_ranges(
        &self,
        path: &FsPath,
        location: &Path,
        ranges: &[Range<u64>],
        between: &mut dyn FnMut(),
    ) -> StoreResult<Option<Vec<bytes::Bytes>>> {
        let (file, _) = self.open_file(path, location, between)?;
        Ok(read_ranges_of(&file, ranges))
    }

    /// Every file below `root`, as [`super::local_listing`] lists them (the listing is read again
    /// when an entry vanished or a directory changed).
    pub(super) fn list(
        &self,
        root: &FsPath,
        cancelled: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Vec<ObjectMeta>> {
        self.settle(root, true, cancelled, between).map(|l| l.files)
    }

    /// The files and directories directly in `root`.
    pub(super) fn list_level(
        &self,
        root: &FsPath,
        cancelled: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Level> {
        self.settle(root, false, cancelled, between)
    }

    fn settle(
        &self,
        root: &FsPath,
        recursive: bool,
        cancelled: &AtomicBool,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Level> {
        let mut vanished = false;
        let mut out = Level::default();
        for _ in 0..SETTLE_PASSES {
            out = Level::default();
            let pass = self.walk_once(root, recursive, cancelled, between, &mut out)?;
            if !pass.vanished && !pass.moved {
                return Ok(out);
            }
            vanished = pass.vanished;
        }
        if !vanished {
            return Ok(out);
        }
        Err(io_err(std::io::Error::new(
            ErrorKind::Interrupted,
            format!(
                "files under {} kept vanishing during {SETTLE_PASSES} listings",
                root.display()
            ),
        )))
    }

    fn walk_once(
        &self,
        root: &FsPath,
        recursive: bool,
        cancelled: &AtomicBool,
        between: &mut dyn FnMut(),
        out: &mut Level,
    ) -> StoreResult<Pass> {
        let mut pass = Pass::default();
        let mut read = Vec::new();
        let mut pending = vec![(root.to_owned(), Vec::new())];
        while let Some((dir, mut above)) = pending.pop() {
            let fd = match self.open(&dir, LIST_FLAGS, between) {
                Ok(fd) => fd,
                Err(OpenError::Outside { .. }) => {
                    let why = if dir == root { OUTSIDE } else { LINK_OUT };
                    return Err(refusal(root.display().to_string(), why));
                }
                Err(OpenError::Io(e)) if gone(&e) => {
                    pass.vanished |= dir != root;
                    continue;
                }
                Err(OpenError::Io(e)) => return Err(io_err(e)),
            };
            let m = fd.metadata().map_err(io_err)?;
            if above.contains(&id_of(&m)) {
                return Err(io_err(std::io::Error::other(format!(
                    "a link back to a directory above it at {}",
                    dir.display()
                ))));
            }
            above.push(id_of(&m));
            let names = match names_in(&fd) {
                Ok(names) => names,
                Err(e) if gone(&e) => {
                    pass.vanished |= dir != root;
                    continue;
                }
                Err(e) => return Err(io_err(e)),
            };
            read.push((dir.clone(), version_of(&m)));
            between();
            for (name, listed_as) in names {
                if cancelled.load(Ordering::Relaxed) {
                    return Err(io_err(std::io::Error::other("the listing was dropped")));
                }
                let staging = name.to_str().is_some_and(is_staging);
                if staging && listed_as == FileType::RegularFile {
                    continue;
                }
                let path = dir.join(&name);
                let Some(entry) = self.entry(&fd, &name, listed_as, &path, root, between)? else {
                    pass.vanished |= std::fs::symlink_metadata(&path).is_err_and(|e| gone(&e));
                    continue;
                };
                match entry {
                    Entry::Dir if recursive => pending.push((path, above.clone())),
                    Entry::Dir => out.dirs.push(location_of(&path)?),
                    Entry::File { ino, modified, len } if !staging => {
                        out.files
                            .push(meta_from(location_of(&path)?, ino, modified, len));
                    }
                    Entry::File { .. } | Entry::Other => {}
                }
            }
        }
        pass.moved = read.iter().any(|(dir, version)| {
            std::fs::metadata(dir).map_or(true, |m| version_of(&m) != *version)
        });
        Ok(pass)
    }

    /// What the entry `name` of the open directory `dir` is, a link by its target; `None` when it
    /// is not there (any more) or cannot be looked at.
    fn entry(
        &self,
        dir: &File,
        name: &OsStr,
        listed_as: FileType,
        path: &FsPath,
        root: &FsPath,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Option<Entry>> {
        let stat = match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(e) => {
                let e = std::io::Error::from(e);
                if listed_as == FileType::Directory && !gone(&e) {
                    return Err(io_err(e));
                }
                return Ok(None);
            }
        };
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory if self.is_kept_out(path) => return Ok(None),
            FileType::Directory => return Ok(Some(Entry::Dir)),
            FileType::RegularFile => {
                return Ok(Some(Entry::File {
                    ino: unsigned(stat.st_ino),
                    modified: modified_of(&stat),
                    len: unsigned(stat.st_size),
                }));
            }
            FileType::Symlink => {}
            _ => return Ok(Some(Entry::Other)),
        }
        let target = match self.open(path, STAT_FLAGS, between) {
            Ok(target) => target,
            Err(OpenError::Outside { missing: true }) => return Ok(None),
            // The link's name is not shown: the caller may not be allowed to list the directory.
            Err(OpenError::Outside { missing: false }) => {
                return Err(refusal(root.display().to_string(), LINK_OUT));
            }
            Err(OpenError::Io(e)) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(OpenError::Io(e)) => return Err(io_err(e)),
        };
        let m = target.metadata().map_err(io_err)?;
        Ok(Some(if m.is_dir() {
            Entry::Dir
        } else if m.is_file() {
            use std::os::unix::fs::MetadataExt;
            Entry::File {
                ino: m.ino(),
                modified: m.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                len: m.len(),
            }
        } else {
            Entry::Other
        }))
    }

    /// Removes the file at `path`, through its directory opened inside the roots. A link is removed
    /// itself, not what it points to.
    pub(super) fn remove_file(
        &self,
        path: &FsPath,
        location: &Path,
        between: &mut dyn FnMut(),
    ) -> StoreResult<()> {
        let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(refusal(location.to_string(), OUTSIDE));
        };
        let removed = match self.open(dir, DIR_FLAGS, between) {
            Ok(dir) => unlinkat(&dir, name, AtFlags::empty()).map_err(std::io::Error::from),
            Err(OpenError::Outside { .. }) => {
                return Err(refusal(location.to_string(), OUTSIDE));
            }
            Err(OpenError::Io(e)) => Err(e),
        };
        removed.map_err(|e| match e.kind() {
            ErrorKind::NotFound => object_store::Error::NotFound {
                path: location.to_string(),
                source: Box::new(e),
            },
            _ => io_err(e),
        })
    }

    /// Writes the file at `path` whole, through its directory opened inside the roots (created if
    /// missing). With `create` an existing name is `AlreadyExists`, else it is replaced: a link
    /// itself, not what it points to.
    pub(super) fn put(
        &self,
        path: &FsPath,
        location: &Path,
        payload: &PutPayload,
        create: bool,
        between: &mut dyn FnMut(),
    ) -> StoreResult<PutResult> {
        self.stage(path, location, between)?.put(payload, create)
    }

    /// [`Self::put`] in parts, replacing an existing file.
    pub(super) fn upload(
        &self,
        path: &FsPath,
        location: &Path,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        Ok(self.stage(path, location, between)?.into_upload())
    }

    /// The staging file of a write to `path`.
    fn stage(
        &self,
        path: &FsPath,
        location: &Path,
        between: &mut dyn FnMut(),
    ) -> StoreResult<Staged> {
        let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(OsStr::to_str))
        else {
            return Err(refusal(location.to_string(), OUTSIDE));
        };
        let mut last = Errno::NOENT;
        for _ in 0..PASSES {
            let staged = self
                .open_or_create_dir(dir, between)
                .and_then(|dir| Ok(Staged::create(dir, name.to_owned(), location.clone())?));
            match staged {
                Ok(staged) => return Ok(staged),
                Err(OpenError::Outside { .. }) => {
                    return Err(refusal(location.to_string(), OUTSIDE));
                }
                // A directory went or became a link since it was looked at: resolve again.
                Err(OpenError::Io(e)) => match Errno::from_io_error(&e) {
                    Some(e @ (Errno::NOENT | Errno::LOOP | Errno::NOTDIR | Errno::MLINK)) => {
                        last = e;
                    }
                    Some(e) => return Err(errno(location, e)),
                    None => return Err(io_err(e)),
                },
            }
        }
        Err(match last {
            Errno::LOOP | Errno::MLINK => refusal(location.to_string(), OUTSIDE),
            e => errno(location, e),
        })
    }

    /// Opens the directory `dir` inside the roots. Missing directories are created below the
    /// deepest existing one, each through its parent's descriptor and with no link followed.
    fn open_or_create_dir(
        &self,
        dir: &FsPath,
        between: &mut dyn FnMut(),
    ) -> Result<OwnedFd, OpenError> {
        let mut existing = dir;
        let mut names = Vec::new();
        let mut at = loop {
            match self.open(existing, DIR_FLAGS, between) {
                Ok(fd) => break OwnedFd::from(fd),
                Err(OpenError::Io(e)) if e.kind() == ErrorKind::NotFound => {
                    let (Some(parent), Some(name)) = (existing.parent(), existing.file_name())
                    else {
                        return Err(OpenError::Io(e));
                    };
                    names.push(name);
                    existing = parent;
                }
                Err(e) => return Err(e),
            }
        };
        for name in names.into_iter().rev() {
            match mkdirat(&at, name, Mode::from_bits_truncate(0o777)) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(e) => return Err(e.into()),
            }
            at = openat(&at, name, DIR_FLAGS.union(OFlags::NOFOLLOW), Mode::empty())?;
        }
        Ok(at)
    }

    /// Removes the staging files below `dir` that `doomed` names, following no link below it.
    pub(super) fn sweep(
        &self,
        dir: &FsPath,
        doomed: &super::staging::StagingDoomed<'_>,
        between: &mut dyn FnMut(),
    ) -> std::io::Result<()> {
        let top = match self.open(dir, LIST_FLAGS, between) {
            Ok(top) => Arc::new(OwnedFd::from(top)),
            Err(OpenError::Outside { .. }) => {
                return Err(std::io::Error::new(
                    ErrorKind::PermissionDenied,
                    "the directory is outside the allowed roots",
                ));
            }
            Err(OpenError::Io(e)) if gone(&e) => return Ok(()),
            Err(OpenError::Io(e)) => return Err(e),
        };
        let mut failure = None;
        let mut keep = |e: std::io::Error| {
            if !gone(&e) && failure.is_none() {
                failure = Some(e);
            }
        };
        // A directory is opened when its turn comes, relative to its parent's descriptor.
        let mut pending: Vec<(Arc<OwnedFd>, Option<OsString>)> = vec![(top, None)];
        while let Some((parent, name)) = pending.pop() {
            let fd = match name {
                None => parent,
                Some(name) => match openat(&*parent, &name, LIST_FLAGS, Mode::empty()) {
                    Ok(fd) => Arc::new(fd),
                    Err(Errno::LOOP | Errno::MLINK) => continue,
                    Err(e) => {
                        keep(e.into());
                        continue;
                    }
                },
            };
            let names = match names_in(&*fd) {
                Ok(names) => names,
                Err(e) => {
                    keep(e);
                    continue;
                }
            };
            for (name, _) in names {
                let stat = match statat(&*fd, &name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) => stat,
                    Err(e) => {
                        keep(e.into());
                        continue;
                    }
                };
                match FileType::from_raw_mode(stat.st_mode) {
                    FileType::Directory => pending.push((Arc::clone(&fd), Some(name))),
                    FileType::RegularFile => {
                        let modified = DateTime::<Utc>::from(modified_of(&stat));
                        if name
                            .to_str()
                            .is_some_and(|n| is_staging(n) && doomed(n, modified))
                            && let Err(e) = unlinkat(&*fd, &name, AtFlags::empty())
                        {
                            keep(e.into());
                        }
                    }
                    _ => {}
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

/// What a directory entry is, a link followed.
enum Entry {
    Dir,
    File {
        ino: u64,
        modified: SystemTime,
        len: u64,
    },
    Other,
}

fn location_of(path: &FsPath) -> StoreResult<Path> {
    Path::from_absolute_path(path).map_err(|source| object_store::Error::InvalidPath { source })
}

/// The names in an open directory with the types the directory gives them.
fn names_in(fd: impl std::os::fd::AsFd) -> std::io::Result<Vec<(OsString, FileType)>> {
    let mut names = Vec::new();
    for entry in Dir::read_from(fd)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if name != b"." && name != b".." {
            names.push((OsStr::from_bytes(name).to_owned(), entry.file_type()));
        }
    }
    Ok(names)
}

/// The `stat` fields have other integer types on other platforms.
fn unsigned(v: impl TryInto<u64>) -> u64 {
    v.try_into().unwrap_or_default()
}

fn signed(v: impl TryInto<i64>) -> i64 {
    v.try_into().unwrap_or_default()
}

fn modified_of(stat: &Stat) -> SystemTime {
    let secs = signed(stat.st_mtime);
    let whole = Duration::from_secs(secs.unsigned_abs());
    let base = if secs < 0 {
        SystemTime::UNIX_EPOCH.checked_sub(whole)
    } else {
        SystemTime::UNIX_EPOCH.checked_add(whole)
    };
    base.and_then(|t| t.checked_add(Duration::from_nanos(unsigned(stat.st_mtime_nsec))))
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

/// Opens the canonical path `target`, following no link in any component.
fn open_exact(target: &FsPath, flags: OFlags) -> Result<File, Errno> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if super::beneath::openat2_available() {
        use rustix::fs::{ResolveFlags, openat2};
        let fd = openat2(CWD, target, flags, Mode::empty(), ResolveFlags::NO_SYMLINKS)?;
        return not_a_link(File::from(fd), flags);
    }
    open_by_component(target, flags)
}

/// [`open_exact`] without `openat2`.
fn open_by_component(target: &FsPath, flags: OFlags) -> Result<File, Errno> {
    let mut names = target
        .components()
        .filter_map(|c| match c {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .peekable();
    if names.peek().is_none() {
        return openat(CWD, "/", flags, Mode::empty()).map(File::from);
    }
    let mut at = openat(CWD, "/", DIR_FLAGS, Mode::empty())?;
    while let Some(name) = names.next() {
        let last = names.peek().is_none();
        let step = if last { flags } else { DIR_FLAGS };
        at = openat(&at, name, step | OFlags::NOFOLLOW, Mode::empty())?;
    }
    not_a_link(File::from(at), flags)
}

/// An `O_PATH | O_NOFOLLOW` open of a link succeeds and gives the link itself: a link put there
/// after the path was resolved.
fn not_a_link(file: File, flags: OFlags) -> Result<File, Errno> {
    if flags == STAT_FLAGS {
        let stat = rustix::fs::fstat(&file)?;
        if FileType::from_raw_mode(stat.st_mode) == FileType::Symlink {
            return Err(Errno::LOOP);
        }
    }
    Ok(file)
}

#[cfg(test)]
#[path = "confined_tests.rs"]
mod tests;
