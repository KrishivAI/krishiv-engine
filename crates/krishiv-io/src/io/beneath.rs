// SPDX-License-Identifier: Apache-2.0
//! [`BeneathStore`]: a local object store whose every operation is relative
//! to one open directory (the *anchor*) and follows no symbolic link
//! (P2-T199).
//!
//! `LocalFileSystem` opens paths by name, so a link swapped into a directory
//! of a running write redirects the part files, and its listing follows links
//! into directories outside the write's root, which an overwrite then deletes
//! from. Here the anchor is opened once by walking the checked path one
//! component at a time with `O_NOFOLLOW`; afterwards a name is only ever
//! resolved relative to a descriptor (Linux: `openat2` with
//! `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`; elsewhere a component walk with
//! `O_NOFOLLOW`), so no link on the way can lead out of the anchor.
//!
//! A read with a range reads only that range. A copy reads its source and
//! writes its target as a read and a put do: a link is refused, the target
//! appears whole.
//!
//! A completed write is in the page cache only, unless the store is made with
//! [`BeneathStore::with_fsync`].
//!
//! **Residual case (not closed):** a process that can write both inside the
//! root and in a directory `D` of the same file system can `rename(2)` a
//! directory of the path (or the anchor) into `D` while a write runs; the
//! anchor follows the inode, so later files land in `D`. That process could
//! already write to `D`; the session's re-checks before the commit report it.
//!
//! **Platforms:** on macOS (no `O_PATH`) every ancestor of the anchor needs
//! read permission; a search-only (mode 0711) ancestor fails with `EACCES`.

use std::fmt;
use std::fs::File;
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::FutureExt;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyMode, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as StoreResult, UploadPart,
};
use rustix::fs::{
    AtFlags, CWD, Dir, FileType, Mode, OFlags, Stat, linkat, mkdirat, openat, renameat, statat,
    unlinkat,
};
use rustix::io::Errno;

use super::staging::is_staging;

/// What a descriptor-relative directory open asks for: `O_PATH` where it
/// exists (no read permission needed on the way), else a plain read open.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) const DIR_FLAGS: OFlags = OFlags::PATH.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(super) const DIR_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);

/// A readable directory descriptor (`O_PATH` ones cannot be listed).
pub(super) const LIST_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

const STORE: &str = "BeneathStore";

/// The source of a `PermissionDenied`: a name tried to leave the anchor (a
/// symbolic link, a mount crossing, a file where a directory was expected,
/// or a path outside it).
#[derive(Debug)]
pub struct BeneathViolation(String);

impl fmt::Display for BeneathViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for BeneathViolation {}

/// Why the anchor could not be opened.
#[derive(Debug)]
pub enum AnchorError {
    /// A component of the path is a link or not a directory: it changed
    /// since the path was checked.
    Swapped(String),
    /// A directory of the path has a name no object path segment holds (a
    /// control character).
    UnsupportedName(String),
    /// Any other failure (permissions, I/O).
    Io(std::io::Error),
}

impl fmt::Display for AnchorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Swapped(path) => write!(f, "a link or non-directory on the path {path}"),
            Self::UnsupportedName(name) => write!(f, "the directory name {name:?}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for AnchorError {}

/// How a directory below the anchor is resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Walk {
    /// One `openat2` with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS` (Linux).
    Openat2,
    /// One `openat(O_NOFOLLOW)` per component.
    Components,
}

/// Whether this process can use `openat2` (probed once: `ENOSYS` before
/// Linux 5.6, `EPERM` under some seccomp profiles).
pub(super) fn openat2_available() -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        static PROBE: OnceLock<bool> = OnceLock::new();
        *PROBE.get_or_init(|| {
            rustix::fs::openat2(
                CWD,
                ".",
                DIR_FLAGS,
                Mode::empty(),
                rustix::fs::ResolveFlags::BENEATH,
            )
            .is_ok()
        })
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        false
    }
}

#[derive(Debug)]
struct Inner {
    anchor: OwnedFd,
    /// The anchor's own path as object-path segments.
    base: Vec<String>,
    walk: Walk,
}

/// A local store anchored at one directory. See the module docs.
#[derive(Debug, Clone)]
pub struct BeneathStore {
    inner: Arc<Inner>,
    fsync: bool,
}

impl fmt::Display for BeneathStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE}({})", self.inner.base.join("/"))
    }
}

impl BeneathStore {
    /// Opens the anchor for a write to `target` (an absolute path whose
    /// links are already resolved): the deepest existing directory strictly
    /// above `target`'s last component, found by one walk from `/` that
    /// follows no link. The components after it (missing ones, then the
    /// target's name) are created, listed and deleted relative to it.
    ///
    /// # Errors
    /// [`AnchorError::Swapped`] if a component is a link or not a directory
    /// (it changed since the path was checked); [`AnchorError::Io`] otherwise.
    pub fn anchor(target: &std::path::Path) -> Result<Self, AnchorError> {
        let walk = if openat2_available() {
            Walk::Openat2
        } else {
            Walk::Components
        };
        Self::anchor_with(target, walk)
    }

    /// As [`Self::anchor`], with the component walk forced (tests).
    ///
    /// # Errors
    /// As [`Self::anchor`].
    pub fn anchor_components(target: &std::path::Path) -> Result<Self, AnchorError> {
        Self::anchor_with(target, Walk::Components)
    }

    fn anchor_with(target: &std::path::Path, walk: Walk) -> Result<Self, AnchorError> {
        if !target.is_absolute() {
            return Err(AnchorError::Io(std::io::Error::other(
                "the write path is not absolute and normalized",
            )));
        }
        let mut names = Vec::new();
        for c in target.components() {
            match c {
                std::path::Component::Normal(n) => names.push(
                    n.to_str()
                        .ok_or_else(|| {
                            AnchorError::Io(std::io::Error::other("a path that is not UTF-8"))
                        })?
                        .to_owned(),
                ),
                std::path::Component::RootDir => {}
                _ => {
                    return Err(AnchorError::Io(std::io::Error::other(
                        "the write path is not absolute and normalized",
                    )));
                }
            }
        }
        // The target's own name is never part of the anchor.
        names.pop();
        let mut fd =
            openat(CWD, "/", DIR_FLAGS, Mode::empty()).map_err(|e| AnchorError::Io(e.into()))?;
        let mut depth = 0;
        for name in &names {
            match openat(
                &fd,
                name.as_str(),
                DIR_FLAGS.union(OFlags::NOFOLLOW),
                Mode::empty(),
            ) {
                Ok(next) => {
                    fd = next;
                    depth += 1;
                }
                Err(Errno::NOENT) => break,
                Err(Errno::LOOP | Errno::NOTDIR | Errno::MLINK) => {
                    return Err(AnchorError::Swapped(format!("/{}", names.join("/"))));
                }
                Err(e) => return Err(AnchorError::Io(e.into())),
            }
        }
        names.truncate(depth);
        // An object path names each file by its own name (`Path::parse`), so
        // only a name no path segment holds (a control character) cannot be
        // addressed.
        if let Some(name) = names
            .iter()
            .find(|n| object_store::path::PathPart::parse(n).is_err())
        {
            return Err(AnchorError::UnsupportedName(name.clone()));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                anchor: fd,
                base: names,
                walk,
            }),
            fsync: false,
        })
    }

    /// With `fsync`, a write completes only when the file, its name and the directories on its way are on
    /// disk, so that it survives a power loss. Off by default. Writing then needs read permission on those
    /// directories.
    #[must_use]
    pub fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    /// The anchor's own object path: its names as they are, which `anchor`
    /// checked each path segment holds. A name that does not parse fails
    /// closed (`InvalidPath`), never as the store's root.
    fn base_path(&self) -> StoreResult<Path> {
        Path::parse(self.inner.base.join("/"))
            .map_err(|e| object_store::Error::InvalidPath { source: e })
    }

    /// The object-path segments of `location` below the anchor.
    fn rel(&self, location: &Path) -> StoreResult<Vec<String>> {
        let parts: Vec<String> = location.parts().map(|p| p.as_ref().to_owned()).collect();
        let base = &self.inner.base;
        if parts.len() < base.len() || parts[..base.len()] != base[..] {
            return Err(violation(
                location,
                "the path is outside the write's directory",
            ));
        }
        let rel = parts[base.len()..].to_vec();
        if rel.iter().any(|s| s.is_empty() || s == "." || s == "..") {
            return Err(violation(
                location,
                "the path has an empty, `.` or `..` segment",
            ));
        }
        Ok(rel)
    }

    /// The directory `rel` below the anchor, created when `create`; never
    /// through a link.
    fn dir(&self, rel: &[String], create: bool) -> Result<OwnedFd, Errno> {
        let own = || self.inner.anchor.try_clone().map_err(|_| Errno::MFILE);
        if rel.is_empty() {
            return own();
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if !create && self.inner.walk == Walk::Openat2 {
            return rustix::fs::openat2(
                &self.inner.anchor,
                rel.join("/"),
                DIR_FLAGS,
                Mode::empty(),
                rustix::fs::ResolveFlags::BENEATH | rustix::fs::ResolveFlags::NO_SYMLINKS,
            );
        }
        let mut cur = own()?;
        for name in rel {
            if create {
                match mkdirat(&cur, name.as_str(), Mode::from_bits_truncate(0o777)) {
                    Ok(()) | Err(Errno::EXIST) => {}
                    Err(e) => return Err(e),
                }
                // Also when the directory was there: the writer that made it may not have synced it yet.
                if self.fsync {
                    sync_dir(&cur)?;
                }
            }
            cur = openat(
                &cur,
                name.as_str(),
                DIR_FLAGS.union(OFlags::NOFOLLOW),
                Mode::empty(),
            )?;
        }
        Ok(cur)
    }

    /// The parent directory and the final name of `location`.
    fn parent_and_name(&self, location: &Path, create: bool) -> StoreResult<(OwnedFd, String)> {
        let mut rel = self.rel(location)?;
        let Some(name) = rel.pop() else {
            return Err(violation(location, "the anchor itself is not an object"));
        };
        let parent = self.dir(&rel, create).map_err(|e| errno(location, e))?;
        Ok((parent, name))
    }
}

/// Puts the names in the directory `dir` on disk. Its descriptor may be an `O_PATH` one, which cannot be synced.
fn sync_dir(dir: &OwnedFd) -> Result<(), Errno> {
    rustix::fs::fsync(openat(dir, ".", LIST_FLAGS, Mode::empty())?)
}

fn violation(location: &Path, why: &str) -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: location.to_string(),
        source: Box::new(BeneathViolation(why.to_owned())),
    }
}

/// Maps a failed system call on `location` to the store error the engine
/// understands: a link, a mount crossing or a file in place of a directory
/// is a violation (`PermissionDenied`).
pub(super) fn errno(location: &Path, e: Errno) -> object_store::Error {
    match e {
        Errno::NOENT => object_store::Error::NotFound {
            path: location.to_string(),
            source: Box::new(std::io::Error::from(e)),
        },
        Errno::EXIST | Errno::NOTEMPTY => object_store::Error::AlreadyExists {
            path: location.to_string(),
            source: Box::new(std::io::Error::from(e)),
        },
        // FreeBSD reports `O_NOFOLLOW` on a link as `EMLINK`.
        Errno::LOOP | Errno::XDEV | Errno::NOTDIR | Errno::MLINK => violation(
            location,
            "a symbolic link, mount point or file is on the path",
        ),
        Errno::ACCESS | Errno::PERM => object_store::Error::PermissionDenied {
            path: location.to_string(),
            source: Box::new(std::io::Error::from(e)),
        },
        _ => object_store::Error::Generic {
            store: STORE,
            source: Box::new(std::io::Error::from(e)),
        },
    }
}

fn io_err(e: std::io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: STORE,
        source: Box::new(e),
    }
}

async fn blocking<T, F>(f: F) -> StoreResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> StoreResult<T> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(source) => Err(object_store::Error::Generic {
            store: STORE,
            source: Box::new(source),
        }),
    }
}

/// Creates the staging file `.<name>#<n>` next to the final name, exclusively
/// and without following a link at that name. The leading dot hides an
/// unfinished upload from Hadoop-style readers (Spark skips names starting
/// with `.` or `_`), so a writer killed mid-upload leaves nothing they read
/// (R1-V-2).
fn create_staging(parent: &OwnedFd, name: &str) -> Result<(File, String), Errno> {
    let mut n: u32 = 1;
    loop {
        let staging = format!(".{name}#{n}");
        match openat(
            parent,
            staging.as_str(),
            OFlags::WRONLY
                .union(OFlags::CREATE)
                .union(OFlags::EXCL)
                .union(OFlags::NOFOLLOW)
                .union(OFlags::CLOEXEC),
            Mode::from_bits_truncate(0o666),
        ) {
            Ok(fd) => return Ok((File::from(fd), staging)),
            Err(Errno::EXIST) => n = n.checked_add(1).ok_or(Errno::EXIST)?,
            Err(e) => return Err(e),
        }
    }
}

fn modified(st: &Stat) -> DateTime<Utc> {
    let secs = st.st_mtime;
    let nanos = u32::try_from(st.st_mtime_nsec).unwrap_or(0);
    DateTime::from_timestamp(secs, nanos).unwrap_or_default()
}

fn meta_of(location: Path, st: &Stat) -> ObjectMeta {
    let size = u64::try_from(st.st_size).unwrap_or(0);
    let micros = modified(st).timestamp_micros();
    ObjectMeta {
        location,
        last_modified: modified(st),
        size,
        // The scheme of `LocalFileSystem`.
        e_tag: Some(format!("\"{:x}-{:x}-{:x}\"", st.st_ino, micros, size)),
        version: None,
    }
}

/// The object path of entry `name` under `rel` (below the anchor), `None` for a name no object
/// path holds (a control character such as a newline): no read can name that file, so a listing
/// leaves it out instead of failing for every sibling.
fn child_path(base: &[String], rel: &[String], name: &str) -> Option<Path> {
    let joined = base
        .iter()
        .chain(rel)
        .map(String::as_str)
        .chain(std::iter::once(name))
        .collect::<Vec<_>>()
        .join("/");
    let parsed = Path::parse(&joined).ok();
    if parsed.is_none() {
        // Spark reads such a file (Hadoop's local file system opens it), so the omission is shown.
        tracing::warn!(directory = %base.iter().chain(rel).map(String::as_str).collect::<Vec<_>>().join("/"), name = ?name, "a file name no object path holds is left out of the listing");
    }
    parsed
}

/// How many times a listing re-reads a directory in which an entry vanished
/// between the read and its `lstat`.
pub(super) const SETTLE_PASSES: usize = 8;

/// Entries of the open directory `dir`: `(name, lstat)`.
///
/// An entry removed between the read of the names and its `lstat` is not
/// dropped quietly: the pass is repeated (up to [`SETTLE_PASSES`]), because
/// a quiet drop turns a replaced file into a file that never was. An
/// overwrite writes its new files before it removes the old ones, so the
/// pass that follows a vanished old file lists the new files too; skipping
/// the old file alone would list an overwritten table as empty. After the
/// last pass the entries that vanished are left out.
fn entries(dir: &OwnedFd) -> StoreResult<Vec<(String, Stat)>> {
    entries_with(dir, || {})
}

/// [`entries`], calling `between` after each read of the names and before
/// their `lstat`s (a test replaces files there).
fn entries_with(dir: &OwnedFd, mut between: impl FnMut()) -> StoreResult<Vec<(String, Stat)>> {
    let mut listing = Dir::read_from(dir).map_err(|e| io_err(e.into()))?;
    let mut out = Vec::new();
    for pass in 1..=SETTLE_PASSES {
        out.clear();
        let mut names = Vec::new();
        for entry in &mut listing {
            let entry = entry.map_err(|e| io_err(e.into()))?;
            let raw = entry.file_name().to_bytes();
            if raw == b"." || raw == b".." {
                continue;
            }
            // A name that is not UTF-8 cannot be an object path either: left out, as there.
            let Ok(name) = std::str::from_utf8(raw) else {
                tracing::warn!(name = ?String::from_utf8_lossy(raw), "a file name that is not UTF-8 is left out of the listing");
                continue;
            };
            names.push(name.to_owned());
        }
        between();
        let mut vanished = false;
        for name in names {
            match statat(dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => out.push((name, st)),
                Err(Errno::NOENT) => vanished = true,
                Err(e) => return Err(io_err(e.into())),
            }
        }
        if !vanished || pass == SETTLE_PASSES {
            break;
        }
        listing.rewind();
    }
    Ok(out)
}

impl BeneathStore {
    /// A readable descriptor of the directory `prefix`, or `None` when it
    /// does not exist or is not a directory.
    fn listing_dir(&self, prefix: &Path) -> StoreResult<Option<OwnedFd>> {
        let rel = self.rel(prefix)?;
        self.listing_rel(&rel, prefix)
    }

    /// As [`Self::listing_dir`] for the directory `rel` below the anchor;
    /// `prefix` names it in errors.
    fn listing_rel(&self, rel: &[String], prefix: &Path) -> StoreResult<Option<OwnedFd>> {
        let path_fd = match self.dir(rel, false) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => return Ok(None),
            // A file in place of the directory lists nothing; a link there
            // is a swap and refused.
            Err(Errno::NOTDIR) => {
                return match rel.split_last() {
                    Some((name, parent)) => match self
                        .dir(parent, false)
                        .and_then(|p| statat(&p, name.as_str(), AtFlags::SYMLINK_NOFOLLOW))
                    {
                        Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => {
                            Err(errno(prefix, Errno::LOOP))
                        }
                        Ok(_) | Err(Errno::NOENT | Errno::NOTDIR) => Ok(None),
                        Err(e) => Err(errno(prefix, e)),
                    },
                    None => Ok(None),
                };
            }
            Err(e) => return Err(errno(prefix, e)),
        };
        // Re-opening "." of an open directory resolves no name.
        openat(&path_fd, ".", LIST_FLAGS, Mode::empty())
            .map(Some)
            .map_err(|e| errno(prefix, e))
    }

    fn list_all(&self, prefix: &Path) -> StoreResult<Vec<ObjectMeta>> {
        Ok(self
            .walk(prefix, false)?
            .into_iter()
            .map(|e| e.meta)
            .collect())
    }

    fn list_one_level(&self, prefix: &Path) -> StoreResult<ListResult> {
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
            extensions: Default::default(),
        };
        let Some(dir) = self.listing_dir(prefix)? else {
            return Ok(result);
        };
        let rel = self.rel(prefix)?;
        for (name, st) in entries(&dir)? {
            let Some(at) = child_path(&self.inner.base, &rel, &name) else {
                continue;
            };
            if FileType::from_raw_mode(st.st_mode) == FileType::Directory {
                result.common_prefixes.push(at);
            } else if !is_staging(&name) {
                result.objects.push(meta_of(at, &st));
            }
        }
        Ok(result)
    }
}

impl super::staging::StagingSweep for BeneathStore {
    /// The walk of a listing (descriptor-relative, no link followed, below the anchor), deleting
    /// the staging files that `doomed` selects with `unlinkat` on the directory it read them in.
    fn sweep_staging(
        &self,
        dir: &Path,
        doomed: &super::staging::StagingDoomed<'_>,
    ) -> std::io::Result<()> {
        let other = |e: object_store::Error| std::io::Error::other(e.to_string());
        let mut failure = None;
        let mut pending = vec![self.rel(dir).map_err(other)?];
        while let Some(rel) = pending.pop() {
            let step = (|| -> StoreResult<()> {
                let Some(fd) = self.listing_rel(&rel, dir)? else {
                    return Ok(());
                };
                for (name, st) in entries(&fd)? {
                    let kind = FileType::from_raw_mode(st.st_mode);
                    if kind == FileType::Directory {
                        let mut sub = rel.clone();
                        sub.push(name);
                        pending.push(sub);
                    } else if kind == FileType::RegularFile
                        && is_staging(&name)
                        && doomed(&name, modified(&st))
                    {
                        match unlinkat(&fd, name.as_str(), AtFlags::empty()) {
                            Ok(()) | Err(Errno::NOENT) => {}
                            Err(e) => return Err(io_err(e.into())),
                        }
                    }
                }
                Ok(())
            })();
            if let Err(e) = step {
                failure.get_or_insert_with(|| other(e));
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

/// Opens the object `name` in `parent` for its bytes; `location` is for errors. No link is
/// followed, and only a regular file has a body (a directory is no object; a FIFO or a device
/// would block or never end). Non-blocking, so a FIFO is not waited on.
fn open_body(parent: &OwnedFd, name: &str, location: &Path) -> StoreResult<(File, Stat)> {
    let fd = openat(
        parent,
        name,
        OFlags::RDONLY
            .union(OFlags::NOFOLLOW)
            .union(OFlags::NONBLOCK)
            .union(OFlags::CLOEXEC),
        Mode::empty(),
    )
    .map_err(|e| match e {
        // A link (`ELOOP`, or `EMLINK` on some systems) is not read through.
        Errno::LOOP | Errno::MLINK => violation(location, "a link is not read through"),
        e => errno(location, e),
    })?;
    let st = rustix::fs::fstat(&fd).map_err(|e| errno(location, e))?;
    if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
        return Err(object_store::Error::NotFound {
            path: location.to_string(),
            source: Box::new(std::io::Error::other("not a regular file")),
        });
    }
    Ok((File::from(fd), st))
}

#[async_trait]
impl ObjectStore for BeneathStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        // `Create` publishes with a hard link, which fails if the name exists.
        let create = matches!(opts.mode, PutMode::Create);
        if !create && !matches!(opts.mode, PutMode::Overwrite) {
            return Err(object_store::Error::NotImplemented {
                operation: "put with a mode other than overwrite or create".to_owned(),
                implementer: STORE.to_owned(),
            });
        }
        let store = self.clone();
        let location = location.clone();
        blocking(move || {
            let (parent, name) = store.parent_and_name(&location, true)?;
            Staged::create(parent, name, location.clone())
                .map_err(|e| errno(&location, e))?
                .with_fsync(store.fsync)
                .put(&payload, create)
        })
        .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        let store = self.clone();
        let location = location.clone();
        blocking(move || {
            let (parent, name) = store.parent_and_name(&location, true)?;
            let staged =
                Staged::create(parent, name, location.clone()).map_err(|e| errno(&location, e))?;
            Ok(staged.with_fsync(store.fsync).into_upload())
        })
        .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let head = options.head;
        let range = options.range.clone();
        let store = self.clone();
        let location = location.clone();
        blocking(move || {
            let (parent, name) = store.parent_and_name(&location, false)?;
            // A head only needs the metadata: it is read without opening the file (no read
            // permission, no wait on a FIFO), and a link is an object of its own (its size is its
            // target path's length).
            if head {
                let st = statat(&parent, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|e| errno(&location, e))?;
                if FileType::from_raw_mode(st.st_mode) == FileType::Directory {
                    return Err(object_store::Error::NotFound {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("is a directory")),
                    });
                }
                let meta = meta_of(location.clone(), &st);
                options.check_preconditions(&meta)?;
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
                    range: 0..meta.size,
                    meta,
                    attributes: object_store::Attributes::default(),
                    extensions: Default::default(),
                });
            }
            // A body: one descriptor for the metadata, the preconditions and the bytes, so a
            // concurrent publish cannot pair the old file's metadata with the new bytes.
            let (mut file, st) = open_body(&parent, &name, &location)?;
            let meta = meta_of(location.clone(), &st);
            options.check_preconditions(&meta)?;
            let mut body = Vec::new();
            let span = if let Some(r) = range {
                let span = r
                    .as_range(meta.size)
                    .map_err(|e| object_store::Error::Generic {
                        store: STORE,
                        source: Box::new(e),
                    })?;
                let len = usize::try_from(span.end - span.start)
                    .map_err(|e| io_err(std::io::Error::other(e)))?;
                body.resize(len, 0);
                file.read_exact_at(&mut body, span.start).map_err(io_err)?;
                span
            } else {
                std::io::Read::read_to_end(&mut file, &mut body).map_err(io_err)?;
                0..body.len() as u64
            };
            let bytes = bytes::Bytes::from(body);
            Ok(GetResult {
                payload: GetResultPayload::Stream(
                    futures::stream::once(std::future::ready(Ok(bytes))).boxed(),
                ),
                range: span,
                meta,
                attributes: object_store::Attributes::default(),
                extensions: Default::default(),
            })
        })
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let store = self.clone();
        locations
            .then(move |location| {
                let store = store.clone();
                async move {
                    let location = location?;
                    blocking(move || {
                        let (parent, name) = store.parent_and_name(&location, false)?;
                        // A link is removed itself, never its target.
                        unlinkat(&parent, name.as_str(), AtFlags::empty())
                            .map_err(|e| errno(&location, e))?;
                        Ok(location)
                    })
                    .await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let store = self.clone();
        let prefix = match prefix.cloned().map_or_else(|| store.base_path(), Ok) {
            Ok(prefix) => prefix,
            Err(e) => return futures::stream::once(std::future::ready(Err(e))).boxed(),
        };
        futures::stream::once(async move { blocking(move || store.list_all(&prefix)).await })
            .flat_map(|r| match r {
                Ok(v) => futures::stream::iter(v.into_iter().map(Ok)).boxed(),
                Err(e) => futures::stream::once(std::future::ready(Err(e))).boxed(),
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let store = self.clone();
        let prefix = prefix.cloned().map_or_else(|| store.base_path(), Ok)?;
        blocking(move || store.list_one_level(&prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        let create = matches!(options.mode, CopyMode::Create);
        let store = self.clone();
        let (from, to) = (from.clone(), to.clone());
        blocking(move || {
            // The source first: a missing one leaves no directory of the target behind.
            let (parent, name) = store.parent_and_name(&from, false)?;
            let (mut source, _) = open_body(&parent, &name, &from)?;
            let (parent, name) = store.parent_and_name(&to, true)?;
            let staged = Staged::create(parent, name, to.clone())
                .map_err(|e| errno(&to, e))?
                .with_fsync(store.fsync);
            std::io::copy(&mut source, &mut &staged.file).map_err(io_err)?;
            staged.publish(create).map(|_| ())
        })
        .await
    }
}

/// A write in progress: a staging file held open next to its final name. Everything goes through
/// the two descriptors, so it ends in the directory it started in. Dropped before it is published,
/// it removes the staging file.
#[derive(Debug)]
pub(super) struct Staged {
    file: File,
    parent: OwnedFd,
    name: String,
    staging: String,
    location: Path,
    /// Published or aborted: later calls fail.
    done: AtomicBool,
    /// Whether the file and its name are on disk before the write completes.
    fsync: bool,
}

impl Staged {
    /// Creates the staging file of `name` in `parent`; `location` is for errors.
    pub(super) fn create(parent: OwnedFd, name: String, location: Path) -> Result<Self, Errno> {
        let (file, staging) = create_staging(&parent, &name)?;
        Ok(Self {
            file,
            parent,
            name,
            staging,
            location,
            done: AtomicBool::new(false),
            fsync: false,
        })
    }

    fn with_fsync(mut self, fsync: bool) -> Self {
        self.fsync = fsync;
        self
    }

    /// Writes `payload` whole and publishes it.
    pub(super) fn put(&self, payload: &PutPayload, create: bool) -> StoreResult<PutResult> {
        self.write_at(payload, 0)?;
        self.publish(create)
    }

    /// This write as a multipart upload that replaces an existing file.
    pub(super) fn into_upload(self) -> Box<dyn MultipartUpload> {
        Box::new(BeneathUpload {
            staged: Arc::new(self),
            offset: 0,
        })
    }

    fn write_at(&self, data: &PutPayload, at: u64) -> StoreResult<()> {
        if self.done.load(Ordering::SeqCst) {
            return Err(io_err(std::io::Error::other("the upload is finished")));
        }
        data.iter()
            .try_fold(at, |at, chunk| {
                self.file.write_all_at(chunk, at)?;
                Ok::<_, std::io::Error>(at.saturating_add(chunk.len() as u64))
            })
            .map(|_| ())
            .map_err(io_err)
    }

    /// Gives the file its final name within the held directory: fails if the name exists when
    /// `create` (a hard link), else replaces it.
    fn publish(&self, create: bool) -> StoreResult<PutResult> {
        if self.done.swap(true, Ordering::SeqCst) {
            return Err(io_err(std::io::Error::other("the upload is finished")));
        }
        // Before the name exists: a name that survives a power loss has all its bytes.
        if self.fsync
            && let Err(e) = self.file.sync_all()
        {
            let _ = self.unlink();
            return Err(io_err(e));
        }
        let (parent, staging, name) = (&self.parent, self.staging.as_str(), self.name.as_str());
        let e_tag = rustix::fs::fstat(&self.file)
            .ok()
            .and_then(|st| meta_of(self.location.clone(), &st).e_tag);
        let published = if create {
            linkat(parent, staging, parent, name, AtFlags::empty()).map_err(|e| match e {
                // The file system cannot make hard links: put-if-absent is unsupported here (the
                // commit protocol then falls back or refuses by its setting).
                Errno::PERM | Errno::OPNOTSUPP | Errno::NOSYS => {
                    object_store::Error::NotSupported {
                        source: Box::new(std::io::Error::from(e)),
                    }
                }
                e => errno(&self.location, e),
            })
        } else {
            renameat(parent, staging, parent, name).map_err(|e| errno(&self.location, e))
        };
        if published.is_err() || create {
            let _ = self.unlink();
        }
        if self.fsync && published.is_ok() {
            sync_dir(parent).map_err(|e| errno(&self.location, e))?;
        }
        published.map(|()| PutResult {
            e_tag,
            version: None,
            extensions: Default::default(),
        })
    }

    fn abort(&self) -> StoreResult<()> {
        if self.done.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        match self.unlink() {
            Ok(()) | Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(errno(&self.location, e)),
        }
    }

    fn unlink(&self) -> Result<(), Errno> {
        unlinkat(&self.parent, self.staging.as_str(), AtFlags::empty())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

/// A multipart upload: parts are written at their offsets of one staging file, renamed into place
/// on completion.
#[derive(Debug)]
struct BeneathUpload {
    staged: Arc<Staged>,
    offset: u64,
}

#[async_trait]
impl MultipartUpload for BeneathUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let at = self.offset;
        self.offset = self.offset.saturating_add(data.content_length() as u64);
        let staged = Arc::clone(&self.staged);
        async move { blocking(move || staged.write_at(&data, at)).await }.boxed()
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let staged = Arc::clone(&self.staged);
        blocking(move || staged.publish(false)).await
    }

    async fn abort(&mut self) -> StoreResult<()> {
        let staged = Arc::clone(&self.staged);
        blocking(move || staged.abort()).await
    }
}

mod tree;
pub use tree::{TreeEntry, TreeEntryKind};

#[cfg(test)]
mod tests;
