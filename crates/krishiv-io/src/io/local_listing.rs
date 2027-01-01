// SPDX-License-Identifier: Apache-2.0
//! The local store reads use: `LocalFileSystem`, with a listing that does not
//! lose a file replaced while it runs.
//!
//! `LocalFileSystem::list` reads a directory's names and then asks about each
//! one, and quietly skips a name that has gone by then. An overwrite writes its
//! new files before it deletes the old ones, so a reader whose names held only
//! the old files, and whose questions came after the overwrite finished, lists
//! nothing: an overwritten table reads as empty, with no error. Here a pass in
//! which an entry vanished is repeated, as in [`super::beneath`]: the pass that
//! follows a vanished old file lists the new files too.
//!
//! An entry can also go before its directory is read, as when an overwrite adds
//! a partition after the root was read and then empties an old one, and then no
//! question fails. So a pass also compares each directory's modification time
//! from before its names were read with the one after the walk, and is repeated
//! if one moved. Before Linux 6.13 that time moves with the timer tick, so a
//! change in the tick of the first stat can pass unseen. A directory that only
//! ever gains files can keep moving: after the last pass it is answered, where a
//! vanished entry is an error.
//!
//! A listing is known only when its last pass ends, so it answers all at once:
//! register this store with [`super::IoScheduler::register_whole_listing_store`].

use std::fmt;
use std::fs::Metadata;
use std::io::ErrorKind;
use std::ops::Range;
use std::os::unix::fs::MetadataExt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::{BoxStream, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions, Result as StoreResult,
};

use rustix::io::Errno;

use super::beneath::SETTLE_PASSES;
use super::confined::Roots;
use super::staging::is_staging;

pub(super) const STORE: &str = "SettledLocalFileSystem";

/// `LocalFileSystem` rooted at `/`, but for [`ObjectStore::list`] and for a file whose name ends in
/// `#<digits>`, which `LocalFileSystem` refuses and Spark reads: it is listed, read and deleted.
#[derive(Clone, Debug, Default)]
pub struct SettledLocalFileSystem {
    inner: LocalFileSystem,
    /// Server-mode confinement (ADR 0046 §3a): every read, listing, write and delete goes through
    /// these.
    roots: Option<Roots>,
}

impl SettledLocalFileSystem {
    /// A store over the whole file system.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A store whose reads, listings, writes and deletes stay in `roots` (canonical directories, as
    /// `std::fs::canonicalize` gives them). A path is resolved, checked and then opened with no
    /// link followed, so the file read is the file checked, and a file is written in the directory
    /// checked; links inside the roots work, and
    /// anything outside them fails with `PermissionDenied`. Copies and renames are not offered.
    #[must_use]
    pub fn confined(roots: Vec<PathBuf>) -> Self {
        Self {
            inner: LocalFileSystem::default(),
            roots: Some(Roots::new(roots)),
        }
    }

    /// The same store without the directory `dir` (canonical), which holds files of the server itself: confined as
    /// [`Self::confined`] says, to its roots or else to the whole file system, and `dir` counts as outside. A
    /// listing passes over `dir` itself and refuses a link into it.
    #[must_use]
    pub fn keeping_out(mut self, dir: PathBuf) -> Self {
        let roots = self.roots.take();
        let roots = roots.unwrap_or_else(|| Roots::new(vec![PathBuf::from("/")]));
        self.roots = Some(roots.keeping_out(dir));
        self
    }
}

impl fmt::Display for SettledLocalFileSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

pub(super) fn io_err(e: std::io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: STORE,
        source: Box::new(e),
    }
}

/// The identity of a directory, to find a link back to one above it.
pub(super) fn id_of(m: &Metadata) -> (u64, u64) {
    (m.dev(), m.ino())
}

/// What `LocalFileSystem` says about a file at `location`, ETag included: a
/// conditional read compares it with the one a read of the file answers.
pub(super) fn meta_of(location: Path, m: &Metadata) -> ObjectMeta {
    let modified = m.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    meta_from(location, m.ino(), modified, m.len())
}

/// [`meta_of`] from the parts of a file's status.
pub(super) fn meta_from(location: Path, ino: u64, modified: SystemTime, len: u64) -> ObjectMeta {
    let micros = modified
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    ObjectMeta {
        location,
        last_modified: DateTime::<Utc>::from(modified),
        size: len,
        e_tag: Some(format!("\"{ino:x}-{micros:x}-{len:x}\"")),
        version: None,
    }
}

/// What one pass of [`walk_with`] saw.
#[derive(Default)]
pub(super) struct Pass {
    /// An entry vanished between the read of the names and its question.
    pub(super) vanished: bool,
    /// A directory is not as it was before its names were read.
    pub(super) moved: bool,
}

/// What tells that a directory changed.
pub(super) fn version_of(m: &Metadata) -> (u64, i64, i64) {
    (m.ino(), m.mtime(), m.mtime_nsec())
}

/// An entry that was there is not: the file or a directory on its path went.
pub(super) fn gone(e: &std::io::Error) -> bool {
    matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
        || e.raw_os_error() == Some(Errno::STALE.raw_os_error())
}

/// The files below `root`, following links, with no staging file. `between`
/// runs after the read of each directory's names and before the questions
/// about them (a test replaces files there).
///
/// # Errors
/// An entry still vanished in the last pass: what it found may be short of
/// every file, even empty, so it is not an answer. The error is one the
/// scheduler retries after a wait. `cancelled` ends the walk with an error too.
fn walk_with(
    root: &FsPath,
    cancelled: &AtomicBool,
    mut between: impl FnMut(),
) -> StoreResult<Vec<ObjectMeta>> {
    let mut out = Vec::new();
    let mut vanished = false;
    for _ in 0..SETTLE_PASSES {
        out.clear();
        let pass = walk_once(root, cancelled, &mut between, &mut out)?;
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

/// One pass of [`walk_with`]. Asks what `LocalFileSystem` asks, and answers
/// alike: a link to nothing is no file, a file that cannot be asked about is
/// left out, and a directory that cannot be read is an error.
fn walk_once(
    root: &FsPath,
    cancelled: &AtomicBool,
    between: &mut impl FnMut(),
    out: &mut Vec<ObjectMeta>,
) -> StoreResult<Pass> {
    let mut pass = Pass::default();
    let root_meta = match std::fs::metadata(root) {
        Ok(m) => m,
        // A prefix with nothing below it lists nothing.
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(pass),
        Err(e) => return Err(io_err(e)),
    };
    if !root_meta.is_dir() {
        return Ok(pass);
    }
    let mut read = Vec::new();
    // A directory still to read, its version, and the directories above it
    // and itself.
    let mut pending = vec![(
        root.to_owned(),
        version_of(&root_meta),
        vec![id_of(&root_meta)],
    )];
    while let Some((dir, version, above)) = pending.pop() {
        let reader = match std::fs::read_dir(&dir) {
            Ok(reader) => reader,
            Err(e) if gone(&e) => {
                pass.vanished |= dir != root;
                continue;
            }
            Err(e) => return Err(io_err(e)),
        };
        let mut names = Vec::new();
        for entry in reader {
            match entry.and_then(|e| Ok((e.path(), e.file_type()?))) {
                Ok(name) => names.push(name),
                Err(e) if gone(&e) => pass.vanished = true,
                Err(e) => return Err(io_err(e)),
            }
        }
        read.push((dir, version));
        between();
        for (path, file_type) in names {
            if cancelled.load(Ordering::Relaxed) {
                return Err(io_err(std::io::Error::other("the listing was dropped")));
            }
            let staging = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(is_staging);
            // A staging file is renamed at any moment, and is not listed.
            if staging && file_type.is_file() {
                continue;
            }
            let m = match std::fs::metadata(&path) {
                Ok(m) => m,
                Err(e) if file_type.is_symlink() => {
                    if e.kind() != ErrorKind::NotFound {
                        return Err(io_err(e));
                    }
                    // A link to nothing was never a file; a removed link was.
                    pass.vanished |= std::fs::symlink_metadata(&path).is_err();
                    continue;
                }
                Err(e) if gone(&e) => {
                    pass.vanished = true;
                    continue;
                }
                Err(e) if file_type.is_dir() => return Err(io_err(e)),
                Err(_) => continue,
            };
            if m.is_dir() {
                if file_type.is_symlink() && above.contains(&id_of(&m)) {
                    return Err(io_err(std::io::Error::other(format!(
                        "a link back to a directory above it at {}",
                        path.display()
                    ))));
                }
                let mut below = above.clone();
                below.push(id_of(&m));
                pending.push((path, version_of(&m), below));
            } else if m.is_file() && !staging {
                let location = Path::from_absolute_path(&path)
                    .map_err(|source| object_store::Error::InvalidPath { source })?;
                out.push(meta_of(location, &m));
            }
        }
    }
    pass.moved = read
        .iter()
        .any(|(dir, version)| std::fs::metadata(dir).map_or(true, |m| version_of(&m) != *version));
    Ok(pass)
}

/// Tells a walk on a blocking thread that nobody waits for it any more.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// `len` bytes of `file` from `start`, read into a buffer that is never zeroed first. `None`
/// when the file ends before them or a read fails.
///
/// One positional read asks for the whole range. `Read::read_to_end` on a `Take` asks for
/// 8,192 bytes and then for the rest: two reads in a row on one descriptor, which the kernel
/// takes for a sequential scan of the file, so it reads on past the end of the range (on a
/// cold TPC-H SF10 q04, 732 MB from the disk for the 377 MB the scan asked for).
pub(super) fn read_range_uninit(
    file: &std::fs::File,
    start: u64,
    len: usize,
) -> Option<bytes::Bytes> {
    let mut buf = Vec::with_capacity(len);
    while buf.len() < len {
        let at = start.checked_add(u64::try_from(buf.len()).ok()?)?;
        match rustix::io::pread(file, rustix::buffer::spare_capacity(&mut buf), at) {
            // The file ends inside the range.
            Ok(0) => return None,
            Ok(_) | Err(Errno::INTR) => {}
            Err(_) => return None,
        }
    }
    // A buffer with more room than was asked for can take bytes past the range.
    buf.truncate(len);
    Some(bytes::Bytes::from(buf))
}

/// Tells the kernel that reads of `file` are not a sequential scan when the longest range to
/// be read from it is short enough for that to pay.
///
/// Without the advice the kernel reads ahead past the end of a range of more than its
/// read-ahead window: a single read of a 1.1 MB column chunk pulls about 0.9 MB more from the
/// disk (cold TPC-H SF10 q01: 969 MB for the 534 MB asked). The bytes after a range belong to
/// columns the query does not read. The advice changes no result and a kernel or file system
/// that refuses it is not an error.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn advise_no_read_ahead(file: &std::fs::File, longest: u64) {
    /// The longest range, in bytes, read without kernel read-ahead.
    ///
    /// Read-ahead past a range costs about 0.5 MB of disk reads a range whatever its length:
    /// a third of the bytes on 1 MB ranges, 3% on 16 MB ones. Against that, a read with the
    /// advice is served in smaller requests. Replaying cold reads of a 2.2 GB file on an NVMe
    /// array, ranges up to 8 MB were as fast or faster with it (1 MB ranges 0.32 s against
    /// 0.47 s), 32 MB ranges 5% slower and 128 MB ranges 15% slower.
    const MAX_RANGE: u64 = 8 << 20;
    if longest <= MAX_RANGE {
        // An error here leaves the default read-ahead, which only costs disk reads.
        _ = rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::Random);
    }
}

/// Other systems keep their default read-ahead.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(super) fn advise_no_read_ahead(_file: &std::fs::File, _longest: u64) {}

/// Opens `path` for range reads of at most `longest` bytes each.
fn open_for_ranges(path: &FsPath, longest: u64) -> Option<std::fs::File> {
    let file = std::fs::File::open(path).ok()?;
    advise_no_read_ahead(&file, longest);
    Some(file)
}

/// The bytes of `ranges` of the file at `path`, each read into a buffer that is never zeroed
/// first. `None` when any range cannot be read in full, so the caller can take the slow path
/// that reports why.
///
/// The longest range decides the read-ahead advice for the whole batch: one range over the bound
/// leaves the kernel's default read-ahead on for every range of that call.
fn read_ranges_uninit(path: &FsPath, ranges: &[Range<u64>]) -> Option<Vec<bytes::Bytes>> {
    read_ranges_of(&std::fs::File::open(path).ok()?, ranges)
}

/// [`read_ranges_uninit`] of an open file.
pub(super) fn read_ranges_of(
    file: &std::fs::File,
    ranges: &[Range<u64>],
) -> Option<Vec<bytes::Bytes>> {
    let longest = ranges
        .iter()
        .map(|r| r.end.saturating_sub(r.start))
        .max()
        .unwrap_or(0);
    advise_no_read_ahead(file, longest);
    let mut out = Vec::with_capacity(ranges.len());
    for r in ranges {
        let len = usize::try_from(r.end.checked_sub(r.start)?).ok()?;
        out.push(read_range_uninit(file, r.start, len)?);
    }
    Some(out)
}

/// A failure on the file at `path`: a missing one is `NotFound`, as `LocalFileSystem` answers.
fn io_err_at(path: &FsPath, e: std::io::Error) -> object_store::Error {
    if e.kind() == ErrorKind::NotFound {
        object_store::Error::NotFound {
            path: path.display().to_string(),
            source: Box::new(e),
        }
    } else {
        io_err(e)
    }
}

/// `LocalFileSystem::get_opts` of the file at `path`.
fn get_at(path: PathBuf, location: Path, options: &GetOptions) -> StoreResult<GetResult> {
    let file = std::fs::File::open(&path).map_err(|e| io_err_at(&path, e))?;
    let md = file.metadata().map_err(io_err)?;
    if md.is_dir() {
        // A directory is no object.
        return Err(object_store::Error::NotFound {
            path: path.display().to_string(),
            source: Box::new(std::io::Error::from(ErrorKind::IsADirectory)),
        });
    }
    let meta = meta_of(location, &md);
    options.check_preconditions(&meta)?;
    let range = match &options.range {
        Some(r) => r
            .as_range(meta.size)
            .map_err(|source| object_store::Error::Generic {
                store: STORE,
                source: Box::new(source),
            })?,
        None => 0..meta.size,
    };
    Ok(GetResult {
        payload: GetResultPayload::File(file, path),
        meta,
        range,
        attributes: object_store::Attributes::default(),
        extensions: object_store::Extensions::default(),
    })
}

/// The answer to an operation a confined store does not offer.
fn not_confined(operation: &str) -> object_store::Error {
    object_store::Error::NotSupported {
        source: format!("a local store with allowed roots has no {operation}").into(),
    }
}

/// `work` on the blocking pool, or inline when there is no Tokio runtime.
async fn on_blocking<T: Send + 'static>(
    work: impl FnOnce() -> StoreResult<T> + Send + 'static,
) -> StoreResult<T> {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => runtime.spawn_blocking(work).await.unwrap_or_else(|source| {
            Err(object_store::Error::Generic {
                store: STORE,
                source: Box::new(source),
            })
        }),
        Err(_) => work(),
    }
}

/// [`on_blocking`] for work whose every failure means `None`.
async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Option<T> + Send + 'static,
) -> Option<T> {
    on_blocking(move || Ok(work())).await.ok().flatten()
}

impl SettledLocalFileSystem {
    /// The path of `location` when `LocalFileSystem` refuses its name (`<name>#<digits>`, its own
    /// staging names) and the file is data to us.
    fn refused_data_path(&self, location: &Path) -> Option<PathBuf> {
        if is_staging(location.filename()?) || self.inner.path_to_filesystem(location).is_ok() {
            return None;
        }
        // Through a child, which is not refused.
        let child = self
            .inner
            .path_to_filesystem(&location.clone().join("child"))
            .ok()?;
        child.parent().map(FsPath::to_owned)
    }

    /// The path of the file at `location`.
    fn data_path(&self, location: &Path) -> Option<PathBuf> {
        match self.inner.path_to_filesystem(location) {
            Ok(path) => Some(path),
            Err(_) => self.refused_data_path(location),
        }
    }

    /// The path of `location` for a confined read, or the error that names why it has none.
    fn confined_path(&self, location: &Path) -> StoreResult<PathBuf> {
        match self.data_path(location) {
            Some(path) => Ok(path),
            None => self.inner.path_to_filesystem(location),
        }
    }

    /// The directory `prefix` names. Through a child: `path_to_filesystem` refuses a path whose
    /// last segment reads like a staging file, and a directory may be so named.
    fn dir_path(&self, prefix: Option<&Path>) -> StoreResult<PathBuf> {
        let child = prefix.cloned().unwrap_or_default().join("child");
        let child = self.inner.path_to_filesystem(&child)?;
        Ok(child.parent().map_or_else(PathBuf::new, FsPath::to_owned))
    }

    /// `ranges` one at a time, for the error of the one that cannot be read.
    async fn ranges_one_by_one(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> StoreResult<Vec<bytes::Bytes>> {
        let mut out = Vec::with_capacity(ranges.len());
        for range in ranges {
            let bytes = self.get_range(location, range.clone()).await?;
            if u64::try_from(bytes.len()).ok() != range.end.checked_sub(range.start) {
                return Err(io_err(std::io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("the range {range:?} of {location} is past the end of the file"),
                )));
            }
            out.push(bytes);
        }
        Ok(out)
    }

    /// The answer to a `get_opts` that asks for one non-empty bounded range, or `None` when the
    /// inner store should answer (a head, a version, a suffix or open range, a failed
    /// precondition, a range past the end, any I/O error). The file is opened once: the
    /// metadata the preconditions are checked against and the bytes come from the same
    /// descriptor, so a file renamed over in between cannot give old metadata with new bytes.
    async fn bounded_range_fast_path(
        &self,
        location: &Path,
        options: &GetOptions,
    ) -> Option<GetResult> {
        use object_store::GetRange;
        let Some(GetRange::Bounded(range)) = options.range.clone() else {
            return None;
        };
        if options.head || options.version.is_some() || range.start >= range.end {
            return None;
        }
        let path = self.data_path(location)?;
        let location = location.clone();
        let options = options.clone();
        let wanted = range.clone();
        let (meta, bytes) = run_blocking(move || {
            let file = open_for_ranges(&path, wanted.end.saturating_sub(wanted.start))?;
            let md = file.metadata().ok()?;
            if !md.is_file() {
                return None;
            }
            let meta = meta_of(location, &md);
            options.check_preconditions(&meta).ok()?;
            if wanted.end > meta.size {
                return None;
            }
            let len = usize::try_from(wanted.end - wanted.start).ok()?;
            Some((meta, read_range_uninit(&file, wanted.start, len)?))
        })
        .await?;
        Some(GetResult {
            payload: GetResultPayload::Stream(
                futures::stream::once(std::future::ready(Ok(bytes))).boxed(),
            ),
            meta,
            range,
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }
}

impl super::staging::StagingSweep for SettledLocalFileSystem {
    /// Walks the directory by name with no link followed below it; with `roots`, through them.
    fn sweep_staging(
        &self,
        dir: &Path,
        doomed: &super::staging::StagingDoomed<'_>,
    ) -> std::io::Result<()> {
        let root = self
            .inner
            .path_to_filesystem(dir)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        if let Some(roots) = &self.roots {
            return roots.sweep(&root, doomed, &mut || {});
        }
        let mut failure = None;
        let mut pending = vec![root];
        while let Some(dir) = pending.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(e) if gone(&e) => continue,
                Err(e) => {
                    failure.get_or_insert(e);
                    continue;
                }
            };
            for entry in entries {
                let step = entry.and_then(|entry| {
                    let kind = entry.file_type()?;
                    let name = entry.file_name();
                    if kind.is_dir() {
                        pending.push(entry.path());
                    } else if kind.is_file()
                        && let Some(name) = name.to_str()
                        && is_staging(name)
                    {
                        let modified = entry.metadata()?.modified()?;
                        if doomed(name, DateTime::<Utc>::from(modified)) {
                            std::fs::remove_file(entry.path())?;
                        }
                    }
                    Ok(())
                });
                match step {
                    Err(e) if !gone(&e) => {
                        failure.get_or_insert(e);
                    }
                    _ => {}
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[async_trait]
impl ObjectStore for SettledLocalFileSystem {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        if let Some(roots) = self.roots.clone() {
            let create = match opts.mode {
                PutMode::Create => true,
                PutMode::Overwrite => false,
                PutMode::Update(_) => return Err(not_confined("put with a version")),
            };
            if !opts.attributes.is_empty() {
                return Err(not_confined("put with attributes"));
            }
            let path = self.inner.path_to_filesystem(location)?;
            let location = location.clone();
            return on_blocking(move || roots.put(&path, &location, &payload, create, &mut || {}))
                .await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        if let Some(roots) = self.roots.clone() {
            if !opts.attributes.is_empty() {
                return Err(not_confined("put with attributes"));
            }
            let path = self.inner.path_to_filesystem(location)?;
            let location = location.clone();
            return on_blocking(move || roots.upload(&path, &location, &mut || {})).await;
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        // Nothing of a confined read is answered by the inner store, which would open the path
        // again.
        if let Some(roots) = self.roots.clone() {
            let path = self.confined_path(location)?;
            let location = location.clone();
            return on_blocking(move || roots.get(&path, &location, &options, &mut || {})).await;
        }
        // A scan reads its bytes through here (`IoContext::get_one`, the block cache), not
        // through `get_ranges`: serve a plain bounded range from a buffer that is never zeroed.
        // Anything else (a failed precondition, a suffix or open range, an empty range, a head, a
        // version, a range past the end, an I/O error) goes to the inner store, which answers it as always.
        if let Some(r) = self.bounded_range_fast_path(location, &options).await {
            return Ok(r);
        }
        if let Some(path) = self.refused_data_path(location) {
            let location = location.clone();
            return on_blocking(move || get_at(path, location, &options)).await;
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> StoreResult<Vec<bytes::Bytes>> {
        if let Some(roots) = self.roots.clone() {
            let path = self.confined_path(location)?;
            let (at, wanted) = (location.clone(), ranges.to_vec());
            let read =
                on_blocking(move || roots.get_ranges(&path, &at, &wanted, &mut || {})).await?;
            return match read {
                Some(read) => Ok(read),
                None => self.ranges_one_by_one(location, ranges).await,
            };
        }
        // `LocalFileSystem` zero-fills a buffer for every range it reads (a memset of every byte
        // fetched, on the blocking pool). Read into spare capacity instead; any surprise (a
        // missing file, a range past the end, an I/O error) goes to the inner store, which
        // names it the way every caller already expects.
        if let Some(path) = self.data_path(location) {
            let wanted = ranges.to_vec();
            if let Some(read) = run_blocking(move || read_ranges_uninit(&path, &wanted)).await {
                return Ok(read);
            }
        }
        if self.refused_data_path(location).is_some() {
            return self.ranges_one_by_one(location, ranges).await;
        }
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let store = self.clone();
        locations
            .map(move |location| {
                let store = store.clone();
                async move {
                    let location = location?;
                    if let Some(roots) = store.roots.clone() {
                        let path = store.confined_path(&location)?;
                        let at = location.clone();
                        on_blocking(move || roots.remove_file(&path, &at, &mut || {})).await?;
                        return Ok(location);
                    }
                    match store.refused_data_path(&location) {
                        Some(path) => {
                            on_blocking(move || {
                                std::fs::remove_file(&path).map_err(|e| io_err_at(&path, e))
                            })
                            .await?;
                        }
                        None => store.inner.delete(&location).await?,
                    }
                    Ok(location)
                }
            })
            // As many at once as `LocalFileSystem` deletes.
            .buffered(10)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let root = match self.dir_path(prefix) {
            Ok(root) => root,
            Err(e) => return futures::stream::once(std::future::ready(Err(e))).boxed(),
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(Arc::clone(&cancelled));
        let roots = self.roots.clone();
        let walk = move || match &roots {
            Some(roots) => roots.list(&root, &cancelled, &mut || {}),
            None => walk_with(&root, &cancelled, || {}),
        };
        futures::stream::once(async move {
            let _guard = guard;
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => runtime.spawn_blocking(walk).await.unwrap_or_else(|source| {
                    Err(object_store::Error::Generic {
                        store: STORE,
                        source: Box::new(source),
                    })
                }),
                Err(_) => walk(),
            }
        })
        .flat_map(|r| match r {
            Ok(v) => futures::stream::iter(v.into_iter().map(Ok)).boxed(),
            Err(e) => futures::stream::once(std::future::ready(Err(e))).boxed(),
        })
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        if self.roots.is_none() {
            return self.inner.list_with_offset(prefix, offset);
        }
        let offset = offset.clone();
        self.list(prefix)
            .filter(move |m| std::future::ready(m.as_ref().map_or(true, |m| m.location > offset)))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let Some(roots) = self.roots.clone() else {
            return self.inner.list_with_delimiter(prefix).await;
        };
        let root = self.dir_path(prefix)?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let _guard = CancelOnDrop(Arc::clone(&cancelled));
        let level = on_blocking(move || roots.list_level(&root, &cancelled, &mut || {})).await?;
        Ok(ListResult {
            common_prefixes: level.dirs,
            objects: level.files,
            extensions: object_store::Extensions::default(),
        })
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        if self.roots.is_some() {
            return Err(not_confined("copy"));
        }
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> StoreResult<()> {
        if self.roots.is_some() {
            return Err(not_confined("rename"));
        }
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, TryStreamExt};

    fn names(dir: &FsPath, between: impl FnMut()) -> Vec<String> {
        let mut out: Vec<String> = walk_with(dir, &AtomicBool::new(false), between)
            .unwrap()
            .into_iter()
            .map(|m| m.location.filename().unwrap().to_owned())
            .collect();
        out.sort();
        out
    }

    #[test]
    fn a_file_replaced_during_a_listing_is_replaced_in_it() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("old"), b"1").unwrap();
        let mut calls = 0;
        let listed = names(tmp.path(), || {
            calls += 1;
            if tmp.path().join("old").exists() {
                std::fs::write(tmp.path().join("new"), b"2").unwrap();
                std::fs::remove_file(tmp.path().join("old")).unwrap();
            }
        });
        assert_eq!(listed, ["new"]);
        assert_eq!(calls, 2);
    }

    #[test]
    fn a_partition_directory_replaced_during_a_listing_is_replaced_in_it() {
        let tmp = tempfile::tempdir().unwrap();
        let old = tmp.path().join("a=1");
        std::fs::create_dir(&old).unwrap();
        std::fs::write(old.join("f"), b"1").unwrap();
        let listed = names(tmp.path(), || {
            if old.exists() {
                std::fs::remove_dir_all(&old).unwrap();
                std::fs::create_dir(tmp.path().join("a=2")).unwrap();
                std::fs::write(tmp.path().join("a=2/g"), b"2").unwrap();
            }
        });
        assert_eq!(listed, ["g"]);
    }

    #[test]
    fn a_quiet_listing_reads_the_directory_once() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        let mut calls = 0;
        assert_eq!(names(tmp.path(), || calls += 1), ["a"]);
        assert_eq!(calls, 1);
    }

    /// Lets a writer's change show in a directory's time: in the timer tick of
    /// the stat before it, a kernel before 6.13 would not move it.
    fn after_a_tick() {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    #[test]
    fn a_partition_emptied_for_a_new_one_is_listed_again() {
        // An overwrite creates `a=2/new` and deletes `a=1/old` after the names
        // of the root are read: `a=1` is there, with nothing in it.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("a=1")).unwrap();
        std::fs::write(tmp.path().join("a=1/old"), b"1").unwrap();
        let listed = names(tmp.path(), || {
            if tmp.path().join("a=1/old").exists() {
                after_a_tick();
                std::fs::create_dir(tmp.path().join("a=2")).unwrap();
                std::fs::write(tmp.path().join("a=2/new"), b"2").unwrap();
                std::fs::remove_file(tmp.path().join("a=1/old")).unwrap();
            }
        });
        assert_eq!(listed, ["new"]);
    }

    #[test]
    fn an_old_file_gone_before_its_partition_is_read_is_not_a_short_listing() {
        // `a=1` is read after `old1` went, so no question fails: the time of
        // the root, which gained `a=3`, tells.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("a=1")).unwrap();
        std::fs::create_dir(tmp.path().join("a=2")).unwrap();
        std::fs::write(tmp.path().join("a=1/old1"), b"1").unwrap();
        std::fs::write(tmp.path().join("a=1/old2"), b"1").unwrap();
        std::fs::write(tmp.path().join("a=2/old3"), b"1").unwrap();
        let listed = names(tmp.path(), || {
            if tmp.path().join("a=1/old1").exists() {
                after_a_tick();
                std::fs::create_dir(tmp.path().join("a=3")).unwrap();
                std::fs::write(tmp.path().join("a=3/new"), b"2").unwrap();
                std::fs::remove_file(tmp.path().join("a=1/old1")).unwrap();
            }
        });
        assert_eq!(listed, ["new", "old2", "old3"]);
    }

    #[test]
    fn a_link_removed_during_a_listing_is_replaced_in_it() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        std::fs::write(target.path().join("t"), b"1").unwrap();
        let old = tmp.path().join("old");
        std::os::unix::fs::symlink(target.path().join("t"), &old).unwrap();
        let listed = names(tmp.path(), || {
            if old.symlink_metadata().is_ok() {
                std::fs::write(tmp.path().join("new"), b"2").unwrap();
                std::fs::remove_file(&old).unwrap();
            }
        });
        assert_eq!(listed, ["new"]);
    }

    #[test]
    fn an_empty_directory_is_no_reason_to_list_again() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("a=1")).unwrap();
        std::fs::write(tmp.path().join("f"), b"1").unwrap();
        let mut calls = 0;
        assert_eq!(names(tmp.path(), || calls += 1), ["f"]);
        assert_eq!(calls, 2);
    }

    #[test]
    fn a_file_growing_during_a_listing_is_no_reason_to_list_again() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("f"), b"1").unwrap();
        let mut calls = 0;
        let listed = names(tmp.path(), || {
            calls += 1;
            after_a_tick();
            std::fs::write(tmp.path().join("f"), b"12").unwrap();
        });
        assert_eq!(listed, ["f"]);
        assert_eq!(calls, 1);
    }

    #[test]
    fn a_directory_that_keeps_gaining_files_is_answered() {
        // A writer publishes a file and starts the next on every pass: no
        // data file went, and a staging file is not asked about.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".part-0#1"), b"1").unwrap();
        let mut n = 0;
        let listed = names(tmp.path(), || {
            after_a_tick();
            std::fs::rename(
                tmp.path().join(format!(".part-{n}#1")),
                tmp.path().join(format!("part-{n}")),
            )
            .unwrap();
            n += 1;
            std::fs::write(tmp.path().join(format!(".part-{n}#1")), b"1").unwrap();
        });
        assert_eq!(n, SETTLE_PASSES);
        assert_eq!(listed.len(), SETTLE_PASSES - 1, "{listed:?}");
    }

    #[test]
    fn files_that_keep_vanishing_are_an_error_the_scheduler_retries() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("f0"), b"1").unwrap();
        let mut n = 0;
        let e = walk_with(tmp.path(), &AtomicBool::new(false), || {
            std::fs::write(tmp.path().join(format!("f{}", n + 1)), b"1").unwrap();
            std::fs::remove_file(tmp.path().join(format!("f{n}"))).unwrap();
            n += 1;
        })
        .unwrap_err();
        assert_eq!(n, SETTLE_PASSES);
        assert!(e.to_string().contains("kept vanishing"), "{e}");
        assert!(super::super::transient(&e).is_some(), "{e}");
    }

    #[test]
    fn a_dropped_listing_stops() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        drop(CancelOnDrop(Arc::clone(&cancelled)));
        let e = walk_with(tmp.path(), &cancelled, || {}).unwrap_err();
        assert!(e.to_string().contains("dropped"), "{e}");
    }

    #[test]
    fn a_link_through_a_file_is_an_error_as_there() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("f"), b"1").unwrap();
        std::os::unix::fs::symlink(tmp.path().join("f/x"), tmp.path().join("l")).unwrap();
        walk_with(tmp.path(), &AtomicBool::new(false), || {}).unwrap_err();
    }

    #[test]
    fn an_entry_that_cannot_be_asked_about_is_as_there() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let shut = tmp.path().join("shut");
        std::fs::create_dir(&shut).unwrap();
        std::fs::write(shut.join("f"), b"1").unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        let mode = |mode| {
            std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(0o444);
        // Permissions don't stop root, which runs some containers.
        if std::fs::metadata(shut.join("f")).is_ok() {
            mode(0o755);
            return;
        }
        // A file is left out.
        let listed = names(tmp.path(), || {});
        mode(0o755);
        assert_eq!(listed, ["a"]);
        // A directory is an error.
        std::fs::create_dir(shut.join("sub")).unwrap();
        mode(0o444);
        let walked = walk_with(tmp.path(), &AtomicBool::new(false), || {});
        mode(0o755);
        walked.unwrap_err();
    }

    #[tokio::test]
    async fn a_directory_named_like_a_staging_file_is_listed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("events#2024");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("a"), b"1").unwrap();
        let prefix = Path::from_absolute_path(&dir).unwrap();
        let listed: Vec<ObjectMeta> = SettledLocalFileSystem::new()
            .list(Some(&prefix))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
    }

    #[test]
    fn a_link_to_nothing_is_no_reason_to_list_again() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        std::os::unix::fs::symlink(tmp.path().join("none"), tmp.path().join("broken")).unwrap();
        let mut calls = 0;
        assert_eq!(names(tmp.path(), || calls += 1), ["a"]);
        assert_eq!(calls, 1);
    }

    #[test]
    fn a_link_back_up_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("d")).unwrap();
        std::os::unix::fs::symlink(tmp.path(), tmp.path().join("d/up")).unwrap();
        let e = walk_with(tmp.path(), &AtomicBool::new(false), || {}).unwrap_err();
        assert!(e.to_string().contains("a link back"), "{e}");
    }

    #[test]
    fn the_root_as_a_file_or_missing_lists_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        let mut calls = 0;
        assert!(names(&tmp.path().join("a"), || calls += 1).is_empty());
        assert!(names(&tmp.path().join("none"), || calls += 1).is_empty());
        assert_eq!(calls, 0);
    }

    /// Everything else a listing says is what `LocalFileSystem` says.
    #[tokio::test]
    async fn a_listing_answers_as_local_file_system_does() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("a=1 x/b%20c")).unwrap();
        std::fs::create_dir(root.join("linked")).unwrap();
        std::fs::write(root.join("plain.parquet"), b"12").unwrap();
        std::fs::write(root.join("_SUCCESS"), b"").unwrap();
        std::fs::write(root.join("sp ace#é.csv"), b"1").unwrap();
        std::fs::write(root.join(".staging#1"), b"1").unwrap();
        std::fs::write(root.join("kept#x"), b"1").unwrap();
        std::fs::write(root.join("a=1 x/b%20c/f[1]"), b"123").unwrap();
        std::fs::write(root.join("linked/in"), b"1").unwrap();
        std::os::unix::fs::symlink(root.join("plain.parquet"), root.join("file-link")).unwrap();
        std::os::unix::fs::symlink(root.join("linked"), root.join("dir-link")).unwrap();
        std::os::unix::fs::symlink(root.join("none"), root.join("broken")).unwrap();
        let prefix = Path::from_absolute_path(root).unwrap();
        let settled = SettledLocalFileSystem::new();
        let plain = LocalFileSystem::new();
        let sorted = |mut v: Vec<ObjectMeta>| {
            v.sort_by(|a, b| a.location.cmp(&b.location));
            v
        };
        let ours = sorted(settled.list(Some(&prefix)).try_collect().await.unwrap());
        let theirs = sorted(plain.list(Some(&prefix)).try_collect().await.unwrap());
        assert_eq!(ours, theirs);
        assert_eq!(ours.len(), 8);
        // And a conditional read of a listed file takes the listing's tag.
        let plain_file = ours
            .iter()
            .find(|m| m.location.filename() == Some("plain.parquet"));
        let meta = plain_file.unwrap();
        assert_eq!(
            settled.head(&meta.location).await.unwrap().e_tag,
            meta.e_tag
        );
        // A missing prefix lists nothing, as a missing directory does there.
        let none = prefix.clone().join("none");
        let listed: Vec<ObjectMeta> = settled.list(Some(&none)).try_collect().await.unwrap();
        assert!(listed.is_empty());
        assert_eq!(settled.to_string(), plain.to_string());
    }

    /// A file whose name ends in `#<digits>` is listed, read and deleted as any other.
    #[tokio::test]
    async fn a_file_named_hash_digits_is_an_object() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("x#123");
        std::fs::write(&file, b"0123456789").unwrap();
        let prefix = Path::from_absolute_path(tmp.path()).unwrap();
        let store = SettledLocalFileSystem::new();
        let listed: Vec<ObjectMeta> = store.list(Some(&prefix)).try_collect().await.unwrap();
        let [meta] = &listed[..] else {
            panic!("{listed:?}")
        };
        let loc = &meta.location;
        assert_eq!(loc.filename(), Some("x#123"));
        assert_eq!(store.head(loc).await.unwrap(), *meta);
        let whole = store.get(loc).await.unwrap().bytes().await.unwrap();
        assert_eq!(&whole[..], b"0123456789");
        assert_eq!(&store.get_range(loc, 2..4).await.unwrap()[..], b"23");
        let many = store.get_ranges(loc, &[0..1, 8..10]).await.unwrap();
        assert_eq!(&many[1][..], b"89");
        // A range past the end: what `LocalFileSystem` answers for a plain name.
        std::fs::write(tmp.path().join("plain"), b"0123456789").unwrap();
        let plain = prefix.clone().join("plain");
        for range in [8..20, 30..40] {
            assert_eq!(
                store
                    .get_ranges(loc, std::slice::from_ref(&range))
                    .await
                    .ok(),
                store
                    .get_ranges(&plain, std::slice::from_ref(&range))
                    .await
                    .ok()
            );
            let opts = GetOptions {
                range: Some(range.into()),
                ..Default::default()
            };
            assert_eq!(
                store.get_opts(loc, opts.clone()).await.is_ok(),
                store.get_opts(&plain, opts).await.is_ok()
            );
        }
        let stale = GetOptions {
            if_match: Some("\"nope\"".to_owned()),
            ..Default::default()
        };
        assert!(matches!(
            store.get_opts(loc, stale).await,
            Err(object_store::Error::Precondition { .. })
        ));
        // A directory so named is no object, a missing file is not found.
        std::fs::create_dir(tmp.path().join("d#1")).unwrap();
        for name in ["d#1", "none#1"] {
            assert!(matches!(
                store.head(&prefix.clone().join(name)).await,
                Err(object_store::Error::NotFound { .. })
            ));
        }
        store.delete(loc).await.unwrap();
        assert!(!file.exists());
        assert!(matches!(
            store.delete(loc).await,
            Err(object_store::Error::NotFound { .. })
        ));
        store.delete(&plain).await.unwrap();
        // An upload in flight stays out of reach.
        assert!(store.head(&prefix.join(".up#1")).await.is_err());
    }

    /// A listing works with no Tokio runtime around it, as there.
    #[test]
    fn a_listing_runs_without_a_runtime() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a"), b"1").unwrap();
        let prefix = Path::from_absolute_path(tmp.path()).unwrap();
        let store = SettledLocalFileSystem::new();
        let listed: Vec<ObjectMeta> = store
            .list(Some(&prefix))
            .try_collect()
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(listed.len(), 1);
    }
}

#[cfg(test)]
mod range_read_tests {
    use futures::FutureExt;

    use super::read_ranges_uninit;
    use super::*;

    #[test]
    fn ranges_read_in_full_match_the_file_and_overlap_freely() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("f");
        let data: Vec<u8> = (0..=255).collect();
        std::fs::write(&p, &data).unwrap();
        let got = read_ranges_uninit(&p, &[10..20, 0..0, 250..256, 15..30]).unwrap();
        assert_eq!(&got[0][..], &data[10..20]);
        assert!(got[1].is_empty());
        assert_eq!(&got[2][..], &data[250..256]);
        assert_eq!(&got[3][..], &data[15..30]);
    }

    #[test]
    fn a_range_past_the_end_or_a_missing_file_is_left_to_the_inner_store() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("f");
        std::fs::write(&p, b"abcdef").unwrap();
        assert!(read_ranges_uninit(&p, std::slice::from_ref(&(2..10))).is_none());
        let backwards = std::ops::Range { start: 5, end: 2 };
        assert!(read_ranges_uninit(&p, &[backwards]).is_none());
        assert!(
            read_ranges_uninit(&tmp.path().join("nope"), std::slice::from_ref(&(0..1))).is_none()
        );
    }

    /// Ranges come back whole on both sides of the length up to which a descriptor is opened
    /// without read-ahead: short ranges only, and a short range next to one over 8 MiB.
    #[test]
    fn long_and_short_ranges_are_read_alike() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("f");
        let data: Vec<u8> = (0..(9u32 << 20)).map(|i| (i % 253) as u8).collect();
        std::fs::write(&p, &data).unwrap();
        let end = data.len() as u64;
        let short = read_ranges_uninit(&p, &[3..(8 << 20) + 3, 100..200]).unwrap();
        assert_eq!(&short[0][..], &data[3..(8 << 20) + 3]);
        assert_eq!(&short[1][..], &data[100..200]);
        let long = read_ranges_uninit(&p, &[1..end, 100..200]).unwrap();
        assert_eq!(&long[0][..], &data[1..]);
        assert_eq!(&long[1][..], &data[100..200]);
        assert!(read_ranges_uninit(&p, &[]).unwrap().is_empty());
        // A directory opens, but a read of it fails: the caller's slow path reports why.
        assert!(read_ranges_uninit(tmp.path(), std::slice::from_ref(&(0..10))).is_none());
    }

    /// A range larger than the 8,192 bytes `read_to_end` used to ask for first comes back whole,
    /// and a range that ends past the file, or starts where no offset can follow, is refused.
    #[test]
    fn one_range_is_read_whole_or_not_at_all() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("f");
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&p, &data).unwrap();
        let file = std::fs::File::open(&p).unwrap();
        let got = super::read_range_uninit(&file, 7, 90_000).unwrap();
        assert_eq!(&got[..], &data[7..90_007]);
        assert!(super::read_range_uninit(&file, 0, 0).unwrap().is_empty());
        assert_eq!(
            &super::read_range_uninit(&file, 99_990, 10).unwrap()[..],
            &data[99_990..]
        );
        assert!(super::read_range_uninit(&file, 99_990, 11).is_none());
        assert!(super::read_range_uninit(&file, 200_000, 1).is_none());
        assert!(super::read_range_uninit(&file, u64::MAX, 2).is_none());
        // The descriptor's own position is not moved by a positional read.
        use std::io::Seek;
        assert_eq!((&file).stream_position().unwrap(), 0);
    }

    fn range_file() -> (tempfile::TempDir, Path, Vec<u8>) {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("f");
        let data: Vec<u8> = (0..=255).collect();
        std::fs::write(&p, &data).unwrap();
        (tmp, Path::from_absolute_path(&p).unwrap(), data)
    }

    async fn get_range(
        store: &SettledLocalFileSystem,
        loc: &Path,
        mut opts: GetOptions,
        r: std::ops::Range<u64>,
    ) -> object_store::Result<(bytes::Bytes, std::ops::Range<u64>, u64)> {
        opts.range = Some(r.into());
        let got = store.get_opts(loc, opts).await?;
        let (range, size) = (got.range.clone(), got.meta.size);
        Ok((got.bytes().await?, range, size))
    }

    #[tokio::test]
    async fn a_bounded_get_opts_is_served_by_the_fast_path_and_matches_the_inner_store() {
        let (_tmp, loc, data) = range_file();
        let store = SettledLocalFileSystem::new();
        // The fast path answers exactly this shape, so it is the one a scan takes.
        let opts = GetOptions::default();
        assert!(
            store
                .bounded_range_fast_path(
                    &loc,
                    &GetOptions {
                        range: Some((5..9).into()),
                        ..opts.clone()
                    }
                )
                .await
                .is_some()
        );
        let (b, range, size) = get_range(&store, &loc, opts, 10..20).await.unwrap();
        assert_eq!((&b[..], range, size), (&data[10..20], 10..20, 256));
        // A condition that holds is served; one that fails is the inner store's error.
        let ok = GetOptions {
            if_unmodified_since: Some(Utc::now() + chrono::Duration::hours(1)),
            ..Default::default()
        };
        assert_eq!(
            &get_range(&store, &loc, ok, 0..4).await.unwrap().0[..],
            &data[0..4]
        );
        let stale = GetOptions {
            if_unmodified_since: Some(DateTime::<Utc>::UNIX_EPOCH),
            ..Default::default()
        };
        assert!(matches!(
            get_range(&store, &loc, stale, 0..4).await,
            Err(object_store::Error::Precondition { .. })
        ));
        // A range past the end is the inner store's answer, whatever that is.
        let past = GetOptions {
            range: Some((250..300).into()),
            ..Default::default()
        };
        let ours = store.get_opts(&loc, past.clone()).await.unwrap();
        let theirs = LocalFileSystem::new().get_opts(&loc, past).await.unwrap();
        assert_eq!(ours.range, theirs.range);
        assert_eq!(ours.bytes().await.unwrap(), theirs.bytes().await.unwrap());
    }

    #[tokio::test]
    async fn a_scan_shaped_read_with_if_match_takes_the_fast_path_and_checks_the_tag() {
        let (_tmp, loc, data) = range_file();
        let store = SettledLocalFileSystem::new();
        // What `IoContext::get_one` sends: a bounded range pinned by the listing's ETag.
        let tag = store.head(&loc).await.unwrap().e_tag;
        let pinned = GetOptions {
            range: Some((5..9).into()),
            if_match: tag,
            ..Default::default()
        };
        let got = store
            .bounded_range_fast_path(&loc, &pinned)
            .await
            .expect("an ETag-pinned bounded read is the scan's shape");
        assert_eq!(got.meta.size, 256);
        assert_eq!(&got.bytes().await.unwrap()[..], &data[5..9]);
        // A tag that is not the file's is the inner store's precondition error.
        let wrong = GetOptions {
            if_match: Some("\"nope\"".to_owned()),
            ..pinned.clone()
        };
        assert!(store.bounded_range_fast_path(&loc, &wrong).await.is_none());
        assert!(matches!(
            store.get_opts(&loc, wrong).await,
            Err(object_store::Error::Precondition { .. })
        ));
        // An empty range is the inner store's answer, not an `Ok`.
        let empty = GetOptions {
            range: Some((4..4).into()),
            ..Default::default()
        };
        assert!(store.bounded_range_fast_path(&loc, &empty).await.is_none());
    }

    #[test]
    fn a_bounded_get_opts_works_without_a_tokio_runtime() {
        let (_tmp, loc, data) = range_file();
        let store = SettledLocalFileSystem::new();
        let (b, _, _) = get_range(&store, &loc, GetOptions::default(), 3..9)
            .now_or_never()
            .expect("no runtime, so every step runs inline")
            .unwrap();
        assert_eq!(&b[..], &data[3..9]);
        let got = store
            .get_ranges(&loc, &[0..2, 4..8])
            .now_or_never()
            .expect("inline")
            .unwrap();
        assert_eq!(&got[1][..], &data[4..8]);
    }

    /// A confined store's listing fails at a link out of its roots (file or directory, met
    /// directly or below a directory) and follows links that stay inside them.
    #[cfg(unix)]
    #[test]
    fn a_confined_walk_refuses_links_out_of_its_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let root = base.join("root");
        let outside = base.join("outside");
        std::fs::create_dir_all(root.join("inner")).unwrap();
        std::fs::create_dir_all(outside.join("k=1")).unwrap();
        std::fs::write(root.join("inner/a.csv"), "1").unwrap();
        std::fs::write(outside.join("k=1/s.csv"), "3").unwrap();
        std::os::unix::fs::symlink(root.join("inner"), root.join("in_link")).unwrap();
        let roots = Roots::new(vec![root.clone()]);
        let walk = |dir: &FsPath| roots.list(dir, &AtomicBool::new(false), &mut || {});
        assert_eq!(
            walk(&root).unwrap().len(),
            2,
            "a link inside the root is followed"
        );

        std::os::unix::fs::symlink(outside.join("k=1"), root.join("k=1")).unwrap();
        let e = walk(&root).unwrap_err();
        assert!(
            e.to_string().contains("a link out of the allowed roots"),
            "{e}"
        );
        assert!(!e.to_string().contains("k=1"), "the link is not named: {e}");
        std::fs::remove_file(root.join("k=1")).unwrap();

        std::os::unix::fs::symlink(outside.join("k=1/s.csv"), root.join("inner/s.csv")).unwrap();
        assert!(walk(&root).is_err(), "a file link out of the root");
        assert!(
            walk(&root.join("inner")).is_err(),
            "met below the listed directory too"
        );
        std::fs::remove_file(root.join("inner/s.csv")).unwrap();

        // A directory kept out is outside, wherever it is and whatever leads to it.
        let kept = Roots::new(vec![PathBuf::from("/")]).keeping_out(outside.clone());
        let walk = |dir: &FsPath| kept.list(dir, &AtomicBool::new(false), &mut || {});
        assert_eq!(walk(&root).unwrap().len(), 2);
        assert!(walk(&outside.join("k=1")).is_err());
        assert!(walk(&outside).is_err());
        let beside = walk(&base).unwrap();
        assert_eq!(beside.len(), 2, "passed over by its own name: {beside:?}");
        std::os::unix::fs::symlink(outside.join("k=1/s.csv"), root.join("inner/s.csv")).unwrap();
        assert!(walk(&root).is_err(), "a file link into it");
        // Unconfined, the same tree lists the linked file.
        let all = walk_with(&root, &AtomicBool::new(false), || {}).unwrap();
        assert_eq!(all.len(), 4);
    }
}
