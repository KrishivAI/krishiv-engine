// SPDX-License-Identifier: Apache-2.0
//! [`Confined`]: a state store's view of its object store, limited to the directory that holds the state.
//!
//! State files name other state files: a clone's manifest holds its parent's path, a snapshot the path of its
//! instance. Damaged or foreign bytes can therefore name any object that the credentials reach. Every call of a
//! state store goes through this adapter, which refuses a name outside the state directory before it reaches the
//! store. A refusal is [`object_store::Error::NotSupported`], which SlateDB does not try again.
//!
//! The adapter also puts a fixed prefix in front of every name: a local store that is opened once at an anchor
//! names files from there, while the names inside state files stay relative to the checkpoint directory, so that
//! a copied or moved directory still opens.
//!
//! SlateDB repeats a write for as long as the store fails, so a full disk shows only as a commit that does not
//! end. The adapter logs a warning that names it ([`WARN_EVERY`]). A failed sync on local disk is different: the
//! store refuses every later write, so waiting is no use, and the commit ends with that error
//! ([`SyncFile::is_final`]).
//!
//! Two more checks stand here because every call passes: manifests must read back as they were written
//! ([`manifests`]), and on local disk a file is synced before its contents are used ([`synced`]).

use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::FutureExt as _;
use futures::stream::{self, BoxStream, StreamExt as _};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions, Result, UploadPart,
};

mod manifests;
mod synced;

use manifests::Manifests;
pub(crate) use manifests::{Note, is_changed};
pub use synced::SyncFile;
use synced::Synced;

/// While writes fail for want of space, one warning at most in this time.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// An object store that reaches only what lies below one directory.
#[derive(Debug, Clone)]
pub(crate) struct Confined {
    inner: Arc<dyn ObjectStore>,
    area: Area,
    full: FullDisk,
    manifests: Manifests,
    synced: Option<Synced>,
}

/// The allowed directory, and where it is in the inner store.
#[derive(Debug, Clone)]
struct Area {
    /// Put in front of every name on the way in, and taken off on the way out.
    prefix: Path,
    /// The directory that every name must lie in, as the caller names it.
    below: Path,
}

/// A name outside the state directory.
#[derive(Debug, thiserror::Error)]
#[error("{path} is outside the state directory {below}")]
struct Outside {
    path: String,
    below: String,
}

/// Whether `e` is a refusal of [`Confined`]: the name was wrong, and the store was not asked.
pub(crate) fn is_outside(e: &Error) -> bool {
    matches!(e, Error::NotSupported { source } if source.is::<Outside>())
}

impl Area {
    fn refused(&self, path: &str) -> Error {
        Error::NotSupported {
            source: Box::new(Outside {
                path: path.to_owned(),
                below: self.below.to_string(),
            }),
        }
    }

    fn inner(&self, path: &Path) -> Path {
        self.prefix.parts().chain(path.parts()).collect()
    }

    /// The inner name of an object: it must lie strictly below the directory. A [`Path`] has no `.` or `..`
    /// segment (they are percent-encoded), so comparing the segments is enough.
    fn object(&self, path: &Path) -> Result<Path> {
        let below = path
            .prefix_match(&self.below)
            .is_some_and(|mut rest| rest.next().is_some());
        if below {
            Ok(self.inner(path))
        } else {
            Err(self.refused(path.as_ref()))
        }
    }

    /// The inner name of a directory to list: the state directory itself, or one below it.
    fn dir(&self, path: Option<&Path>) -> Result<Path> {
        match path {
            Some(path) if path.prefix_matches(&self.below) => Ok(self.inner(path)),
            Some(path) => Err(self.refused(path.as_ref())),
            None => Err(self.refused("the whole store")),
        }
    }

    /// The caller's name of an inner path that the store returned.
    fn outer(&self, inner: &Path) -> Result<Path> {
        inner
            .prefix_match(&self.prefix)
            .map(Path::from_iter)
            .filter(|path| path.prefix_matches(&self.below))
            .ok_or_else(|| self.refused(inner.as_ref()))
    }

    fn meta(&self, meta: ObjectMeta) -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            location: self.outer(&meta.location)?,
            ..meta
        })
    }

    fn metas(
        &self,
        listed: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let area = self.clone();
        listed.map(move |meta| area.meta(meta?)).boxed()
    }
}

/// Says that the disk is full, now and then, while writes fail for that reason.
#[derive(Debug, Clone, Default)]
struct FullDisk(Arc<Mutex<Option<Instant>>>);

impl FullDisk {
    /// Passes a write's result on, and warns if it failed for want of space.
    fn watch<T>(&self, path: &Path, result: Result<T>) -> Result<T> {
        if let Err(e) = &result
            && no_space(e)
            && self.due(Instant::now())
        {
            tracing::warn!(
                "no storage space left to write streaming state to {path}: the query's commit waits until there is \
                 space ({e})"
            );
        }
        result
    }

    /// Whether to warn now, `now` being the time of a failed write.
    fn due(&self, now: Instant) -> bool {
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let due = last.is_none_or(|last| now.saturating_duration_since(last) >= WARN_EVERY);
        if due {
            *last = Some(now);
        }
        due
    }
}

/// Whether `e` comes from a full disk or a used-up quota.
fn no_space(e: &Error) -> bool {
    let mut next: Option<&(dyn StdError + 'static)> = Some(e);
    while let Some(e) = next {
        if e.downcast_ref::<io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            )
        }) {
            return true;
        }
        next = e.source();
    }
    false
}

impl Confined {
    /// The objects of `inner` below `prefix/below`, which the caller names `below/..`.
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, prefix: Path, below: Path) -> Self {
        Self {
            inner,
            area: Area { prefix, below },
            full: FullDisk::default(),
            manifests: Manifests::default(),
            synced: None,
        }
    }

    /// The same store on local disk, where `disk` syncs a file that another write left before it is read.
    pub(crate) fn with_synced_reads(self, disk: Arc<dyn SyncFile>) -> Self {
        Self {
            synced: Some(Synced::new(disk)),
            ..self
        }
    }

    /// Length and checksum of the manifest at `path`: as this process wrote it, or else as it is read now. From
    /// then on it has to stay like that.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the snapshot handle takes it with its next format change"
        )
    )]
    pub(crate) async fn manifest(&self, path: &Path) -> Result<Note> {
        if let Some(note) = self.manifests.get(path) {
            return Ok(note);
        }
        let note = Note::of(
            &self
                .get_opts(path, GetOptions::default())
                .await?
                .bytes()
                .await?,
        );
        self.manifests.note(path, note);
        Ok(note)
    }

    /// The result of a write to `path`, looked at for a full disk and for an error that stays.
    fn written<T>(&self, path: &Path, result: Result<T>) -> Result<T> {
        written(&self.full, self.synced.as_ref(), path, result)
    }

    /// The result of any other call, looked at for an error that stays.
    fn settled<T>(&self, result: Result<T>) -> Result<T> {
        match &self.synced {
            Some(synced) => synced.settle(result),
            None => result,
        }
    }

    /// [`Self::settled`] for each item of a listing or of a delete.
    fn settled_each<T: Send + 'static>(
        &self,
        items: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        match self.synced.clone() {
            Some(synced) => items.map(move |item| synced.settle(item)).boxed(),
            None => items,
        }
    }

    /// Forgets what is known about a file that is about to be deleted or replaced.
    fn forget(&self, path: &Path, inner: &Path) {
        self.manifests.forget(path);
        if let Some(synced) = &self.synced {
            synced.forget(inner);
        }
    }
}

/// See [`Confined::written`].
fn written<T>(
    full: &FullDisk,
    synced: Option<&Synced>,
    path: &Path,
    result: Result<T>,
) -> Result<T> {
    let result = full.watch(path, result);
    match synced {
        Some(synced) => synced.settle(result),
        None => result,
    }
}

impl fmt::Display for Confined {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} below {}", self.inner, self.area.below)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for Confined {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let inner = self.area.object(location)?;
        let note = Manifests::is_manifest(location).then(|| Note::of_payload(&payload));
        if opts.mode != PutMode::Create {
            self.forget(location, &inner);
        }
        let put = self.inner.put_opts(&inner, payload, opts).await;
        if let Ok(put) = &put {
            if let Some(note) = note {
                self.manifests.note(location, note);
            }
            if let Some(synced) = &self.synced
                && Synced::concerns(location)
            {
                synced.wrote(&inner, put);
            }
        }
        self.written(location, put)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.area.object(location)?;
        self.forget(location, &inner);
        let upload = self.inner.put_multipart_opts(&inner, opts).await;
        Ok(Box::new(Upload {
            inner: self.written(location, upload)?,
            location: location.clone(),
            full: self.full.clone(),
            synced: self.synced.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let inner = self.area.object(location)?;
        let whole = !options.head && options.range.is_none();
        let got = match &self.synced {
            Some(synced) if Synced::concerns(location) => {
                synced.settle(synced.get(&*self.inner, &inner, options).await)?
            }
            _ => self.settled(self.inner.get_opts(&inner, options).await)?,
        };
        let got = GetResult {
            meta: self.area.meta(got.meta)?,
            ..got
        };
        let Some(written) = self.manifests.get(location).filter(|_| whole) else {
            return Ok(got);
        };
        let (meta, range) = (got.meta.clone(), got.range.clone());
        let (attributes, extensions) = (got.attributes.clone(), got.extensions.clone());
        let bytes = got.bytes().await?;
        Manifests::compare(location, &bytes, written)?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter([Ok(bytes)]).boxed()),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let inner = self.area.object(location)?;
        self.settled(self.inner.get_ranges(&inner, ranges).await)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        // A refused name goes on as an error, which the store passes back without deleting anything for it.
        let locations = locations
            .map(move |path| {
                let path = path?;
                let inner = this.area.object(&path)?;
                this.forget(&path, &inner);
                Ok(inner)
            })
            .boxed();
        let area = self.area.clone();
        self.settled_each(self.inner.delete_stream(locations))
            .map(move |path| area.outer(&path?))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match self.area.dir(prefix) {
            Ok(dir) => {
                let listed = self.settled_each(self.inner.list(Some(&dir)));
                let listed = self.area.metas(listed);
                match prefix {
                    Some(dir) => self.manifests.check_listing(dir, listed),
                    None => listed,
                }
            }
            Err(e) => stream::iter([Err(e)]).boxed(),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        // The offset is only compared with names, so it may lie anywhere.
        let offset = self.area.inner(offset);
        match self.area.dir(prefix) {
            Ok(dir) => {
                let listed = self.inner.list_with_offset(Some(&dir), &offset);
                self.area.metas(self.settled_each(listed))
            }
            Err(e) => stream::iter([Err(e)]).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let dir = self.area.dir(prefix)?;
        let listed = self.settled(self.inner.list_with_delimiter(Some(&dir)).await)?;
        Ok(ListResult {
            common_prefixes: listed
                .common_prefixes
                .iter()
                .map(|p| self.area.outer(p))
                .collect::<Result<_>>()?,
            objects: listed
                .objects
                .into_iter()
                .map(|meta| self.area.meta(meta))
                .collect::<Result<_>>()?,
            extensions: listed.extensions,
        })
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let (inner_from, inner_to) = (self.area.object(from)?, self.area.object(to)?);
        self.forget(to, &inner_to);
        let copied = self.inner.copy_opts(&inner_from, &inner_to, options).await;
        self.written(to, copied)
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let (inner_from, inner_to) = (self.area.object(from)?, self.area.object(to)?);
        self.forget(from, &inner_from);
        self.forget(to, &inner_to);
        let renamed = self
            .inner
            .rename_opts(&inner_from, &inner_to, options)
            .await;
        self.written(to, renamed)
    }
}

/// An upload in parts whose failures are looked at as those of [`Confined::written`].
#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    location: Path,
    full: FullDisk,
    synced: Option<Synced>,
}

#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        let (location, full) = (self.location.clone(), self.full.clone());
        let synced = self.synced.clone();
        async move { written(&full, synced.as_ref(), &location, part.await) }.boxed()
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let done = self.inner.complete().await;
        written(&self.full, self.synced.as_ref(), &self.location, done)
    }

    async fn abort(&mut self) -> Result<()> {
        let aborted = self.inner.abort().await;
        match &self.synced {
            Some(synced) => synced.settle(aborted),
            None => aborted,
        }
    }
}

#[cfg(test)]
mod tests;
