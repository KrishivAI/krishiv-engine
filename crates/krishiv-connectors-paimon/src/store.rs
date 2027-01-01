// SPDX-License-Identifier: Apache-2.0
//! [`PaimonStore`]: an `OpenDAL` service whose requests go through the query's [`IoContext`].

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::io::Upload;
use krishiv_io::{FileRef, IoContext, StoreId};
use object_store::ObjectMeta;
use object_store::path::Path;
use opendal_core::raw::{
    OpCopy, OpCreateDir, OpDelete, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite,
    RpCreateDir, RpPresign, RpRename, RpStat, Service, ServiceInfo, Timestamp, oio,
};
use opendal_core::{
    Buffer, Builder, Capability, Error, ErrorKind, Metadata, MetadataBuilder, OperationContext,
    Operator, Result,
};

use crate::places::Places;

/// The name errors carry.
const NAME: &str = "krishiv";

/// The largest read of one request; a longer range is read in pieces, one after another.
const MAX_READ: usize = 16 << 20;

/// One store of a query's [`IoContext`], as the Paimon library wants it.
#[derive(Clone)]
pub(crate) struct PaimonStore {
    inner: Arc<Inner>,
}

struct Inner {
    ctx: IoContext,
    id: StoreId,
    /// Asked before every request.
    places: Places,
    /// Folders made by this query. Object stores have none, and `krishiv-io` makes a local one
    /// with the first file in it, so an empty one exists only here.
    made: Mutex<BTreeSet<Path>>,
}

impl fmt::Debug for PaimonStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonStore")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl PaimonStore {
    pub(crate) fn new(ctx: IoContext, id: StoreId, places: Places) -> Self {
        Self {
            inner: Arc::new(Inner {
                ctx,
                id,
                places,
                made: Mutex::default(),
            }),
        }
    }

    /// The operator over this store. The library renames only between paths of one operator's
    /// service, so callers keep it.
    pub(crate) fn operator(self) -> Result<Operator> {
        Operator::new(Build(Some(self)))
    }

    /// Writes `bytes` as `path` if nothing is there. `None` when the store has no such request.
    pub(crate) async fn put_if_absent(&self, path: &Path, bytes: Bytes) -> Result<Option<bool>> {
        self.may(path, true)?;
        let put = self.inner.ctx.put_if_absent(&self.inner.id, path, bytes);
        Ok(match put.await.map_err(failed)? {
            krishiv_io::PutIfAbsent::Created => Some(true),
            krishiv_io::PutIfAbsent::Exists => Some(false),
            krishiv_io::PutIfAbsent::Unsupported => None,
        })
    }

    /// The query's file access and the store's id, when the query may read `path`.
    pub(crate) fn readable(
        &self,
        path: &Path,
    ) -> std::result::Result<(IoContext, StoreId), KrishivError> {
        let inner = &self.inner;
        inner.places.check(inner.ctx.principal(), path, false)?;
        Ok((inner.ctx.clone(), inner.id.clone()))
    }

    fn may(&self, path: &Path, write: bool) -> Result<()> {
        let principal = self.inner.ctx.principal();
        let checked = self.inner.places.check(principal, path, write);
        checked.map_err(|e| wrapped(ErrorKind::PermissionDenied, e))
    }

    fn made(&self) -> std::sync::MutexGuard<'_, BTreeSet<Path>> {
        self.inner
            .made
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn head(&self, path: &Path) -> Result<ObjectMeta> {
        self.may(path, false)?;
        let head = self.inner.ctx.head(&self.inner.id, path).await;
        head.map_err(failed)?.ok_or_else(|| missing(path))
    }

    async fn is_folder(&self, path: &Path) -> Result<bool> {
        self.may(path, false)?;
        if self.made().iter().any(|made| made.prefix_matches(path)) {
            return Ok(true);
        }
        let found = self.inner.ctx.is_directory(&self.inner.id, path).await;
        found.map_err(failed)
    }

    /// The files below `path`, or only its own files and folders, sorted by name.
    async fn entries(&self, path: &Path, recursive: bool) -> Result<Vec<oio::Entry>> {
        self.may(path, false)?;
        let (ctx, id) = (&self.inner.ctx, &self.inner.id);
        // A recursive listing keeps its memory reservation until the entries are made.
        let (listed, direct);
        let (files, folders): (&[ObjectMeta], _) = if recursive {
            listed = ctx.list(id, path).await.map_err(failed)?;
            (listed.as_slice(), Vec::new())
        } else {
            let folders;
            (direct, folders) = ctx.list_children(id, path).await.map_err(failed)?;
            (direct.as_slice(), folders)
        };
        let mut folders: BTreeSet<Path> = folders.into_iter().collect();
        if !recursive {
            let depth = path.parts().count() + 1;
            let made = self.made();
            let below = made.iter().filter(|m| *m != path && m.prefix_matches(path));
            folders.extend(below.map(|m| m.parts().take(depth).collect::<Path>()));
        }
        let mut entries = Vec::with_capacity(files.len() + folders.len());
        for file in files {
            entries.push(oio::Entry::new(file.location.as_ref(), metadata(file)?));
        }
        for folder in folders {
            let name = format!("{folder}/");
            entries.push(oio::Entry::new(&name, MetadataBuilder::dir().build()));
        }
        entries.sort_by(|a, b| a.path().cmp(b.path()));
        Ok(entries)
    }

    async fn delete_file(&self, path: &Path) -> Result<()> {
        let deleted = self.inner.ctx.delete(&self.inner.id, path).await;
        deleted.or_else(|e| {
            if is_missing(&e) {
                Ok(())
            } else {
                Err(failed(e))
            }
        })
    }
}

/// `OpenDAL` adds its checks (paths, sizes, order of calls) only to an operator that a builder made.
#[derive(Default)]
struct Build(Option<PaimonStore>);

impl Builder for Build {
    type Config = ();

    fn build(self) -> Result<impl Service> {
        self.0.ok_or_else(|| {
            Error::new(
                ErrorKind::ConfigInvalid,
                "a store is only made from a query's I/O context",
            )
        })
    }
}

impl Service for PaimonStore {
    type Reader = oio::PositionReader<FileReader>;
    type Writer = FileWriter;
    type Lister = Listing;
    type Deleter = oio::OneShotDeleter<Deleter>;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::new(NAME, "/", self.inner.id.key())
    }

    fn capability(&self) -> Capability {
        Capability {
            stat: true,
            read: true,
            write: true,
            write_can_multi: true,
            write_can_empty: true,
            create_dir: true,
            delete: true,
            delete_with_recursive: true,
            list: true,
            list_with_recursive: true,
            shared: self.inner.id.is_remote(),
            ..Capability::default()
        }
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let path = object_path(path)?;
        self.may(&path, true)?;
        self.made().insert(path);
        Ok(RpCreateDir::default())
    }

    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let object = object_path(path)?;
        if path.is_empty() || path.ends_with('/') {
            return if self.is_folder(&object).await? {
                Ok(RpStat::new(MetadataBuilder::dir().build()))
            } else {
                Err(missing(&object))
            };
        }
        Ok(RpStat::new(metadata(&self.head(&object).await?)?))
    }

    fn read(&self, _: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        let reader = FileReader {
            store: self.clone(),
            path: object_path(path)?,
        };
        Ok(oio::PositionReader::new(reader).with_max_buf_size(MAX_READ))
    }

    fn write(&self, _: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let path = object_path(path)?;
        self.may(&path, true)?;
        let upload = self.inner.ctx.upload(&self.inner.id, path.clone());
        Ok(FileWriter {
            path,
            upload: Mutex::new(Some(upload.map_err(failed)?)),
        })
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(Deleter(self.clone())))
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        Ok(Listing {
            store: self.clone(),
            path: object_path(path)?,
            recursive: args.recursive(),
            entries: None,
        })
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        Err(unsupported("copy"))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(unsupported("rename"))
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(unsupported("presign"))
    }
}

/// Reads one file. The size and version are asked for once, when it is opened.
pub(crate) struct FileReader {
    store: PaimonStore,
    path: Path,
}

impl oio::PositionRead for FileReader {
    type Handle = (PaimonStore, FileRef);

    async fn open(&self) -> Result<Self::Handle> {
        let meta = self.store.head(&self.path).await?;
        let file = FileRef::from_meta(self.store.inner.id.clone(), &meta);
        Ok((self.store.clone(), file))
    }

    async fn read_at((store, file): &Self::Handle, offset: u64, size: usize) -> Result<Buffer> {
        let wanted = u64::try_from(size).unwrap_or(u64::MAX);
        let end = offset.saturating_add(wanted).min(file.size);
        if offset >= end {
            return Ok(Buffer::new());
        }
        let range = offset..end;
        let read = store
            .inner
            .ctx
            .get_ranges(file, std::slice::from_ref(&range))
            .await;
        let bytes = read.map_err(failed)?.into_iter().next().unwrap_or_default();
        let got = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if got != end - offset {
            let message = format!("{}: read {got} of {} bytes", file.path, end - offset);
            return Err(Error::new(ErrorKind::Unexpected, message));
        }
        Ok(Buffer::from(bytes))
    }
}

/// Writes one file in order.
pub(crate) struct FileWriter {
    path: Path,
    /// `None` once the file is finished, aborted or failed. The lock is never contended: `OpenDAL`
    /// wants a writer to be `Sync`, and an upload is not.
    upload: Mutex<Option<Upload>>,
}

impl FileWriter {
    fn slot(&mut self) -> &mut Option<Upload> {
        self.upload
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&mut self) -> Result<Upload> {
        let upload = self.slot().take();
        upload.ok_or_else(|| closed(&self.path))
    }
}

impl oio::Write for FileWriter {
    async fn write(&mut self, bytes: Buffer) -> Result<()> {
        let mut upload = self.take()?;
        for piece in bytes {
            // On an error the upload is dropped, which aborts it.
            upload.write(piece).await.map_err(failed)?;
        }
        *self.slot() = Some(upload);
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let upload = self.take()?;
        let size = upload.finish().await.map_err(failed)?;
        Ok(MetadataBuilder::file(size).build())
    }

    async fn abort(&mut self) -> Result<()> {
        if let Some(upload) = self.slot().take() {
            upload.abort().await;
        }
        Ok(())
    }
}

/// The entries of one listing, asked for when the first is.
pub(crate) struct Listing {
    store: PaimonStore,
    path: Path,
    recursive: bool,
    entries: Option<std::vec::IntoIter<oio::Entry>>,
}

impl oio::List for Listing {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if self.entries.is_none() {
            let entries = self.store.entries(&self.path, self.recursive).await?;
            self.entries = Some(entries.into_iter());
        }
        Ok(self.entries.as_mut().and_then(Iterator::next))
    }
}

/// Deletes one file, or a folder with everything in it. What is not there counts as deleted.
pub(crate) struct Deleter(PaimonStore);

impl oio::OneShotDelete for Deleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        let Self(store) = self;
        let object = object_path(&path)?;
        store.may(&object, true)?;
        if !args.recursive() {
            if path.ends_with('/') {
                store.made().remove(&object);
                return Ok(());
            }
            return store.delete_file(&object).await;
        }
        let (ctx, id) = (&store.inner.ctx, &store.inner.id);
        for file in ctx.list(id, &object).await.map_err(failed)? {
            store.delete_file(&file.location).await?;
        }
        store.made().retain(|made| !made.prefix_matches(&object));
        Ok(())
    }
}

/// The object `path` names, as it is written: `50%` and `50%25` are two files.
pub(crate) fn object_path(path: &str) -> Result<Path> {
    Path::parse(path).map_err(|e| {
        Error::new(ErrorKind::NotFound, "not a path of an object store")
            .with_context("path", path)
            .set_source(e)
    })
}

fn metadata(file: &ObjectMeta) -> Result<Metadata> {
    let mut built = MetadataBuilder::file(file.size);
    let at = file.last_modified.timestamp_millis();
    built.last_modified(Timestamp::from_millisecond(at)?);
    if let Some(etag) = &file.e_tag {
        built.etag(etag);
    }
    Ok(built.build())
}

fn is_missing(error: &KrishivError) -> bool {
    error.error_class() == ErrorClass::FailedReadFileFileNotExist
}

/// `error` for `OpenDAL`, with itself as the source so that its class is found again. It was
/// retried before, so it is permanent here.
fn failed(error: KrishivError) -> Error {
    let kind = if is_missing(&error) {
        ErrorKind::NotFound
    } else {
        ErrorKind::Unexpected
    };
    wrapped(kind, error)
}

fn wrapped(kind: ErrorKind, error: KrishivError) -> Error {
    Error::new(kind, error.to_string())
        .set_permanent()
        .set_source(error)
}

fn missing(path: &Path) -> Error {
    Error::new(ErrorKind::NotFound, "no such file or folder").with_context("path", path.as_ref())
}

fn closed(path: &Path) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "the file is no longer open for writing",
    )
    .with_context("path", path.as_ref())
}

fn unsupported(operation: &'static str) -> Error {
    Error::new(ErrorKind::Unsupported, "operation is not supported")
        .with_context("operation", operation)
}
