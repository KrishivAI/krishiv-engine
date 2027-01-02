// SPDX-License-Identifier: Apache-2.0
//! [`IoStore`]: an `object_store` store whose requests go through a query's [`IoContext`].

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::{FileRef, IoContext, PutIfAbsent, StoreId};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as StoreResult,
};

use crate::error::internal;
use crate::fence::Fence;

/// The name errors carry.
const NAME: &str = "krishiv";

/// Files whose size and version are remembered, per store.
const REMEMBERED_FILES: usize = 4096;

/// A larger file is uploaded in parts.
const ONE_REQUEST: usize = 8 << 20;

/// Deletes one `delete_stream` runs at once.
const DELETES_AT_ONCE: usize = 16;

/// The folder of a table's metadata, whose files are replaced in place.
const METADATA: &str = ".hoodie";

/// The store of one table for one query, as the library wants it: only below the table's folder, and read
/// only unless made by [`writable`](Self::writable), whose [`Fence`] is asked before every write and delete.
///
/// A ranged read needs the file's size and version, which the library does not pass on: the first read of a
/// data file asks for them (one HEAD), later reads use the remembered answer.
pub(crate) struct IoStore {
    ctx: IoContext,
    id: StoreId,
    root: Path,
    /// Set for a store that writes and deletes too.
    writes: Option<Arc<Fence>>,
    known: Arc<Mutex<KnownFiles>>,
}

impl IoStore {
    pub(crate) fn new(ctx: IoContext, id: StoreId, root: Path) -> Self {
        Self {
            ctx,
            id,
            root,
            writes: None,
            known: Arc::default(),
        }
    }

    /// A store that writes and deletes too.
    pub(crate) fn writable(ctx: IoContext, id: StoreId, root: Path, fence: Arc<Fence>) -> Self {
        Self {
            writes: Some(fence),
            ..Self::new(ctx, id, root)
        }
    }

    async fn write(&self, location: &Path, bytes: Bytes, mode: PutMode) -> StoreResult<()> {
        match mode {
            PutMode::Overwrite if bytes.len() > ONE_REQUEST => {
                let mut upload = self
                    .ctx
                    .upload(&self.id, location.clone())
                    .map_err(failed)?;
                if let Err(e) = upload.write(bytes).await {
                    upload.abort().await;
                    return Err(failed(e));
                }
                upload.finish().await.map(drop).map_err(failed)
            }
            PutMode::Overwrite => {
                let put = self.ctx.put_object(&self.id, location, bytes).await;
                put.map_err(failed)
            }
            PutMode::Create => {
                let put = self.ctx.put_if_absent(&self.id, location, bytes).await;
                match put.map_err(failed)? {
                    PutIfAbsent::Created => Ok(()),
                    PutIfAbsent::Exists => Err(StoreError::AlreadyExists {
                        path: location.to_string(),
                        source: "the object exists".into(),
                    }),
                    PutIfAbsent::Unsupported => Err(unsupported("a put if absent")),
                }
            }
            PutMode::Update(_) => Err(unsupported("a conditional update")),
        }
    }

    fn check(&self, path: &Path) -> StoreResult<()> {
        if path.prefix_matches(&self.root) {
            return Ok(());
        }
        Err(failed(internal(format!(
            "a Hudi table asked for {path}, which is outside its folder"
        ))))
    }

    fn known(&self) -> std::sync::MutexGuard<'_, KnownFiles> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn head_of(&self, path: &Path) -> StoreResult<ObjectMeta> {
        let meta = self.ctx.head(&self.id, path).await.map_err(failed)?;
        meta.ok_or_else(|| missing(path, "no such object".into()))
    }

    async fn meta_of(&self, path: &Path) -> StoreResult<ObjectMeta> {
        if path.parts().any(|part| part.as_ref() == METADATA) {
            return self.head_of(path).await;
        }
        if let Some(meta) = self.known().get(path) {
            return Ok(meta);
        }
        let meta = self.head_of(path).await?;
        self.known().insert(meta.clone());
        Ok(meta)
    }

    async fn read(&self, meta: &ObjectMeta, range: Range<u64>) -> StoreResult<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let wanted = range.end.saturating_sub(range.start);
        let file = FileRef::from_meta(self.id.clone(), meta);
        let read = self.ctx.get_ranges(&file, &[range]).await;
        let parts = read.map_err(|e| {
            // The file may have been replaced: ask for its size again next time.
            self.known().remove(&meta.location);
            if e.error_class() == ErrorClass::FailedReadFileFileNotExist {
                return missing(&meta.location, Box::new(e));
            }
            failed(e)
        })?;
        match parts.into_iter().next() {
            Some(part) if part.len() as u64 == wanted => Ok(part),
            part => {
                self.known().remove(&meta.location);
                let got = part.map_or(0, |part| part.len());
                Err(StoreError::Generic {
                    store: NAME,
                    source: format!("{}: read {got} of {wanted} bytes", meta.location).into(),
                })
            }
        }
    }
}

impl fmt::Debug for IoStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IoStore({})", self.id)
    }
}

impl fmt::Display for IoStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.id)
    }
}

#[async_trait]
impl ObjectStore for IoStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreResult<PutResult> {
        let fence = self.writes.as_ref();
        let fence = fence.ok_or_else(|| unsupported("a write"))?;
        self.check(location)?;
        let bytes = Bytes::from(payload);
        let put = match fence.put(location, &bytes).await {
            Ok(true) => Ok(()),
            Ok(false) => self.write(location, bytes, options.mode).await,
            Err(e) => Err(failed(e)),
        };
        // A read may have remembered the file that was there before.
        self.known().remove(location);
        put?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    /// The library puts whole files where a store has no multipart uploads; `put` splits large ones.
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        Err(unsupported("a multipart upload"))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.check(location)?;
        if options.version.is_some() {
            return Err(unsupported("reading an object version"));
        }
        let meta = if options.head {
            self.head_of(location).await?
        } else {
            self.meta_of(location).await?
        };
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            Some(range) => range.as_range(meta.size).map_err(|e| StoreError::Generic {
                store: NAME,
                source: Box::new(e),
            })?,
            None => 0..meta.size,
        };
        let bytes = if options.head {
            Bytes::new()
        } else {
            self.read(&meta, range.clone()).await?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let Some(fence) = self.writes.clone() else {
            return stream::once(async { Err(unsupported("a delete")) }).boxed();
        };
        let store = Arc::new(Self {
            ctx: self.ctx.clone(),
            id: self.id.clone(),
            root: self.root.clone(),
            writes: Some(Arc::clone(&fence)),
            known: Arc::clone(&self.known),
        });
        locations
            .map(move |location| {
                let (store, fence) = (Arc::clone(&store), Arc::clone(&fence));
                async move {
                    let location = location?;
                    store.check(&location)?;
                    fence.delete().await.map_err(failed)?;
                    store.known().remove(&location);
                    let deleted = store.ctx.delete(&store.id, &location).await;
                    deleted.map_err(failed)?;
                    Ok(location)
                }
            })
            .buffered(DELETES_AT_ONCE)
            .boxed()
    }

    /// The listing is counted in the query's memory until the stream is dropped.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let (ctx, id) = (self.ctx.clone(), self.id.clone());
        let prefix = prefix.cloned().unwrap_or_default();
        let allowed = self.check(&prefix);
        async move {
            allowed?;
            let listed = ctx.list(&id, &prefix).await.map_err(failed)?;
            Ok::<_, StoreError>(stream::iter(listed.into_iter().map(Ok)))
        }
        .into_stream()
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let prefix = prefix.cloned().unwrap_or_default();
        self.check(&prefix)?;
        let listed = self.ctx.list(&self.id, &prefix).await.map_err(failed)?;
        Ok(one_level(&prefix, listed))
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> StoreResult<()> {
        Err(unsupported("a copy"))
    }
}

/// The objects directly under `prefix`, and the folders there that hold others.
fn one_level(prefix: &Path, listed: impl IntoIterator<Item = ObjectMeta>) -> ListResult {
    let mut folders = BTreeSet::new();
    let mut objects = Vec::new();
    for meta in listed {
        let Some(mut rest) = meta.location.prefix_match(prefix) else {
            continue;
        };
        let Some(first) = rest.next() else {
            continue;
        };
        if rest.next().is_some() {
            folders.insert(prefix.clone().join(first));
        } else {
            drop(rest);
            objects.push(meta);
        }
    }
    ListResult {
        common_prefixes: folders.into_iter().collect(),
        objects,
        extensions: Default::default(),
    }
}

fn failed(error: KrishivError) -> StoreError {
    StoreError::Generic {
        store: NAME,
        source: Box::new(error),
    }
}

fn missing(path: &Path, source: Box<dyn std::error::Error + Send + Sync>) -> StoreError {
    StoreError::NotFound {
        path: path.to_string(),
        source,
    }
}

fn unsupported(what: &str) -> StoreError {
    StoreError::NotSupported {
        source: format!("{what} is not supported by a Hudi table's store").into(),
    }
}

/// The files whose metadata is remembered; the oldest is forgotten first.
#[derive(Default)]
struct KnownFiles {
    files: HashMap<Path, ObjectMeta>,
    order: VecDeque<Path>,
}

impl KnownFiles {
    fn get(&self, path: &Path) -> Option<ObjectMeta> {
        self.files.get(path).cloned()
    }

    fn insert(&mut self, meta: ObjectMeta) {
        let path = meta.location.clone();
        if self.files.insert(path.clone(), meta).is_none() {
            self.order.push_back(path);
        }
        while self.order.len() > REMEMBERED_FILES {
            if let Some(oldest) = self.order.pop_front() {
                self.files.remove(&oldest);
            }
        }
    }

    fn remove(&mut self, path: &Path) {
        if self.files.remove(path).is_some() {
            self.order.retain(|known| known != path);
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_io::{IoConfig, IoScheduler};
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;
    use crate::lock::{Cancelled, TableLock, Times};

    fn table_store() -> (IoStore, Arc<InMemory>) {
        let inner = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("memory://t");
        sched.register_store(id.clone(), Arc::clone(&inner) as Arc<dyn ObjectStore>);
        (IoStore::new(sched.context(), id, Path::from("t")), inner)
    }

    #[tokio::test]
    async fn only_the_tables_folder_is_read() {
        let (store, inner) = table_store();
        for path in ["t/a", "t/b/c", "t2/x"] {
            inner.put(&Path::from(path), "abc".into()).await.unwrap();
        }
        assert_eq!(
            store.get_range(&Path::from("t/a"), 1..3).await.unwrap(),
            "bc"
        );
        store.get(&Path::from("t2/x")).await.unwrap_err();
        store.list_with_delimiter(None).await.unwrap_err();
        let level = store
            .list_with_delimiter(Some(&Path::from("t")))
            .await
            .unwrap();
        assert_eq!(level.common_prefixes, [Path::from("t/b")]);
        assert_eq!(level.objects.len(), 1);
    }

    #[tokio::test]
    async fn metadata_files_are_looked_up_on_every_read() {
        let (store, inner) = table_store();
        for (path, seen) in [("t/.hoodie/hoodie.properties", "newer"), ("t/a", "new")] {
            let path = Path::from(path);
            inner.put(&path, "old".into()).await.unwrap();
            store.get(&path).await.unwrap();
            inner.put(&path, seen.into()).await.unwrap();
            let read = store.get(&path).await;
            if path.as_ref().contains(".hoodie") {
                assert_eq!(read.unwrap().bytes().await.unwrap(), seen);
            } else {
                // The version it remembers is the old file's; the next read asks again.
                read.unwrap_err();
                assert_eq!(store.get(&path).await.unwrap().bytes().await.unwrap(), seen);
            }
        }
    }

    #[tokio::test]
    async fn a_writable_store_writes_and_deletes_in_the_tables_folder_only() {
        let (read, inner) = table_store();
        let (ctx, id, root) = (read.ctx.clone(), read.id.clone(), read.root.clone());
        let never: Cancelled = Arc::new(|| None);
        let lock = TableLock::acquire(
            &ctx,
            &id,
            &root,
            "w",
            &tokio::runtime::Handle::current(),
            Times::default(),
            &never,
        )
        .await
        .unwrap();
        let fence = Arc::new(Fence::new(lock.lease(), never, root.clone()));
        let store = IoStore::writable(ctx, id, root, fence);
        let path = Path::from("t/a");
        let large = Bytes::from(vec![7_u8; ONE_REQUEST + 1]);
        for bytes in [Bytes::from_static(b"small"), large, Bytes::new()] {
            store.put(&path, bytes.clone().into()).await.unwrap();
            // What an earlier turn read is forgotten.
            let got = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(got, bytes);
            assert_eq!(
                inner.get(&path).await.unwrap().bytes().await.unwrap(),
                bytes
            );
        }
        let again = store
            .put_opts(&path, "x".into(), PutMode::Create.into())
            .await;
        assert!(matches!(again, Err(StoreError::AlreadyExists { .. })));
        let outside = Path::from("t2/x");
        store.put(&outside, "x".into()).await.unwrap_err();
        inner.put(&outside, "x".into()).await.unwrap();
        store.delete(&outside).await.unwrap_err();
        store.delete(&path).await.unwrap();
        inner.get(&path).await.unwrap_err();
        inner.get(&outside).await.unwrap();
    }

    #[tokio::test]
    async fn a_read_writes_nothing() {
        let (store, inner) = table_store();
        let path = Path::from("t/a");
        inner.put(&path, "abc".into()).await.unwrap();
        for refused in [
            store.put(&path, "x".into()).await.err(),
            store.delete(&path).await.err(),
            store.copy(&path, &Path::from("t/b")).await.err(),
        ] {
            assert!(
                matches!(refused, Some(StoreError::NotSupported { .. })),
                "{refused:?}"
            );
        }
    }
}
