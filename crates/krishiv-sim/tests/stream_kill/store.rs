// SPDX-License-Identifier: Apache-2.0
//! The checkpoint's object store: a directory, with a kill point before and after each write that matters.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt as _;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::KrishivError;
use krishiv_stream::coordinator::store::{CheckpointStore, PutOutcome};
use krishiv_stream::log_entry::{EntryKind, decode_entry, entry_slot};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt as _, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as StoreResult,
};

use crate::kill::{Point, Trap};

/// The checkpoint's folder in the store.
pub(crate) const ROOT: &str = "q";

#[derive(Debug)]
pub(crate) struct KillStore {
    inner: Arc<dyn ObjectStore>,
    trap: Trap,
    /// The epoch whose state commit is running, and the objects it has started to write.
    committing: Mutex<Option<(u64, u32)>>,
}

/// The epoch of `<folder>/<epoch>` or `<folder>/<epoch>.json`.
fn epoch_in(path: &str, folder: &str) -> Option<u64> {
    let name = path.strip_prefix(ROOT)?.strip_prefix(folder)?;
    name.strip_suffix(".json").unwrap_or(name).parse().ok()
}

/// The epoch of the checkpoint that `payload` holds, when `path` is an entry of the query's log. A start entry is none.
fn checkpoint_epoch(path: &str, payload: &PutPayload) -> Option<u64> {
    let name = path.strip_prefix(ROOT)?.strip_prefix("/log/")?;
    entry_slot(name)?;
    let bytes = Vec::from_iter(payload.iter().flatten().copied());
    let entry = decode_entry(&bytes).unwrap();
    (entry.kind == EntryKind::Checkpoint).then(|| entry.header.epoch.unwrap())
}

impl KillStore {
    pub(crate) fn new(dir: &std::path::Path, trap: Trap) -> Self {
        Self::over(
            Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap()),
            trap,
        )
    }

    pub(crate) fn over(inner: Arc<dyn ObjectStore>, trap: Trap) -> Self {
        Self {
            inner,
            trap,
            committing: Mutex::new(None),
        }
    }

    /// The state commit of `epoch` starts; `None` when it is over.
    pub(crate) fn committing(&self, epoch: Option<u64>) {
        *self.committing.lock().unwrap() = epoch.map(|e| (e, 0));
    }

    /// The kill points before and after the write of `path`, with their epoch.
    fn points(&self, path: &str, payload: &PutPayload) -> Option<(Point, Point, u64)> {
        if let Some(epoch) = checkpoint_epoch(path, payload) {
            return Some((Point::BeforeManifest, Point::AfterManifest, epoch));
        }
        if let Some(epoch) = epoch_in(path, "/commits/") {
            return Some((Point::BeforeMarker, Point::AfterMarker, epoch));
        }
        if !path.starts_with("q/state/") {
            return None;
        }
        let mut committing = self.committing.lock().unwrap();
        let (epoch, puts) = committing.as_mut()?;
        *puts += 1;
        match *puts {
            1 => Some((Point::BeforeStatePut1, Point::AfterStatePut1, *epoch)),
            2 => Some((Point::BeforeStatePut2, Point::AfterStatePut2, *epoch)),
            _ => None,
        }
    }
}

impl fmt::Display for KillStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KillStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for KillStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let points = self.points(path.as_ref(), &payload);
        if let Some((before, _, epoch)) = points {
            self.trap.at(before, epoch);
        }
        let put = self.inner.put_opts(path, payload, opts).await;
        if let Some((_, after, epoch)) = points {
            self.trap.at(after, epoch);
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The coordinator's view of the same store.
#[derive(Debug)]
pub(crate) struct Files(pub std::sync::Arc<KillStore>);

fn under_root(path: &str) -> Path {
    Path::from(format!("{ROOT}/{path}"))
}

impl CheckpointStore for Files {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            let payload = PutPayload::from(bytes.to_vec());
            let path = under_root(path);
            let put = self.0.put_opts(&path, payload, PutMode::Create.into());
            match put.await {
                Ok(_) => Ok(PutOutcome::Written),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(PutOutcome::Exists),
                Err(e) => panic!("{e}"),
            }
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        Box::pin(async move {
            match self.0.get(&under_root(path)).await {
                Ok(found) => Ok(Some(found.bytes().await.unwrap().to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => panic!("{e}"),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        Box::pin(async move {
            let mut names: Vec<String> = ObjectStore::list(&*self.0, Some(&under_root(prefix)))
                .map_ok(|o| o.location.as_ref().trim_start_matches("q/").to_owned())
                .try_collect()
                .await
                .unwrap();
            names.sort();
            Ok(names)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            self.0.delete(&under_root(path)).await.unwrap();
            Ok(())
        })
    }
}
