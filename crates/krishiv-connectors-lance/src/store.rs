// SPDX-License-Identifier: Apache-2.0
//! [`IoStore`]: an `object_store` store whose requests go through the query's [`IoContext`].

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;
use krishiv_io::{FileRef, IoContext, PutIfAbsent, StoreId};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as StoreResult,
};

use crate::places::Places;
use crate::upload::OrderedUpload;

/// The name errors carry.
const NAME: &str = "krishiv";

/// Files whose size and version are remembered, per store.
const REMEMBERED_FILES: usize = 4096;

/// Deletes one `delete_stream` runs at once.
const DELETES_AT_ONCE: usize = 16;

/// The store `id` of a query's [`IoContext`], as Lance wants it.
///
/// A ranged read needs the file's size and version, which Lance does not pass on: the first read
/// of a file asks for them (one HEAD), later reads use the remembered answer. Files Lance
/// replaces in place are asked for again on every read.
pub(crate) struct IoStore {
    ctx: IoContext,
    id: StoreId,
    /// Asked before every request.
    places: Places,
    known: Arc<Mutex<KnownFiles>>,
}

impl IoStore {
    pub(crate) fn new(ctx: IoContext, id: StoreId, places: Places) -> Self {
        Self {
            ctx,
            id,
            places,
            known: Arc::default(),
        }
    }

    fn may_read(&self, path: &Path) -> StoreResult<()> {
        let checked = self.places.check(self.ctx.principal(), path, false);
        checked.map_err(failed)
    }

    fn may_write(&self, path: &Path) -> StoreResult<()> {
        let checked = self.places.check(self.ctx.principal(), path, true);
        checked.map_err(failed)
    }

    fn known(&self) -> std::sync::MutexGuard<'_, KnownFiles> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn head_of(&self, path: &Path) -> StoreResult<ObjectMeta> {
        let meta = self.ctx.head(&self.id, path).await.map_err(failed)?;
        meta.ok_or_else(|| missing(path))
    }

    async fn meta_of(&self, path: &Path) -> StoreResult<ObjectMeta> {
        if is_replaced_in_place(path) {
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

    async fn put(&self, location: &Path, bytes: Bytes, mode: PutMode) -> StoreResult<()> {
        match mode {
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
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.may_write(location)?;
        self.known().remove(location);
        let put = self.put(location, Bytes::from(payload), opts.mode).await;
        // A read during the put may have remembered the file that was there before.
        self.known().remove(location);
        put?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.may_write(location)?;
        // Once is enough: Lance uploads in parts only to new names, never over a file.
        self.known().remove(location);
        let upload = self.ctx.upload(&self.id, location.clone());
        Ok(Box::new(OrderedUpload::new(upload.map_err(failed)?)))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.may_read(location)?;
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
        let (ctx, id, known) = (self.ctx.clone(), self.id.clone(), Arc::clone(&self.known));
        let places = self.places.clone();
        locations
            .map(move |location| {
                let (ctx, id, known) = (ctx.clone(), id.clone(), Arc::clone(&known));
                let places = places.clone();
                async move {
                    let location = location?;
                    let checked = places.check(ctx.principal(), &location, true);
                    checked.map_err(failed)?;
                    known
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&location);
                    ctx.delete(&id, &location).await.map_err(failed)?;
                    Ok(location)
                }
            })
            .buffered(DELETES_AT_ONCE)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let (ctx, id) = (self.ctx.clone(), self.id.clone());
        let prefix = prefix.cloned().unwrap_or_default();
        let allowed = self.may_read(&prefix);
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
        self.may_read(&prefix)?;
        let listed = self.ctx.list(&self.id, &prefix).await.map_err(failed)?;
        Ok(one_level(&prefix, listed))
    }

    async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> StoreResult<()> {
        Err(unsupported("a copy"))
    }
}

/// The objects directly under `prefix`, and the folders there that hold others.
fn one_level(prefix: &Path, listed: Vec<ObjectMeta>) -> ListResult {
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

/// Whether Lance overwrites the file at `path`: tags and branches (`_refs/`) and the hint naming
/// the latest version. Every other file is written once under a new name.
fn is_replaced_in_place(path: &Path) -> bool {
    path.parts().any(|part| part.as_ref() == "_refs")
        || path.filename() == Some("latest_version_hint.json")
}

pub(crate) fn failed(error: KrishivError) -> StoreError {
    StoreError::Generic {
        store: NAME,
        source: Box::new(error),
    }
}

fn missing(path: &Path) -> StoreError {
    StoreError::NotFound {
        path: path.to_string(),
        source: "no such object".into(),
    }
}

fn unsupported(what: &str) -> StoreError {
    StoreError::NotSupported {
        source: format!("{what} is not supported by this store").into(),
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
    use super::*;

    fn meta(path: &str) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: Default::default(),
            size: 1,
            e_tag: None,
            version: None,
        }
    }

    #[test]
    fn one_level_splits_objects_and_folders() {
        let listed = vec![meta("t/a"), meta("t/b/c"), meta("t/b/d/e"), meta("t2/x")];
        let level = one_level(&Path::from("t"), listed);
        assert_eq!(level.common_prefixes, [Path::from("t/b")]);
        let names: Vec<_> = level.objects.iter().map(|o| o.location.as_ref()).collect();
        assert_eq!(names, ["t/a"]);
    }

    #[test]
    fn only_refs_and_the_hint_are_replaced_in_place() {
        for (path, replaced) in [
            ("t/_refs/tags/v1.json", true),
            ("t/_versions/latest_version_hint.json", true),
            ("t/_versions/18446744073709551614.manifest", false),
            ("t/data/1.lance", false),
        ] {
            assert_eq!(is_replaced_in_place(&Path::from(path)), replaced, "{path}");
        }
    }

    #[test]
    fn known_files_forget_the_oldest() {
        let mut known = KnownFiles::default();
        for i in 0..=REMEMBERED_FILES {
            known.insert(meta(&format!("f{i}")));
        }
        assert!(known.get(&Path::from("f0")).is_none());
        assert!(known.get(&Path::from("f1")).is_some());
        known.remove(&Path::from("f1"));
        assert!(known.get(&Path::from("f1")).is_none());
        assert_eq!(known.files.len(), known.order.len());
    }
}
