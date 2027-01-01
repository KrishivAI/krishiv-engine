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
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::{FileRef, IoContext, PutIfAbsent, StoreId, VersionToken, scan_path};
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
        meta.ok_or_else(|| missing(&self.id, path, "no such object".into()))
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
            if e.error_class() == ErrorClass::FailedReadFileFileNotExist {
                return missing(&self.id, &meta.location, Box::new(e));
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
        self.known().remove(location);
        let upload = self.ctx.upload(&self.id, location.clone());
        // A read during the upload may have remembered the file that was there before.
        let (known, path) = (Arc::clone(&self.known), location.clone());
        let forget = move || {
            known
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&path);
        };
        Ok(Box::new(OrderedUpload::new(
            upload.map_err(failed)?,
            forget,
        )))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.may_read(location)?;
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

    /// The whole listing is held at once, reserved from the query's memory until it is read.
    /// `list_with_delimiter` also lists everything below `prefix` and keeps one level.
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

/// Names the file as the engine's own errors do: Lance keeps the path and drops `source`.
fn missing(
    store: &StoreId,
    path: &Path,
    source: Box<dyn std::error::Error + Send + Sync>,
) -> StoreError {
    let file = FileRef {
        store: store.clone(),
        path: path.clone(),
        size: 0,
        version: VersionToken::Immutable,
        modified_micros: None,
    };
    StoreError::NotFound {
        path: scan_path(&file.display_path()).into_owned(),
        source,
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
    use krishiv_io::{IoConfig, IoScheduler};
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, UpdateVersion};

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

    /// A store for the table in `t`, and the objects behind it.
    fn table_store() -> (IoStore, Arc<InMemory>) {
        let inner = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("memory://t");
        sched.register_store(id.clone(), Arc::clone(&inner) as Arc<dyn ObjectStore>);
        let url = "s3://b/t".parse().unwrap();
        let places = Places::new(&url, Some(Path::from("t")), Arc::new(|_, _| false));
        (IoStore::new(sched.context(), id, places), inner)
    }

    /// A read while the upload runs remembers the old file's size.
    #[tokio::test]
    async fn a_file_replaced_by_an_upload_is_looked_up_again() {
        let (store, inner) = table_store();
        let path = Path::from("t/a");
        inner.put(&path, "old".into()).await.unwrap();
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload.put_part("longer".into()).await.unwrap();
        let read = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(read, "old");
        upload.complete().await.unwrap();
        let read = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(read, "longer");
    }

    #[tokio::test]
    async fn a_file_replaced_or_deleted_behind_us_is_looked_up_again() {
        let (store, inner) = table_store();
        let path = Path::from("t/a");
        inner.put(&path, "old".into()).await.unwrap();
        assert_eq!(store.get_range(&path, 0..3).await.unwrap(), "old");

        inner.put(&path, "newer".into()).await.unwrap();
        // The size and tag it remembers are those of the old file.
        store.get_range(&path, 0..3).await.unwrap_err();
        assert_eq!(store.get_range(&path, 0..5).await.unwrap(), "newer");

        inner.delete(&path).await.unwrap();
        for _ in 0..2 {
            let gone = store.get_range(&path, 0..5).await.unwrap_err();
            let StoreError::NotFound { path, .. } = &gone else {
                panic!("{gone:?}");
            };
            assert_eq!(path, "memory://t/t/a");
        }
        inner.put(&path, "back".into()).await.unwrap();
        assert_eq!(store.get_range(&path, 0..4).await.unwrap(), "back");
    }

    #[tokio::test]
    async fn a_file_is_created_once() {
        let (store, _) = table_store();
        let path = Path::from("t/_versions/1.manifest");
        let create = || store.put_opts(&path, "one".into(), PutMode::Create.into());
        create().await.unwrap();
        let again = create().await.unwrap_err();
        assert!(
            matches!(again, StoreError::AlreadyExists { .. }),
            "{again:?}"
        );
        assert_eq!(store.get_range(&path, 0..3).await.unwrap(), "one");
    }

    #[tokio::test]
    async fn what_the_scheduler_cannot_do_is_refused() {
        let (store, _) = table_store();
        let (a, b) = (Path::from("t/a"), Path::from("t/b"));
        store
            .put(&a, "abc".into(), PutMode::Overwrite)
            .await
            .unwrap();
        let update = PutMode::Update(UpdateVersion {
            e_tag: None,
            version: None,
        });
        let version = GetOptions {
            version: Some("1".to_owned()),
            ..GetOptions::default()
        };
        for refused in [
            store.put_opts(&a, "x".into(), update.into()).await.err(),
            store.copy(&a, &b).await.err(),
            store.get_opts(&a, version).await.err(),
        ] {
            assert!(
                matches!(refused, Some(StoreError::NotSupported { .. })),
                "{refused:?}"
            );
        }
    }

    #[tokio::test]
    async fn deletes_are_checked_one_by_one_and_answered_in_order() {
        let (store, inner) = table_store();
        let paths = ["t/a", "u/x", "t/b"].map(Path::from);
        for path in &paths {
            inner.put(path, "abc".into()).await.unwrap();
        }
        let asked = stream::iter(paths.clone().map(Ok)).boxed();
        let deleted: Vec<_> = store.delete_stream(asked).collect().await;
        assert_eq!(deleted.len(), 3);
        assert_eq!(deleted[0].as_ref().unwrap(), &paths[0]);
        assert!(deleted[1].is_err());
        assert_eq!(deleted[2].as_ref().unwrap(), &paths[2]);
        let left: Vec<_> = inner.list(None).try_collect().await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].location, paths[1]);
    }

    #[tokio::test]
    async fn names_with_special_characters_are_kept() {
        let (store, _) = table_store();
        for name in ["t/a b", "t/50%", "t/k=\u{e9}+1", "t/x#y?z"] {
            let path = Path::from(name);
            store
                .put(&path, "abc".into(), PutMode::Overwrite)
                .await
                .unwrap();
            assert_eq!(store.get_range(&path, 0..3).await.unwrap(), "abc");
            let listed: Vec<_> = store
                .list(Some(&Path::from("t")))
                .try_collect()
                .await
                .unwrap();
            assert!(listed.iter().any(|meta| meta.location == path), "{name}");
        }
    }
}
