// SPDX-License-Identifier: Apache-2.0
//! [`PlainFiles`]: [`StateFiles`] over a [`StateStore`]. It serves the writable object services. A local checkpoint
//! root needs the session's anchored store instead, because this one opens files by path and follows links.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{self, BoxFuture, FutureExt as _};
use futures::stream::{BoxStream, StreamExt as _};
use krishiv_common::error::KrishivUnsupportedFeature;
use object_store::path::Path;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt as _, PutMode, PutPayload};

use super::files::{Doomed, ListedFile, StateFiles, StoreError, Upload};
use super::retry::repeated;
use crate::backend::load_err;
use crate::store::StateStore;

/// How much of an object is read at once to compare it.
const COMPARE_BYTES: u64 = 1 << 20;

/// The files below `root` in an object store.
#[derive(Clone)]
pub struct PlainFiles {
    store: Arc<dyn ObjectStore>,
    root: Path,
    /// A directory of this machine: a failed create is final.
    local: bool,
}

impl fmt::Debug for PlainFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PlainFiles({}, {})", self.store, self.root)
    }
}

impl PlainFiles {
    /// The files of the checkpoint root `root` in `store`.
    #[must_use]
    pub fn new(store: StateStore, root: Path) -> Self {
        Self {
            local: store.is_local(),
            store: store.into_inner(),
            root,
        }
    }

    fn path(&self, name: &str) -> Path {
        (self.root.parts())
            .chain(Path::from(name).parts())
            .collect()
    }

    /// One create of `payload`, without a second look at an error.
    async fn put(&self, name: &str, payload: PutPayload) -> Result<(), StoreError> {
        let done = (self.store)
            .put_opts(&self.path(name), payload, PutMode::Create.into())
            .await;
        done.map(|_| ()).map_err(|e| failed(name, e))
    }

    /// Whether the object `name` consists of `payload`.
    async fn holds(&self, name: &str, payload: &PutPayload) -> Result<bool, StoreError> {
        let size = self.size(name).await?;
        if size != payload.content_length() as u64 {
            return Ok(false);
        }
        let mut wanted = payload.iter().flat_map(|chunk| chunk.iter());
        let mut at = 0;
        while at < size {
            let to = size.min(at + COMPARE_BYTES);
            let there = self.read(name, at..to).await?;
            if !there.iter().eq(wanted.by_ref().take(there.len())) {
                return Ok(false);
            }
            at = to;
        }
        Ok(true)
    }

    /// The name of `path` below the root.
    fn name(&self, path: &Path) -> Option<Arc<str>> {
        let parts: Vec<_> = path.prefix_match(&self.root)?.collect();
        let parts: Vec<&str> = parts.iter().map(AsRef::as_ref).collect();
        Some(Arc::from(parts.join("/")))
    }
}

fn failed(name: &str, e: object_store::Error) -> StoreError {
    let file = Arc::from(name);
    match e {
        object_store::Error::NotFound { .. } => StoreError::Missing { file },
        object_store::Error::AlreadyExists { .. } => StoreError::Exists { file },
        e @ (object_store::Error::NotSupported { .. }
        | object_store::Error::NotImplemented { .. }) => {
            let feature = format!("state file {name}: {e}");
            let cause = KrishivUnsupportedFeature { feature }.into();
            StoreError::Store(load_err(name, &e).with_cause(cause))
        }
        e => StoreError::Store(load_err(&format!("state file {name}"), &e)),
    }
}

/// A multipart upload. The parts of one that a killed process left are never visible; a lifecycle rule of the bucket
/// deletes them.
struct PlainUpload {
    name: Arc<str>,
    parts: Box<dyn MultipartUpload>,
}

impl Upload for PlainUpload {
    fn part(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), StoreError>> {
        let part = self.parts.put_part(PutPayload::from_iter(chunks));
        async move { part.await.map_err(|e| failed(&self.name, e)) }.boxed()
    }

    fn finish(mut self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        async move {
            let done = self.parts.complete().await;
            done.map(|_| ()).map_err(|e| failed(&self.name, e))
        }
        .boxed()
    }

    fn abort(mut self: Box<Self>) -> BoxFuture<'static, ()> {
        async move {
            // Parts that stay can never be read.
            let _ = self.parts.abort().await;
        }
        .boxed()
    }
}

impl StateFiles for PlainFiles {
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        async move {
            let payload = &PutPayload::from_iter(chunks);
            if self.local {
                return self.put(name, payload.clone()).await;
            }
            repeated(|| async move {
                match self.put(name, payload.clone()).await {
                    // No other store uses the name, so it can be our own request, whose answer was lost.
                    Err(StoreError::Exists { .. }) if self.holds(name, payload).await? => Ok(()),
                    done => done,
                }
            })
            .await
        }
        .boxed()
    }

    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>> {
        async move {
            let path = &self.path(name);
            let start = || async move {
                let parts = self.store.put_multipart(path).await;
                parts.map_err(|e| failed(name, e))
            };
            // A start whose answer was lost leaves an upload without parts, which nobody can see.
            let parts = if self.local {
                start().await
            } else {
                repeated(start).await
            }?;
            let upload = PlainUpload {
                name: Arc::from(name),
                parts,
            };
            Ok(Box::new(upload) as Box<dyn Upload>)
        }
        .boxed()
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        async move {
            let path = self.path(name);
            let want = range.end.saturating_sub(range.start);
            let short = |has: u64| StoreError::Damaged {
                file: Arc::from(name),
                cause: format!("it ends at byte {has}, before byte {}", range.end),
            };
            if want == 0 {
                return Ok(Bytes::new());
            }
            match self.store.get_range(&path, range.clone()).await {
                Ok(bytes) if bytes.len() as u64 == want => Ok(bytes),
                Ok(bytes) => Err(short(range.start + bytes.len() as u64)),
                Err(e @ object_store::Error::NotFound { .. }) => Err(failed(name, e)),
                // A range that starts behind the end is an error of its own in every store: ask for the size.
                Err(e) => match self.store.head(&path).await {
                    Ok(meta) if meta.size < range.end => Err(short(meta.size)),
                    _ => Err(failed(name, e)),
                },
            }
        }
        .boxed()
    }

    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>> {
        async move {
            let meta = self.store.head(&self.path(name)).await;
            Ok(meta.map_err(|e| failed(name, e))?.size)
        }
        .boxed()
    }

    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>> {
        self.store
            .list(Some(&self.path(dir)))
            .filter_map(move |meta| {
                future::ready(match meta {
                    Ok(meta) => self.name(&meta.location).map(|name| {
                        Ok(ListedFile {
                            name,
                            size: meta.size,
                        })
                    }),
                    Err(object_store::Error::NotFound { .. }) => None,
                    Err(e) => Some(Err(failed(dir, e))),
                })
            })
            .boxed()
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        async move {
            match self.store.delete(&self.path(name)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(failed(name, e)),
            }
        }
        .boxed()
    }

    /// An object service has no directories.
    fn sync_dir<'a>(&'a self, _dir: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        future::ready(Ok(())).boxed()
    }

    /// An object service has no staging files.
    fn sweep_staging<'a>(
        &'a self,
        _dir: &'a str,
        _doomed: Doomed,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        future::ready(Ok(())).boxed()
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt as _;
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn a_name_is_created_once_and_read_back_in_ranges() {
        let store = StateStore::for_tests(Arc::new(InMemory::new()));
        let files = PlainFiles::new(store, Path::from("a/root"));
        let chunks = || vec![Bytes::from_static(b"01"), Bytes::from_static(b"234")];
        files.create("d/x", chunks()).await.unwrap();
        // The same bytes again count as an own create whose answer was lost.
        files.create("d/x", chunks()).await.unwrap();
        let other = vec![Bytes::from_static(b"01235")];
        let again = files.create("d/x", other).await;
        assert!(matches!(again, Err(StoreError::Exists { file }) if &*file == "d/x"));
        assert_eq!(files.size("d/x").await.unwrap(), 5);
        assert_eq!(&files.read("d/x", 1..4).await.unwrap()[..], b"123");
        for past in [3..6, 5..6, 8..9] {
            let read = files.read("d/x", past).await;
            assert!(matches!(read, Err(StoreError::Damaged { .. })), "{read:?}");
        }
        let gone = files.read("d/y", 0..1).await;
        assert!(matches!(gone, Err(StoreError::Missing { .. })));
        let size = files.size("d/y").await;
        assert!(matches!(size, Err(StoreError::Missing { .. })));
        files.create("e/z", chunks()).await.unwrap();
        let listed: Vec<_> = files.list("d").try_collect().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!((&*listed[0].name, listed[0].size), ("d/x", 5));
        files.delete("d/x").await.unwrap();
        files.delete("d/x").await.unwrap();
        assert!(files.list("d").next().await.is_none());
    }

    #[tokio::test]
    async fn a_local_directory_takes_no_second_create_for_the_first() {
        let dir = tempfile::tempdir().unwrap();
        let files = PlainFiles::new(StateStore::local(dir.path()).unwrap(), Path::from("r"));
        let chunks = || vec![Bytes::from_static(b"01")];
        files.create("x", chunks()).await.unwrap();
        let again = files.create("x", chunks()).await;
        assert!(matches!(again, Err(StoreError::Exists { .. })), "{again:?}");
    }

    #[tokio::test]
    async fn an_upload_is_visible_only_once_it_is_finished() {
        let store = StateStore::for_tests(Arc::new(InMemory::new()));
        let files = PlainFiles::new(store, Path::from("a/root"));
        let part = |byte: u8, len| vec![Bytes::from(vec![byte; len]), Bytes::from_static(b"|")];
        for end in ["drop", "abort", "finish"] {
            let mut upload = files.upload("d/x").await.unwrap();
            upload.part(part(1, 5 << 20)).await.unwrap();
            upload.part(part(2, 3)).await.unwrap();
            let size = files.size("d/x").await;
            assert!(matches!(size, Err(StoreError::Missing { .. })), "{end}");
            assert!(files.list("d").next().await.is_none(), "{end}");
            match end {
                "drop" => drop(upload),
                "abort" => upload.abort().await,
                _ => upload.finish().await.unwrap(),
            }
            let there = files.list("d").next().await.is_some();
            assert_eq!(there, end == "finish", "{end}");
        }
        let first = (5 << 20) + 1;
        assert_eq!(files.size("d/x").await.unwrap(), first + 4);
        let read = files.read("d/x", first - 2..first + 4).await.unwrap();
        assert_eq!(&read[..], [1, b'|', 2, 2, 2, b'|']);
    }
}
