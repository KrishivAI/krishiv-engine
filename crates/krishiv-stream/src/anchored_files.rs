// SPDX-License-Identifier: Apache-2.0
//! [`AnchoredFiles`]: the files of the shared state store in a checkpoint root on this machine.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt as _};
use futures::stream::BoxStream;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_io::BeneathStore;
use krishiv_io::io::StagingSweep as _;
use krishiv_state::StateStore;
use krishiv_state::native::files::{Doomed, ListedFile, StateFiles, StoreError, Upload};
use krishiv_state::native::plain::PlainFiles;
use object_store::ObjectStore;
use object_store::path::Path;

/// The checkpoint root `dir` in a store that was opened once at a directory above it and follows no link. A write
/// that succeeds is on disk, the file and the names of its directories up to that anchor.
#[derive(Clone)]
pub struct AnchoredFiles {
    files: PlainFiles,
    store: BeneathStore,
    dir: Path,
}

impl fmt::Debug for AnchoredFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AnchoredFiles").field(&self.dir).finish()
    }
}

impl AnchoredFiles {
    /// The files below `dir` in `store`, whose writes are made durable here if they are not yet.
    #[must_use]
    pub fn new(store: &BeneathStore, dir: Path) -> Self {
        let store = store.durable();
        let shared: Arc<dyn ObjectStore> = Arc::new(store.clone());
        let files = PlainFiles::new(StateStore::anchored(shared, dir.clone()), Path::default());
        Self { files, store, dir }
    }

    fn at(&self, name: &str) -> Path {
        (self.dir.parts()).chain(Path::from(name).parts()).collect()
    }
}

/// A failed call on the directory `dir`.
fn failed(what: &str, dir: &str, e: &dyn std::error::Error) -> StoreError {
    let message = format!("cannot {what} the state directory {dir}: {e}");
    let cause = KrishivError::from(InternalError { message });
    StoreError::Store(KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(cause))
}

impl StateFiles for AnchoredFiles {
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.files.create(name, chunks)
    }

    /// The parts go to one staging file; `finish` syncs it, gives it its name and syncs the directories.
    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>> {
        self.files.upload(name)
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        self.files.read(name, range)
    }

    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>> {
        self.files.size(name)
    }

    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>> {
        self.files.list(dir)
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.files.delete(name)
    }

    fn sync_dir<'a>(&'a self, dir: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        async move {
            let synced = self.store.sync_dirs(vec![self.at(dir)]).await;
            synced.map_err(|e| failed("sync", dir, &e))
        }
        .boxed()
    }

    fn sweep_staging<'a>(
        &'a self,
        dir: &'a str,
        doomed: Doomed,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        async move {
            let (store, at) = (self.store.clone(), self.at(dir));
            let walk = tokio::task::spawn_blocking(move || {
                store.sweep_staging(&at, &|name, changed| doomed(name, changed.into()))
            });
            match walk.await {
                Ok(swept) => swept.map_err(|e| failed("sweep", dir, &e)),
                Err(e) => Err(failed("sweep", dir, &e)),
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use futures::TryStreamExt as _;

    use super::*;

    fn anchored(at: &std::path::Path) -> AnchoredFiles {
        let store = BeneathStore::anchor(at).unwrap();
        let names: Vec<String> = at
            .components()
            .filter_map(|c| match c {
                std::path::Component::Normal(name) => Some(name.to_str().unwrap().to_owned()),
                _ => None,
            })
            .collect();
        AnchoredFiles::new(&store, krishiv_io::local_object_path(&names).unwrap())
    }

    async fn names(files: &AnchoredFiles, dir: &str) -> Vec<String> {
        let listed: Vec<ListedFile> = files.list(dir).try_collect().await.unwrap();
        let mut names: Vec<String> = listed.iter().map(|f| f.name.to_string()).collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn names_are_relative_to_the_checkpoint_root() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let files = anchored(&root);
        let chunks = || vec![Bytes::from_static(b"01"), Bytes::from_static(b"234")];
        files.create("state/shared/x", chunks()).await.unwrap();
        assert_eq!(
            std::fs::read(root.join("state/shared/x")).unwrap(),
            b"01234"
        );
        let again = files.create("state/shared/x", chunks()).await;
        assert!(matches!(again, Err(StoreError::Exists { .. })), "{again:?}");
        assert_eq!(files.read("state/shared/x", 1..4).await.unwrap(), "123");
        assert_eq!(names(&files, "state").await, ["state/shared/x"]);
        files.sync_dir("state/shared").await.unwrap();
        assert!(files.sync_dir("state/none").await.is_err());
        files.delete("state/shared/x").await.unwrap();
        files.delete("state/shared/x").await.unwrap();
        assert_eq!(names(&files, "state").await, [""; 0]);
    }

    #[tokio::test]
    async fn a_dead_writers_staging_files_are_swept_as_told() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let files = anchored(&root);
        files
            .create("s/a/x", vec![Bytes::from_static(b"x")])
            .await
            .unwrap();
        for name in ["s/a/.y#1", "s/a/.z#2", ".w#3"] {
            std::fs::write(root.join(name), b"part").unwrap();
        }
        assert_eq!(names(&files, "s").await, ["s/a/x"]);
        let soon = SystemTime::now() + Duration::from_secs(60);
        let doomed: Doomed = Arc::new(move |name, changed| name == ".y#1" && changed < soon);
        files.sweep_staging("s", doomed).await.unwrap();
        assert!(!root.join("s/a/.y#1").exists());
        // Not doomed, and not below the directory.
        assert!(root.join("s/a/.z#2").exists() && root.join(".w#3").exists());
        files
            .sweep_staging("none", Arc::new(|_, _| true))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_upload_is_one_staging_file_until_it_is_finished() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let files = anchored(&root);
        let in_dir = || std::fs::read_dir(root.join("s")).unwrap().count();
        let part = |bytes: &'static [u8]| vec![Bytes::from_static(bytes)];

        let mut upload = files.upload("s/x").await.unwrap();
        upload.part(part(b"012")).await.unwrap();
        upload.part(part(b"34")).await.unwrap();
        assert_eq!((names(&files, "s").await.len(), in_dir()), (0, 1));
        // The sweep finds what a killed process would leave.
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let doomed: Doomed = {
            let seen = Arc::clone(&seen);
            Arc::new(move |name, _| {
                seen.lock().unwrap().push(name.to_owned());
                false
            })
        };
        files.sweep_staging("s", doomed).await.unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);
        upload.finish().await.unwrap();
        assert_eq!(
            (names(&files, "s").await, in_dir()),
            (vec!["s/x".to_owned()], 1)
        );
        assert_eq!(files.read("s/x", 0..5).await.unwrap(), "01234");

        let mut upload = files.upload("s/y").await.unwrap();
        upload.part(part(b"0")).await.unwrap();
        upload.abort().await;
        assert_eq!(in_dir(), 1);
    }

    #[tokio::test]
    async fn a_link_in_the_checkpoint_root_is_not_followed() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let (inside, outside) = (root.join("q"), root.join("other"));
        std::fs::create_dir(&inside).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("x"), b"x").unwrap();
        std::os::unix::fs::symlink(&outside, inside.join("s")).unwrap();
        let files = anchored(&inside);
        assert!(files.read("s/x", 0..1).await.is_err());
        assert!(files.create("s/y", vec![Bytes::new()]).await.is_err());
        assert!(!outside.join("y").exists());
    }
}
