// SPDX-License-Identifier: Apache-2.0
//! Tests of the snapshot check: what each depth finds, what it calls damage and what the store's fault.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use futures::stream::BoxStream;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_types::stream::{EpochId, QueryId};

use super::super::{
    MIN_SLATEDB_FORMAT_VERSION, SLATEDB_FORMAT_VERSION, SlateDbOptions, StateStore,
};
use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::key::{StateSlot, encode_key};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId};

const DEPTHS: [VerifyDepth; 2] = [VerifyDepth::Structure, VerifyDepth::Full];

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

/// An in-memory store whose reads of `compacted/` files fail while `down` is set, and those of manifests while
/// `manifests_down` is.
#[derive(Debug, Default)]
struct FlakyStore {
    inner: InMemory,
    down: AtomicBool,
    manifests_down: AtomicBool,
}

impl fmt::Display for FlakyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FlakyStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FlakyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.down.load(Ordering::SeqCst) && location.as_ref().contains("/compacted/") {
            return Err(object_store::Error::Generic {
                store: "FlakyStore",
                source: "down".into(),
            });
        }
        if self.manifests_down.load(Ordering::SeqCst) && location.as_ref().contains("/manifest/") {
            // An error SlateDB does not retry.
            return Err(object_store::Error::NotSupported {
                source: "manifests down".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A backend over a store the test can damage, and one committed snapshot of it.
struct Fixture {
    store: Arc<FlakyStore>,
    backend: SlateDbBackend,
    snapshot: StateSnapshot,
    /// Kept open: closing the writer is not part of these tests.
    writer: Box<dyn StateHandle>,
}

async fn commit(h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    for g in 0..16 {
        let group = KeyGroup::new(g).unwrap_or_else(|| unreachable!());
        let key = encode_key(group, S, format!("k{epoch}").as_bytes());
        h.put(key, Bytes::from(vec![b'v'; 600]));
    }
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

async fn fixture() -> Fixture {
    let store = Arc::new(FlakyStore::default());
    let shared: Arc<dyn ObjectStore> = Arc::<FlakyStore>::clone(&store);
    let backend = SlateDbBackend::new(
        StateStore::for_tests(shared),
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let mut writer = backend
        .open(&ns(), 1, 0..16, &slots(), None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let snapshot = commit(&mut *writer, 1).await;
    Fixture {
        store,
        backend,
        snapshot,
        writer,
    }
}

impl Fixture {
    async fn verify(&self, depth: VerifyDepth) -> Result<(), VerifyError> {
        self.backend.verify(&self.snapshot, depth).await
    }

    /// The snapshot's files, at least one.
    async fn files(&self) -> Vec<SnapshotFile> {
        let handle = readable(&self.snapshot).unwrap_or_else(|e| panic!("{e:?}"));
        let files = self
            .backend
            .snapshot_files(&handle)
            .await
            .unwrap_or_else(|e| panic!("{e:?}"));
        assert!(!files.is_empty(), "the snapshot names no file");
        files
    }

    async fn bytes(&self, path: &Path) -> Vec<u8> {
        let got = self.store.get(path).await.unwrap_or_else(|e| panic!("{e}"));
        got.bytes().await.unwrap_or_else(|e| panic!("{e}")).to_vec()
    }

    async fn overwrite(&self, path: &Path, bytes: Vec<u8>) {
        self.store
            .put(path, PutPayload::from(bytes))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }

    async fn flip(&self, path: &Path, at: usize) {
        let mut bytes = self.bytes(path).await;
        bytes[at] ^= 0xff;
        self.overwrite(path, bytes).await;
    }

    async fn remove(&self, path: &Path) {
        self.store
            .delete(path)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }

    /// Every manifest object of the store.
    async fn manifests(&self) -> Vec<Path> {
        let all: Vec<_> = self
            .store
            .list(None)
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut paths: Vec<_> = all
            .into_iter()
            .map(|m| m.location)
            .filter(|p| p.as_ref().contains("/manifest/"))
            .collect();
        paths.sort();
        paths
    }
}

#[track_caller]
fn assert_damaged(got: Result<(), VerifyError>, name: &str) {
    match got {
        Err(VerifyError::Damaged { file, .. }) => {
            assert!(file.contains(name), "{file} is not {name}");
        }
        other => panic!("expected damage of {name}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_intact_snapshot_passes_and_the_check_writes_nothing() {
    let f = fixture().await;
    let before = f.manifests().await;
    for depth in DEPTHS {
        f.verify(depth)
            .await
            .unwrap_or_else(|e| panic!("{depth:?}: {e:?}"));
    }
    assert_eq!(f.manifests().await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_is_named() {
    let f = fixture().await;
    let path = f.files().await[0].path.clone();
    f.remove(&path).await;
    for depth in DEPTHS {
        match f.verify(depth).await {
            Err(VerifyError::Missing { file }) => assert_eq!(file, path.to_string()),
            other => panic!("{depth:?}: {other:?}"),
        }
    }
}

/// Lost state may be rebuilt, damaged state may not, so a file that is gone must not hide a damaged one.
#[tokio::test(flavor = "multi_thread")]
async fn damage_is_reported_before_a_missing_file() {
    let mut f = fixture().await;
    f.snapshot = commit(&mut *f.writer, 2).await;
    let paths: Vec<_> = f.files().await.into_iter().map(|s| s.path).collect();
    assert!(paths.len() > 1, "{paths:?}");
    for (gone, cut) in [(0, paths.len() - 1), (paths.len() - 1, 0)] {
        let (gone, cut) = (&paths[gone], &paths[cut]);
        let (lost, whole) = (f.bytes(gone).await, f.bytes(cut).await);
        f.remove(gone).await;
        f.overwrite(cut, whole[..whole.len() / 2].to_vec()).await;
        for depth in DEPTHS {
            assert_damaged(f.verify(depth).await, cut.as_ref());
        }
        f.overwrite(cut, whole).await;
        for depth in DEPTHS {
            match f.verify(depth).await {
                Err(VerifyError::Missing { file }) => assert_eq!(file, gone.to_string()),
                other => panic!("{depth:?}: {other:?}"),
            }
        }
        f.overwrite(gone, lost).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_file_is_damage_at_both_depths() {
    let f = fixture().await;
    let path = f.files().await[0].path.clone();
    let whole = f.bytes(&path).await;
    for len in [whole.len() / 2, 3, 0] {
        f.overwrite(&path, whole[..len].to_vec()).await;
        for depth in DEPTHS {
            assert_damaged(f.verify(depth).await, path.as_ref());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_index_is_found_by_the_structure_check() {
    let f = fixture().await;
    let file = &f.files().await[0];
    let at = usize::try_from(file.sst.info.index_offset).unwrap_or_else(|e| panic!("{e}"));
    f.flip(&file.path, at).await;
    for depth in DEPTHS {
        assert_damaged(f.verify(depth).await, file.path.as_ref());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_block_is_found_by_the_full_check_only() {
    let f = fixture().await;
    let path = f.files().await[0].path.clone();
    f.flip(&path, 0).await;
    f.verify(VerifyDepth::Structure)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert_damaged(f.verify(VerifyDepth::Full).await, path.as_ref());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_files_of_the_instance_a_clone_came_from_are_checked() {
    let mut f = fixture().await;
    let parent = f.files().await[0].path.clone();
    let mut clone = f
        .backend
        .open(
            &ns(),
            2,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&f.snapshot)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    f.snapshot = commit(&mut *clone, 2).await;
    for depth in DEPTHS {
        f.verify(depth)
            .await
            .unwrap_or_else(|e| panic!("{depth:?}: {e:?}"));
    }
    let paths: Vec<_> = f.files().await.into_iter().map(|s| s.path).collect();
    assert!(paths.contains(&parent), "{paths:?} lacks {parent}");
    assert!(paths.len() > 1, "the clone's own file is not listed");
    f.flip(&parent, 0).await;
    assert_damaged(f.verify(VerifyDepth::Full).await, parent.as_ref());
}

#[tokio::test(flavor = "multi_thread")]
async fn cut_and_missing_manifests_are_not_store_failures() {
    let f = fixture().await;
    let manifests = f.manifests().await;
    for path in &manifests {
        let whole = f.bytes(path).await;
        f.overwrite(path, whole[..whole.len() / 2].to_vec()).await;
    }
    for depth in DEPTHS {
        assert_damaged(f.verify(depth).await, "manifest");
    }
    for path in &manifests {
        f.remove(path).await;
    }
    for depth in DEPTHS {
        match f.verify(depth).await {
            Err(VerifyError::Missing { file }) => assert!(file.contains("manifest"), "{file}"),
            other => panic!("{depth:?}: {other:?}"),
        }
    }
}

/// The error names the store, so that nobody takes it for damaged state.
fn assert_store_failed(got: Result<(), VerifyError>) {
    let Err(VerifyError::Store(error)) = got else {
        panic!("{got:?}");
    };
    let named = |e: &KrishivError| e.error_class() == ErrorClass::KrishivObjectStoreRequestFailed;
    assert!(error.causes().any(named), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_failure_is_not_damage() {
    let f = fixture().await;
    f.store.down.store(true, Ordering::SeqCst);
    for depth in DEPTHS {
        let got = f.verify(depth).await;
        assert_store_failed(got);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_manifest_is_a_store_failure() {
    let f = fixture().await;
    f.store.manifests_down.store(true, Ordering::SeqCst);
    for depth in DEPTHS {
        let got = f.verify(depth).await;
        assert_store_failed(got);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_with_wrong_bytes_is_damage() {
    let mut f = fixture().await;
    let mut handle = f.snapshot.handle.to_vec();
    handle[0] ^= 0xff;
    f.snapshot.handle = handle.into();
    for depth in DEPTHS {
        assert_damaged(f.verify(depth).await, "state snapshot");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_of_a_foreign_backend_or_version_never_falls_back() {
    let mut f = fixture().await;
    let intact = f.snapshot.clone();
    for (backend, version) in [
        ("memory", SLATEDB_FORMAT_VERSION),
        (SLATEDB_BACKEND, SLATEDB_FORMAT_VERSION + 1),
        (SLATEDB_BACKEND, MIN_SLATEDB_FORMAT_VERSION - 1),
    ] {
        f.snapshot = StateSnapshot::new(
            ns(),
            intact.groups.clone(),
            intact.epoch,
            backend,
            version,
            &intact.handle,
        );
        for depth in DEPTHS {
            let got = f.verify(depth).await;
            assert!(matches!(got, Err(VerifyError::Store(_))), "{got:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_file_of_a_snapshot_can_be_read_alone() {
    let mut f = fixture().await;
    let parent = f
        .backend
        .files_of(&f.snapshot)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"));
    let mut clone = f
        .backend
        .open(
            &ns(),
            2,
            0..16,
            &slots(),
            Restore::for_tests(std::slice::from_ref(&f.snapshot)),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    f.snapshot = commit(&mut *clone, 2).await;
    let files = f
        .backend
        .files_of(&f.snapshot)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"));
    assert!(files.len() > parent.len());
    assert!(parent.iter().all(|file| files.contains(file)), "{files:?}");
    for (name, size) in &files {
        assert!(name.starts_with("state/"), "{name}");
        let path = f.backend.full(&Path::from(name.as_str()));
        assert_eq!(f.bytes(&path).await.len() as u64, *size);
        f.backend
            .verify_file(name)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
    }

    let name = &files[0].0;
    let path = f.backend.full(&Path::from(name.as_str()));
    f.flip(&path, 0).await;
    assert_damaged(f.backend.verify_file(name).await, name);
    f.remove(&path).await;
    let got = f.backend.verify_file(name).await;
    assert!(matches!(got, Err(VerifyError::Missing { .. })), "{got:?}");
    assert_damaged(f.backend.verify_file("state/notes.txt").await, "notes.txt");
}
