// SPDX-License-Identifier: Apache-2.0
//! SlateDB backend tests of its own (the shared conformance suite is in `tests/`).

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::BoxStream;
use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::key::encode_key;
use crate::snapshot::{KeyGroup, StateOperatorId};

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
        name: Arc::from("agg"),
    }
}

fn key(g: u32, k: &str) -> Bytes {
    encode_key(
        KeyGroup::new(g).unwrap_or_else(|| unreachable!()),
        k.as_bytes(),
    )
}

fn backend() -> SlateDbBackend {
    SlateDbBackend::new(
        Arc::new(InMemory::new()),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn flushed_writes_are_invisible_until_commit_and_restore_sees_the_epoch() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 0..16, None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let a = key(1, "a");
    h.put(a.clone(), Bytes::from_static(b"1"));
    h.flush().await.unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![None]);
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(a.clone(), Bytes::from_static(b"2"));
    h.flush().await.unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
    let _s2 = h
        .commit_epoch(EpochId(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = h
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
    let r = b
        .open(&ns, 0..16, Some(&s1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = r
        .multi_get(&[KeyRef(&a)], EpochId(5))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_range_and_narrower_restore() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 0..16, None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for (g, k) in [(1, "a"), (1, "b"), (2, "c"), (9, "d")] {
        h.put(key(g, k), Bytes::from_static(b"v"));
    }
    h.delete_range(KeyRef(&key(1, "b")), KeyRef(&key(2, "d")));
    let s = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rows: Vec<_> = h
        .scan_range(KeyRef(&key(0, "")), KeyRef(&key(16, "")), EpochId(1))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let keys: Vec<_> = rows.into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![key(1, "a"), key(9, "d")]);
    let r = b
        .open(&ns, 8..16, Some(&s))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rows: Vec<_> = r
        .scan_range(KeyRef(&key(0, "")), KeyRef(&key(16, "")), EpochId(1))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows.len(), 1);
    let mut bad = s.clone();
    bad.checksum ^= 1;
    assert!(b.open(&ns, 0..16, Some(&bad)).await.is_err());

    // D5: the checksum covers the version. A version flipped in place is damage (a fall-back),
    // a newer version with its checksum intact is the hard version error.
    let class = |snap: StateSnapshot| {
        let b = &b;
        let ns = &ns;
        async move {
            match b.open(ns, 0..16, Some(&snap)).await {
                Ok(_) => panic!("opened a snapshot of format {}", snap.format_version),
                Err(e) => e.error_class(),
            }
        }
    };
    let mut flipped = s.clone();
    flipped.format_version = SLATEDB_FORMAT_VERSION + 1;
    assert_eq!(
        class(flipped).await,
        ErrorClass::CannotLoadStateStoreUncategorized
    );
    let newer = StateSnapshot::new(
        ns.clone(),
        s.groups.clone(),
        &s.backend,
        SLATEDB_FORMAT_VERSION + 1,
        &s.handle,
    );
    assert_eq!(
        class(newer).await,
        ErrorClass::CannotLoadStateStoreUnexpectedVersion
    );
}

/// The fencing test (S0 §5.1; named in the PR for S7's review): a second SlateDB writer on the same
/// instance fences the handle's writer. Its next commit fails with `CANNOT_WRITE_STATE_STORE`, the cause
/// says it was fenced, and the handle stays broken; the last committed snapshot still restores.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_writer_on_the_instance_fences_the_first() {
    let b = backend();
    let ns = ns();
    let mut h = b
        .open(&ns, 0..16, None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let a = key(1, "a");
    h.put(a.clone(), Bytes::from_static(b"1"));
    let s1 = h
        .commit_epoch(EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let rel = SlateHandle::decode(&s1.handle)
        .unwrap_or_else(|| panic!("handle"))
        .path;
    let rel = Path::parse(&rel).unwrap_or_else(|e| panic!("{e}"));
    let newer = b.open_writer(&rel).await.unwrap_or_else(|e| panic!("{e}"));
    h.put(a.clone(), Bytes::from_static(b"2"));
    let err = h
        .commit_epoch(EpochId(2))
        .await
        .err()
        .unwrap_or_else(|| panic!("fenced commit succeeded"));
    assert_eq!(
        err.error_class(),
        ErrorClass::CannotWriteStateStoreCannotCommit
    );
    assert!(
        err.causes().any(|c| c.message().contains("fenced")),
        "cause names the fence: {err:?}"
    );
    h.put(a.clone(), Bytes::from_static(b"3"));
    assert!(
        h.commit_epoch(EpochId(3)).await.is_err(),
        "the handle stays broken"
    );
    drop(newer.close().await);
    let r = b
        .open(&ns, 0..16, Some(&s1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let got = r
        .multi_get(&[KeyRef(&a)], EpochId(1))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got, vec![Some(Bytes::from_static(b"1"))]);
}

/// An object store whose writes wait while `held` is set.
#[derive(Debug)]
struct HoldStore {
    inner: InMemory,
    held: tokio::sync::watch::Sender<bool>,
}

impl fmt::Display for HoldStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HoldStore")
    }
}

impl HoldStore {
    async fn wait(&self) {
        let mut rx = self.held.subscribe();
        drop(rx.wait_for(|held| !held).await);
    }
}

#[async_trait::async_trait]
impl ObjectStore for HoldStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.wait().await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.wait().await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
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
        self.wait().await;
        self.inner.copy_opts(from, to, options).await
    }
}

/// The durability test (S0 §5.1 invariant; named in the PR for S7's review): `commit_epoch` does not
/// resolve while the object store holds back writes, and resolves once they go through.
#[tokio::test(flavor = "multi_thread")]
async fn commit_waits_until_its_objects_are_durable() {
    let (held, _) = tokio::sync::watch::channel(false);
    let store = Arc::new(HoldStore {
        inner: InMemory::new(),
        held,
    });
    let b = SlateDbBackend::new(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        Path::from("q1"),
        &SlateDbOptions::default(),
    );
    let ns = ns();
    let mut h = b
        .open(&ns, 0..16, None)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    h.put(key(1, "a"), Bytes::from_static(b"1"));
    store.held.send_replace(true);
    let commit = tokio::spawn(async move {
        let r = h.commit_epoch(EpochId(1)).await.map(|_| ());
        (h, r)
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !commit.is_finished(),
        "commit resolved while its writes were held"
    );
    store.held.send_replace(false);
    let (_h, r) = commit.await.unwrap_or_else(|e| panic!("{e}"));
    r.unwrap_or_else(|e| panic!("{e}"));
}
