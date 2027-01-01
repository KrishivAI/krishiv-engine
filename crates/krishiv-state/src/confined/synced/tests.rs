// SPDX-License-Identifier: Apache-2.0
use std::sync::atomic::{AtomicBool, Ordering};

use object_store::memory::InMemory;

use super::super::Confined;
use super::*;

/// Records the files it is asked to sync, and fails or replaces the file on demand.
#[derive(Debug, Default)]
struct Disk {
    synced: Mutex<Vec<String>>,
    broken: AtomicBool,
    /// Whether its errors stay.
    ended: AtomicBool,
    /// Replaced by the next sync, as by another writer.
    replace: Mutex<Option<(Arc<InMemory>, Path)>>,
}

impl Disk {
    fn synced(&self) -> Vec<String> {
        std::mem::take(&mut self.synced.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl SyncFile for Disk {
    fn sync_file<'a>(&'a self, location: &'a Path) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.sync(location))
    }

    fn is_final(&self, e: &Error) -> bool {
        self.ended.load(Ordering::Relaxed) && matches!(e, Error::Generic { .. })
    }
}

impl Disk {
    async fn sync(&self, location: &Path) -> Result<()> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(Error::Generic {
                store: "test",
                source: "the sync failed".into(),
            });
        }
        let replace = self
            .replace
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some((raw, path)) = replace {
            raw.put(&path, "newer".into()).await?;
        }
        self.synced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(location.to_string());
        Ok(())
    }
}

const BOUNDARY: &str = "state/7/gc/manifest.boundary";

fn store() -> (Arc<InMemory>, Arc<Disk>, Confined) {
    let (raw, disk) = (Arc::new(InMemory::new()), Arc::new(Disk::default()));
    let store = Confined::new(
        Arc::<InMemory>::clone(&raw) as Arc<dyn ObjectStore>,
        Path::from("cp"),
        Path::from("state"),
    )
    .with_synced_reads(Arc::<Disk>::clone(&disk) as Arc<dyn SyncFile>);
    (raw, disk, store)
}

async fn put(store: &dyn ObjectStore, path: &str, bytes: &'static str) -> PutResult {
    let put = store.put(&Path::from(path), bytes.into()).await;
    put.unwrap_or_else(|e| panic!("{e}"))
}

async fn read(store: &Confined, path: &str) -> Result<String> {
    let got = store.get(&Path::from(path)).await?.bytes().await?;
    Ok(String::from_utf8_lossy(&got).into_owned())
}

fn at(path: &str) -> String {
    format!("cp/{path}")
}

#[tokio::test]
async fn a_file_of_another_write_is_synced_once_before_it_is_read() {
    let (raw, disk, store) = store();
    put(&*raw, &at(BOUNDARY), "1").await;
    for _ in 0..3 {
        assert_eq!(read(&store, BOUNDARY).await.unwrap_or_default(), "1");
    }
    assert_eq!(disk.synced(), [at(BOUNDARY)]);
    // A new version is another file.
    put(&*raw, &at(BOUNDARY), "2").await;
    assert_eq!(read(&store, BOUNDARY).await.unwrap_or_default(), "2");
    assert_eq!(disk.synced(), [at(BOUNDARY)]);
}

#[tokio::test]
async fn own_writes_and_sst_files_are_not_synced_again() {
    let (raw, disk, store) = store();
    put(&store, BOUNDARY, "1").await;
    assert_eq!(read(&store, BOUNDARY).await.unwrap_or_default(), "1");
    let sst = "state/7/compacted/01.sst";
    put(&*raw, &at(sst), "rows").await;
    assert_eq!(read(&store, sst).await.unwrap_or_default(), "rows");
    assert_eq!(disk.synced(), [""; 0]);
}

#[tokio::test]
async fn a_read_fails_as_long_as_the_sync_does() {
    let (raw, disk, store) = store();
    let tag = put(&*raw, &at(BOUNDARY), "1").await.e_tag;
    disk.broken.store(true, Ordering::Relaxed);
    let unchanged = || GetOptions {
        if_none_match: tag.clone(),
        ..GetOptions::default()
    };
    let path = Path::from(BOUNDARY);
    for _ in 0..2 {
        assert!(read(&store, BOUNDARY).await.is_err());
        // "Not modified" would let the caller use what it has, so it has to wait as well.
        let got = store.get_opts(&path, unchanged()).await;
        assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
    }
    disk.broken.store(false, Ordering::Relaxed);
    let got = store.get_opts(&path, unchanged()).await;
    assert!(matches!(got, Err(Error::NotModified { .. })), "{got:?}");
    assert_eq!(disk.synced(), [at(BOUNDARY)]);
}

#[tokio::test]
async fn an_error_that_stays_is_not_worth_another_try() {
    let (raw, disk, store) = store();
    put(&*raw, &at(BOUNDARY), "1").await;
    disk.broken.store(true, Ordering::Relaxed);
    disk.ended.store(true, Ordering::Relaxed);
    let got = store.get(&Path::from(BOUNDARY)).await;
    match got {
        Err(e @ Error::NotSupported { .. }) => {
            assert!(e.to_string().contains("the sync failed"), "{e}");
        }
        got => panic!("{got:?}"),
    }
}

#[test]
fn a_write_whose_error_stays_ends() {
    let (_raw, disk, store) = store();
    let failed = || -> Result<()> {
        Err(Error::Generic {
            store: "test",
            source: "the sync failed".into(),
        })
    };
    let path = Path::from("state/7/compacted/01.sst");
    let got = store.written(&path, failed());
    assert!(matches!(got, Err(Error::Generic { .. })), "{got:?}");
    disk.ended.store(true, Ordering::Relaxed);
    let got = store.written(&path, failed());
    assert!(matches!(got, Err(Error::NotSupported { .. })), "{got:?}");
}

#[tokio::test]
async fn a_file_replaced_before_its_sync_is_read_again() {
    let (raw, disk, store) = store();
    put(&*raw, &at(BOUNDARY), "older").await;
    *disk.replace.lock().unwrap_or_else(PoisonError::into_inner) =
        Some((Arc::clone(&raw), Path::from(at(BOUNDARY))));
    assert_eq!(read(&store, BOUNDARY).await.unwrap_or_default(), "newer");
    assert_eq!(disk.synced(), [at(BOUNDARY), at(BOUNDARY)]);
}

#[tokio::test]
async fn a_missing_file_is_not_synced() {
    let (_raw, disk, store) = store();
    let got = store.get(&Path::from(BOUNDARY)).await;
    assert!(matches!(got, Err(Error::NotFound { .. })), "{got:?}");
    assert_eq!(disk.synced(), [""; 0]);
}
