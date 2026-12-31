// SPDX-License-Identifier: Apache-2.0
use futures::stream::TryStreamExt as _;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::super::Confined;
use super::*;

const DIR: &str = "state/7/manifest";

fn manifest(number: u64) -> Path {
    Path::from(format!("{DIR}/{number:020}.manifest"))
}

/// The raw store, and the adapter that has written `numbers` through itself.
async fn written(numbers: impl IntoIterator<Item = u64>) -> (Arc<InMemory>, Confined) {
    let raw = Arc::new(InMemory::new());
    let store = Confined::new(
        Arc::<InMemory>::clone(&raw) as Arc<dyn ObjectStore>,
        Path::default(),
        Path::from("state"),
    );
    for number in numbers {
        let bytes = format!("manifest {number}");
        store
            .put(&manifest(number), bytes.into())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    (raw, store)
}

async fn put(raw: &InMemory, path: &Path, bytes: &'static str) {
    raw.put(path, bytes.into())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
}

async fn remove(raw: &InMemory, path: &Path) {
    raw.delete(path).await.unwrap_or_else(|e| panic!("{e}"));
}

async fn list(store: &Confined) -> Result<Vec<Path>> {
    let dir = Path::from(DIR);
    let listed = store.list(Some(&dir)).map_ok(|o| o.location);
    let mut listed: Vec<_> = listed.try_collect().await?;
    listed.sort();
    Ok(listed)
}

fn changed<T>(result: Result<T>) {
    match result {
        Err(e) => assert!(is_changed(&e), "{e}"),
        Ok(_) => panic!("the change was not found"),
    }
}

#[test]
fn only_a_numbered_file_in_a_manifest_directory_is_a_manifest() {
    assert_eq!(number(&manifest(12)), Some((Path::from(DIR), 12)));
    for other in [
        "state/7/manifest/12.manifest",
        "state/7/manifest/00000000000000000012.sst",
        "state/7/manifest/0000000000000000001x.manifest",
        "state/7/compactions/00000000000000000012.manifest",
        "state/7/gc/manifest.boundary",
        "00000000000000000012.manifest",
    ] {
        assert_eq!(number(&Path::from(other)), None, "{other}");
    }
}

#[tokio::test]
async fn a_manifest_reads_back_as_it_was_written() {
    let (_raw, store) = written([1, 2]).await;
    let got = store
        .get(&manifest(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(got.meta.location, manifest(2));
    assert_eq!(got.range, 0..10);
    assert_eq!(got.bytes().await.unwrap_or_default(), "manifest 2");
}

#[tokio::test]
async fn a_changed_manifest_is_refused_and_another_file_is_not_compared() {
    let (raw, store) = written([1, 2]).await;
    put(&raw, &manifest(2), "manifest 1").await;
    changed(store.get(&manifest(2)).await);
    // Not written by this process, so there is nothing to compare it with.
    put(&raw, &manifest(3), "of another writer").await;
    assert!(store.get(&manifest(3)).await.is_ok());

    let boundary = Path::from("state/7/gc/manifest.boundary");
    store
        .put(&boundary, "1".into())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    put(&raw, &boundary, "2").await;
    assert!(store.get(&boundary).await.is_ok());
}

#[tokio::test]
async fn a_missing_manifest_stays_not_found() {
    let (raw, store) = written([1]).await;
    remove(&raw, &manifest(1)).await;
    let got = store.get(&manifest(1)).await;
    assert!(matches!(got, Err(Error::NotFound { .. })), "{got:?}");
}

#[tokio::test]
async fn a_listing_without_the_newest_manifest_is_refused() {
    let (raw, store) = written([1, 2, 3]).await;
    let all = [manifest(1), manifest(2), manifest(3)];
    assert_eq!(list(&store).await.unwrap_or_default(), all);
    // An older one may be gone: another process's collector deletes too.
    remove(&raw, &manifest(1)).await;
    assert_eq!(list(&store).await.unwrap_or_default(), all[1..]);
    remove(&raw, &manifest(3)).await;
    changed(list(&store).await);
    remove(&raw, &manifest(2)).await;
    changed(list(&store).await);
    // A newer one of another writer also shows that the listing is not cut short.
    put(&raw, &manifest(4), "of another writer").await;
    assert_eq!(list(&store).await.unwrap_or_default(), [manifest(4)]);
}

#[tokio::test]
async fn a_manifest_deleted_through_the_adapter_is_not_missed() {
    let (_raw, store) = written([1, 2]).await;
    let before = store.list(Some(&Path::from(DIR)));
    store
        .delete(&manifest(2))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(list(&store).await.unwrap_or_default(), [manifest(1)]);
    // The listing that began before the delete.
    assert!(before.try_collect::<Vec<_>>().await.is_ok());
}

#[tokio::test]
async fn a_write_that_failed_is_not_remembered() {
    let (raw, store) = written([1]).await;
    put(&raw, &manifest(2), "of another writer").await;
    let create = object_store::PutMode::Create.into();
    let taken = store.put_opts(&manifest(2), "ours".into(), create).await;
    assert!(
        matches!(taken, Err(Error::AlreadyExists { .. })),
        "{taken:?}"
    );
    assert!(store.get(&manifest(2)).await.is_ok());
    remove(&raw, &manifest(2)).await;
    assert_eq!(list(&store).await.unwrap_or_default(), [manifest(1)]);
}

#[tokio::test]
async fn the_note_of_a_manifest_is_read_once_if_it_was_not_written_here() {
    let (raw, store) = written([1]).await;
    let of = |bytes: &str| Note::of(bytes.as_bytes());
    let note = |number| {
        let store = store.clone();
        async move {
            let note = store.manifest(&manifest(number)).await;
            note.unwrap_or_else(|e| panic!("{e}"))
        }
    };
    assert_eq!(note(1).await, of("manifest 1"));
    put(&raw, &manifest(2), "of another writer").await;
    assert_eq!(note(2).await, of("of another writer"));
    // From now on it has to stay as it was read.
    put(&raw, &manifest(2), "something else").await;
    changed(store.get(&manifest(2)).await);
}

#[test]
fn only_the_newest_notes_of_an_instance_are_kept() {
    let manifests = Manifests::default();
    let newest = KEPT as u64 + 10;
    for number in 1..=newest {
        manifests.note(&manifest(number), Note::of(b"m"));
    }
    assert_eq!(manifests.get(&manifest(10)), None);
    assert!(manifests.get(&manifest(11)).is_some());
    assert!(manifests.get(&manifest(newest)).is_some());
    for number in 11..=newest {
        manifests.forget(&manifest(number));
    }
    assert!(manifests.notes().is_empty());
}
