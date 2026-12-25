// SPDX-License-Identifier: Apache-2.0
//! The state files keep the checkpoint format; the spool reads back what it wrote.

use super::*;
use object_store::memory::InMemory;

const KIND: &str = "test-record";

fn state(store: &Arc<dyn ObjectStore>) -> CheckpointState {
    CheckpointState::new(CheckpointRoot::new(Arc::clone(store), Path::from("state")))
}

fn spool(store: &Arc<dyn ObjectStore>, run: &str) -> ObjectSpool {
    ObjectSpool::new(Arc::clone(store), Path::from(run))
}

#[tokio::test]
async fn state_is_the_same_file_as_the_typed_encoding_writes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let files = state(&store);
    let record = std::collections::BTreeMap::from([("a", 1), ("b", 2)]);
    let json = serde_json::to_string(&record).unwrap();
    files.create("1.json", KIND, 1, json.clone()).await.unwrap();

    let written = files.root.get("1.json").await.unwrap().unwrap();
    let typed = checkpoint_file::encode(KIND, 1, files.writer, &record).unwrap();
    assert_eq!(written, typed);

    // Another process reads the text back unchanged, spaces and all.
    let spaced = "{ \"b\" : 2.0 }".to_owned();
    files
        .create("2.json", KIND, 2, spaced.clone())
        .await
        .unwrap();
    let other = state(&store);
    let read = other.get("2.json", KIND, 2).await.unwrap();
    assert_eq!(read, Some(StateRecord::new(2, spaced)));
    let mut names = other.list().await.unwrap();
    names.sort();
    assert_eq!(names, ["1.json", "2.json"]);
    assert_eq!(other.location(), "state");
}

#[tokio::test]
async fn a_state_file_is_written_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let files = state(&store);
    let one = || "1".to_owned();
    files.create("1.json", KIND, 1, one()).await.unwrap();
    files.create("1.json", KIND, 1, one()).await.unwrap();
    let error = files.create("1.json", KIND, 1, "2".to_owned()).await;
    assert!(error.is_err());
    // The same text of another writer is another file: only one of the two may go on.
    assert!(
        state(&store)
            .create("1.json", KIND, 1, one())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn state_of_another_kind_or_version_and_damage_are_errors() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let files = state(&store);
    assert_eq!(files.get("1.json", KIND, 1).await.unwrap(), None);
    files
        .create("1.json", KIND, 2, "1".to_owned())
        .await
        .unwrap();
    assert!(files.get("1.json", KIND, 1).await.is_err());
    assert!(files.get("1.json", "other", 2).await.is_err());

    let mut torn = files.root.get("1.json").await.unwrap().unwrap().to_vec();
    torn.pop();
    files.root.create("3.json", torn).await.unwrap();
    assert!(files.get("3.json", KIND, 2).await.is_err());
}

#[tokio::test]
async fn a_spool_file_larger_than_a_part_reads_back_in_ranges() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let spool = spool(&store, "run");
    let mut file = spool.create("a").unwrap();
    assert_eq!(file.held(), 0);
    let piece = |n: u8| vec![n; 3 * 1024 * 1024];
    for n in 0..5 {
        file.write(piece(n)).await.unwrap();
    }
    assert_eq!(file.held(), 2 * UPLOAD_PART + piece(0).len());
    file.finish().await.unwrap();

    let step = piece(0).len() as u64;
    let read = spool.read("a", step - 1..step + 1).await.unwrap();
    assert_eq!(read, [0, 1]);
    assert_eq!(spool.read("a", 4 * step..5 * step).await.unwrap(), piece(4));
    // The range ends after the file.
    assert!(spool.read("a", 5 * step - 1..5 * step + 1).await.is_err());
}

#[tokio::test]
async fn the_spool_deletes_only_its_own_files() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (mine, other) = (spool(&store, "run-1"), spool(&store, "run-2"));
    for (spool, name) in [(&mine, "a"), (&mine, "b"), (&mine, "c"), (&other, "a")] {
        let mut file = spool.create(name).unwrap();
        file.write(vec![7]).await.unwrap();
        file.finish().await.unwrap();
    }
    let gone = vec!["a".to_owned(), "never".to_owned()];
    mine.delete(gone.clone()).await.unwrap();
    mine.delete(gone).await.unwrap();
    assert!(mine.read("a", 0..1).await.is_err());
    assert_eq!(mine.read("b", 0..1).await.unwrap(), [7]);
    mine.clear().await.unwrap();
    assert!(mine.read("c", 0..1).await.is_err());
    assert_eq!(other.read("a", 0..1).await.unwrap(), [7]);
}

#[tokio::test]
async fn an_aborted_file_is_never_readable() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let spool = spool(&store, "run");
    let mut file = spool.create("a").unwrap();
    file.write(vec![1; UPLOAD_PART + 1]).await.unwrap();
    file.abort().await;
    assert!(spool.read("a", 0..1).await.is_err());
}
