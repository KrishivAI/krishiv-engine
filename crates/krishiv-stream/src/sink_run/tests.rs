// SPDX-License-Identifier: Apache-2.0
//! The sink's folder, the names of its transaction files, and the refusal of rows left behind.

use super::*;
use crate::coordinator::store::MemoryCheckpointStore;

fn id(name: &str) -> SinkId {
    SinkId::parse(name).unwrap()
}

fn folder() -> (Arc<MemoryCheckpointStore>, SinkFolder) {
    let store = Arc::new(MemoryCheckpointStore::new());
    let folder = SinkFolder::new(Arc::clone(&store) as Arc<dyn CheckpointStore>, id("s"));
    (store, folder)
}

fn file() -> TxnFile {
    TxnFile {
        generation: 2,
        epoch: EpochId(7),
        partition: 3,
        attempt: 0,
    }
}

#[tokio::test]
async fn a_sink_creates_reads_lists_and_deletes_its_own_files() {
    let (store, folder) = folder();
    assert!(folder.create("deferred/a", b"1").await.unwrap());
    assert!(!folder.create("deferred/a", b"2").await.unwrap());
    assert!(folder.create("intents/5", b"3").await.unwrap());
    assert_eq!(store.get("sinks/s/deferred/a"), Some(b"1".to_vec()));
    assert_eq!(
        folder.read("deferred/a").await.unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(folder.list("deferred/").await.unwrap(), ["deferred/a"]);
    folder.delete("deferred/a").await.unwrap();
    folder.delete("deferred/a").await.unwrap();
    assert_eq!(folder.read("deferred/a").await.unwrap(), None);
}

#[tokio::test]
async fn a_sink_cannot_name_another_file() {
    let (_, folder) = folder();
    for name in [
        "",
        "../t/x",
        "a/../../x",
        "a//b",
        "./a",
        "a\\b",
        "txns/g1/e1/0-0",
    ] {
        folder.create(name, b"").await.unwrap_err();
        folder.read(name).await.unwrap_err();
        folder.delete(name).await.unwrap_err();
    }
    folder.list("txns/").await.unwrap_err();
    folder.list("deferred").await.unwrap_err();
    folder.read_txn("sinks/t/txns/g2/e7/3-0").await.unwrap_err();
}

#[tokio::test]
async fn a_transaction_file_is_created_once_and_read_back() {
    let (_, folder) = folder();
    let path = folder.create_txn(&file(), b"x").await.unwrap();
    assert_eq!(&*path, "sinks/s/txns/g2/e7/3-0");
    folder.create_txn(&file(), b"y").await.unwrap_err();
    assert_eq!(folder.read_txn(&path).await.unwrap(), Some(b"x".to_vec()));
}

#[test]
fn only_the_acking_tasks_own_file_is_accepted() {
    let sink = id("s");
    let task = TaskId {
        fragment: 0,
        partition: 3,
    };
    let is = |path: &str| TxnFile::is_of(path, &sink, 2, EpochId(7), task);
    assert!(is("sinks/s/txns/g2/e7/3-0"));
    for path in [
        "sinks/t/txns/g2/e7/3-0",
        "sinks/s/txns/g1/e7/3-0",
        "sinks/s/txns/g2/e6/3-0",
        "sinks/s/txns/g2/e7/4-0",
        "sinks/s/txns/g2/e7/3-1",
        "sinks/s/txns/g2/e7/03-0",
        "sinks/s/txns/g2/e7/+3-0",
        "sinks/s/txns/g2/e7/3-0/x",
        "sinks/s/txns//g2/e7/3-0",
        "sinks/s/txns/../txns/g2/e7/3-0",
        "sinks/s/deferred/3-0",
        "/sinks/s/txns/g2/e7/3-0",
        "",
    ] {
        assert!(!is(path), "{path}");
    }
}
