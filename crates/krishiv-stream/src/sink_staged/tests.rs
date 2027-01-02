// SPDX-License-Identifier: Apache-2.0
//! Each of the three deletes, and what they must keep.

use super::*;
use crate::coordinator::store::{CheckpointStore, MemoryCheckpointStore};

fn paths(names: &[&str]) -> Paths {
    names.iter().map(|n| Arc::from(path(n))).collect()
}

fn path(name: &str) -> String {
    format!("sinks/s/txns/{name}")
}

async fn files(
    there: &[&str],
    named: &[(u64, &[&str])],
) -> (Arc<MemoryCheckpointStore>, StagedFiles) {
    let store = Arc::new(MemoryCheckpointStore::new());
    for name in there {
        store.put_if_absent(&path(name), b"x").await.unwrap();
    }
    let sink = SinkId::parse("s").unwrap();
    let folder = SinkFolder::new(Arc::clone(&store) as Arc<dyn CheckpointStore>, sink.clone());
    let named = named
        .iter()
        .map(|(epoch, names)| (EpochId(*epoch), paths(names)))
        .collect();
    (store, StagedFiles::new(folder, sink, 2, named))
}

async fn left(store: &MemoryCheckpointStore) -> Vec<String> {
    let root = path("");
    let found = store.list(&root).await.unwrap();
    found
        .iter()
        .map(|p| p.strip_prefix(&root).unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_start_keeps_what_a_manifest_names_and_what_is_not_older() {
    let there = ["g1/e3/0-0", "g1/e4/0-0", "g2/e5/0-0", "g1/other"];
    let (store, files) = files(&there, &[(3, &["g1/e3/0-0"])]).await;
    files.start().await;
    assert_eq!(left(&store).await, ["g1/e3/0-0", "g1/other", "g2/e5/0-0"]);
}

#[tokio::test]
async fn a_durable_manifest_drops_the_other_attempts_of_its_epoch() {
    let there = ["g2/e5/0-0", "g2/e5/0-1", "g2/e6/0-0"];
    let (store, files) = files(&there, &[]).await;
    files.note(EpochId(5), paths(&["g2/e5/0-1"]));
    files.durable(EpochId(5)).await;
    assert_eq!(left(&store).await, ["g2/e5/0-1", "g2/e6/0-0"]);
}

#[tokio::test]
async fn a_released_manifest_drops_only_what_no_other_names() {
    let there = ["g1/e3/0-0", "g1/e4/0-0"];
    let named: [(u64, &[&str]); 2] = [(3, &["g1/e3/0-0", "g1/e4/0-0"]), (4, &["g1/e4/0-0"])];
    let (store, files) = files(&there, &named).await;
    files.released(EpochId(3)).await;
    assert_eq!(left(&store).await, ["g1/e4/0-0"]);
    files.released(EpochId(4)).await;
    assert!(left(&store).await.is_empty());
}

#[tokio::test]
async fn a_released_manifest_drops_no_file_that_is_not_a_staged_one() {
    let (store, files) = files(&["g1/e3/0-0", "g1/other"], &[]).await;
    let (marker, rows) = ("commits/3", "sinks/s/deferred/a");
    for foreign in [marker, rows, "sinks/other/txns/g1/e3/0-0"] {
        store.put_if_absent(foreign, b"x").await.unwrap();
    }
    let mut named = paths(&["g1/e3/0-0", "g1/other"]);
    named.extend([marker, rows, "sinks/other/txns/g1/e3/0-0"].map(Arc::from));
    files.note(EpochId(3), named);
    files.released(EpochId(3)).await;
    assert_eq!(left(&store).await, ["g1/other"]);
    for foreign in [marker, rows, "sinks/other/txns/g1/e3/0-0"] {
        assert_eq!(store.list(foreign).await.unwrap(), [foreign]);
    }
}

#[tokio::test]
async fn a_failed_delete_is_made_up_for_by_the_next_start() {
    let (store, first) = files(&["g1/e3/0-0"], &[]).await;
    store.fail_delete(&path("g1/e3/0-0"));
    first.start().await;
    assert_eq!(left(&store).await, ["g1/e3/0-0"]);
    store.heal_delete(&path("g1/e3/0-0"));
    first.start().await;
    assert!(left(&store).await.is_empty());
}
