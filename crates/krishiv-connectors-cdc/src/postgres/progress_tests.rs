// SPDX-License-Identifier: Apache-2.0
//! What is told about a table in each state.

use std::sync::Arc;

use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::CheckpointState;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::super::slot::{ServerId, SlotKey};
use super::*;

const FLUSHED: Lsn = Lsn(1_000);

async fn slot(confirmed: u64) -> Slot {
    let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("slot"));
    let root = Arc::new(CheckpointState::new(root));
    let key = SlotKey {
        name: "krishiv".to_owned(),
        id: "one".to_owned(),
    };
    let server = ServerId {
        system: "7431".to_owned(),
        timeline: 1,
    };
    Slot::create(root, key, server, Lsn(confirmed))
        .await
        .unwrap()
}

/// The only table of the slot, as `(phase, position, lag)`.
fn only(slot: &Slot) -> (Phase, Option<u64>, Option<u64>) {
    let all = tables(slot, FLUSHED);
    let [one] = all.as_slice() else {
        panic!("{all:?}")
    };
    assert_eq!(one.table, "t");
    (one.phase, one.position.map(|p| p.0), one.lag_bytes)
}

#[tokio::test]
async fn a_table_is_followed_from_its_copy_to_its_end() {
    let mut slot = slot(100).await;
    assert!(tables(&slot, FLUSHED).is_empty());

    slot.join("t").await.unwrap();
    assert_eq!(only(&slot), (Phase::Copying { point: None }, None, None));
    slot.copy_from("t", Lsn(300)).await.unwrap();
    let point = Some(Lsn(300));
    assert_eq!(only(&slot), (Phase::Copying { point }, None, None));

    // The copy is durable, so the table is at its end before it reports anything.
    slot.attach("t").await.unwrap();
    assert_eq!(only(&slot), (Phase::Streaming, Some(300), Some(700)));
    slot.report("t", Lsn(900)).unwrap();
    assert_eq!(only(&slot), (Phase::Streaming, Some(900), Some(100)));

    slot.stop("t").await.unwrap();
    assert_eq!(only(&slot), (Phase::Stopped, Some(900), Some(100)));
    slot.detach("t").await.unwrap();
    assert_eq!(only(&slot), (Phase::Detached, None, None));
}

#[tokio::test]
async fn a_table_ahead_of_an_older_look_at_the_server_has_no_lag() {
    let mut slot = slot(100).await;
    slot.join("t").await.unwrap();
    slot.copy_from("t", Lsn(300)).await.unwrap();
    slot.attach("t").await.unwrap();
    slot.report("t", Lsn(1_200)).unwrap();
    assert_eq!(only(&slot), (Phase::Streaming, Some(1_200), Some(0)));
}

#[tokio::test]
async fn each_table_has_its_own_position() {
    let mut slot = slot(100).await;
    for table in ["b", "a"] {
        slot.join(table).await.unwrap();
        slot.copy_from(table, Lsn(300)).await.unwrap();
        slot.attach(table).await.unwrap();
    }
    slot.report("b", Lsn(500)).unwrap();
    let all = tables(&slot, FLUSHED);
    let found: Vec<_> = all.iter().map(|t| (t.table.as_str(), t.position)).collect();
    assert_eq!(found, [("a", Some(Lsn(300))), ("b", Some(Lsn(500)))]);
}

#[test]
fn a_table_is_told_as_a_stream_until_it_left() {
    let told = |phase, lag_bytes: Option<u64>| {
        let table = "t".to_owned();
        let position = lag_bytes.map(|_| Lsn(1));
        TableProgress {
            table,
            phase,
            position,
            lag_bytes,
        }
        .stream()
    };
    let copying = progress::Phase::Snapshot { done: 0, of: 1 };
    assert_eq!(
        told(Phase::Copying { point: None }, None),
        Some((copying, None))
    );
    let lag = Some(Lag::Bytes(700));
    assert_eq!(
        told(Phase::Streaming, Some(700)),
        Some((progress::Phase::Streaming, lag))
    );
    assert_eq!(
        told(Phase::Stopped, Some(700)),
        Some((progress::Phase::Stopped, lag))
    );
    assert_eq!(told(Phase::Detached, None), None);
}
