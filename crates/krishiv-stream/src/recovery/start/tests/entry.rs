// SPDX-License-Identifier: Apache-2.0
//! What a start says of its entry in the log ([`StartEntry`]): never "not written" when the entry is, or may be, there.

use super::token::{refused_as, with_token};
use super::*;
use crate::checkpoint_root::tests::{FaultStore, Faults, set};
use crate::recovery::StartEntry;

/// An empty log on a store that loses the answer of every PUT to a path that contains `text`.
fn losing(text: &'static str) -> (Arc<FaultStore>, CheckpointLog) {
    let store = Arc::new(FaultStore::default());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let faults = Faults {
        lose_answer_of: Some(text),
        ..Faults::default()
    };
    set(&store, faults);
    (store, CheckpointLog::new(root, W))
}

#[tokio::test]
async fn a_start_says_the_slot_of_its_entry() {
    let (_, log) = ran(&[1]).await;
    let (entry, started) = start_with_entry(&log, &with_token(5), &Fake::default()).await;
    assert_eq!(started.unwrap().start_slot, 2);
    assert_eq!(entry, StartEntry::Written { slot: 2 });
}

#[tokio::test]
async fn a_refused_start_wrote_no_entry() {
    let (_, log) = ran(&[1]).await;
    start(&log, &with_token(5), &Fake::default()).await.unwrap();
    let (entry, started) = start_with_entry(&log, &with_token(4), &Fake::default()).await;
    refused_as(started, "KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN");
    assert_eq!(entry, StartEntry::NotWritten);
    wrote_nothing(&log, &[0, 1, 2], 1).await;
}

#[tokio::test]
async fn an_entry_whose_answer_was_lost_is_unknown() {
    let path = entry_path(0);
    let (store, log) = losing("log/");
    let (entry, started) = start_with_entry(&log, &with_token(5), &Fake::default()).await;
    assert!(started.is_err());
    assert_eq!(entry, StartEntry::Unknown);
    let landed = store.inner.head(&Path::from(format!("q/{path}"))).await;
    assert!(landed.is_ok(), "the entry is in the log");
}

#[tokio::test]
async fn a_start_that_fails_after_its_entry_says_it_is_written() {
    let (_, log) = losing("generations/");
    let (entry, started) = start_with_entry(&log, &with_token(5), &Fake::default()).await;
    assert!(started.is_err());
    assert_eq!(entry, StartEntry::Written { slot: 0 });
    assert_eq!(log.slots(None).await.unwrap(), [0]);
}
