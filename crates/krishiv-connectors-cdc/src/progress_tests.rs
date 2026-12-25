// SPDX-License-Identifier: Apache-2.0
//! When a stream's events come, and what they count.

use tokio::time::advance;

use super::*;
use crate::position::{Kind, Position, SourceKey};

fn commit(id: &str, at: &str) -> Found {
    Found {
        commit: id.to_owned(),
        position: Position {
            source: SourceKey {
                connection: "c1".to_owned(),
                object: "public.orders".to_owned(),
            },
            kind: Kind::Cdc,
            at: at.to_owned(),
            checkpoint: None,
        },
    }
}

fn rows(written: u64, rescued: u64, quarantined: u64) -> Rows {
    Rows {
        written,
        rescued,
        quarantined,
    }
}

fn stream(committed: Option<Found>) -> Progress {
    Progress::new("s1".to_owned(), Phase::Streaming, committed)
}

#[tokio::test(start_paused = true)]
async fn a_stream_tells_at_most_one_event_in_an_interval() {
    let mut progress = stream(None);
    assert!(progress.due().is_some());
    for n in 0..5 {
        progress.committed(commit(&n.to_string(), "0/1"), rows(1, 0, 0));
        assert_eq!(progress.due(), None);
    }
    advance(INTERVAL - Duration::from_millis(1)).await;
    assert_eq!(progress.due(), None);
    advance(Duration::from_millis(1)).await;
    let event = progress.due().unwrap();
    assert_eq!(
        (event.rows.written, event.committed),
        (5, Some(commit("4", "0/1")))
    );
    assert_eq!(progress.due(), None);
}

#[tokio::test(start_paused = true)]
async fn a_quiet_stream_is_told_as_well() {
    let mut progress = stream(Some(commit("7", "0/9")));
    let first = progress.due().unwrap();
    assert_eq!(first.committed, Some(commit("7", "0/9")));
    assert_eq!(first.rows, Rows::default());
    advance(INTERVAL).await;
    assert_eq!(progress.due(), Some(first));
}

#[tokio::test(start_paused = true)]
async fn rows_add_up_and_a_commit_told_twice_counts_once() {
    let mut progress = stream(None);
    progress.committed(commit("1", "0/1"), rows(10, 2, 1));
    progress.committed(commit("1", "0/1"), rows(10, 2, 1));
    progress.committed(commit("2", "0/2"), rows(5, 0, 3));
    let event = progress.finish();
    assert_eq!(event.rows, rows(15, 2, 4));
    assert_eq!(event.committed, Some(commit("2", "0/2")));
}

#[tokio::test(start_paused = true)]
async fn the_last_event_of_a_run_does_not_wait() {
    let mut progress = Progress::new("s1".to_owned(), Phase::Snapshot { done: 0, of: 1 }, None);
    assert_eq!(
        progress.due().unwrap().phase,
        Phase::Snapshot { done: 0, of: 1 }
    );
    progress.phase(Phase::Stopped);
    progress.lag(Some(Lag::Bytes(300)));
    assert_eq!(progress.due(), None);
    let last = progress.finish();
    assert_eq!(
        (last.phase, last.lag),
        (Phase::Stopped, Some(Lag::Bytes(300)))
    );
    assert_eq!((last.stream.as_str(), last.committed), ("s1", None));
}
