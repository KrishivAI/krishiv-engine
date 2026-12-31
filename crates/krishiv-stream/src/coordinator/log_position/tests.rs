// SPDX-License-Identifier: Apache-2.0
//! When a sweep may go on.

use futures::FutureExt as _;

use super::*;

fn held(newest: u64) -> Held {
    Held { newest, oldest: 4 }
}

#[test]
fn nothing_is_held_before_the_first_checkpoint() {
    let position = LogPosition::new(3);
    assert_eq!((position.held(), position.begun()), (None, 3));
    position.begin(4);
    assert_eq!((position.held(), position.begun()), (None, 4));
    let shared = position.clone();
    position.set(held(4));
    assert_eq!((shared.held(), shared.begun()), (Some(held(4)), 4));
}

/// A checkpoint that closed a commit group is told after a later one.
#[test]
fn the_newest_slot_never_goes_back() {
    let position = LogPosition::new(3);
    position.set(held(6));
    let late = Held {
        newest: 5,
        oldest: 5,
    };
    position.set(late);
    let now = Held {
        newest: 6,
        oldest: 5,
    };
    assert_eq!((position.held(), position.begun()), (Some(now), 6));
}

#[test]
fn a_run_that_makes_no_entry_is_settled() {
    let position = LogPosition::new(3);
    position.begin(4);
    position.set(held(4));
    assert_eq!(position.settled(4).now_or_never(), Some(4));
}

/// An entry on its way says nothing until it is durable, and then only when it was begun after
/// the slot asked about, or no other one is on its way.
#[tokio::test]
async fn an_entry_on_its_way_is_waited_for() {
    let position = LogPosition::new(3);
    position.set(held(4));
    position.begin(5);
    assert_eq!(position.settled(4).now_or_never(), None);
    let settled = position.settled(5);
    tokio::pin!(settled);
    assert_eq!(settled.as_mut().now_or_never(), None);
    position.begin(6);
    position.set(held(5));
    assert_eq!(settled.as_mut().now_or_never(), None);
    assert_eq!(position.settled(4).now_or_never(), Some(5));
    let (slot, ()) = tokio::join!(settled, async { position.set(held(6)) });
    assert_eq!(slot, 6);
}
