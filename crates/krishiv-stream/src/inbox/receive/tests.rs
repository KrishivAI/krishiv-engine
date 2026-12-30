// SPDX-License-Identifier: Apache-2.0
//! Tests of the receiving loop: when it writes, that it confirms only what is durable, and that a
//! receiver that stops fails the source.

use std::pin::pin;
use std::sync::Mutex;

use futures::future::poll_immediate;

use super::super::testkit::{
    Broker, Client, Fault, Offsets, Rig, Step, assert_data_loss, cut, memory, read,
};
use super::*;
use crate::source::{ReadLimit, StreamSource};

const MIB: usize = 1 << 20;

fn send(ids: &[i64]) -> Step {
    Step::Send(ids.to_vec())
}

/// Runs the only lane until it stops, or for as long as it still does something.
async fn run(lane: InboxLane, broker: &Arc<Mutex<Broker>>) -> Option<KrishivError> {
    let mut client = Client(Arc::clone(broker));
    let mut run = pin!(lane.run(&mut client, memory(64 * MIB)));
    for _ in 0..1000 {
        if let Some(e) = poll_immediate(&mut run).await {
            return Some(e);
        }
        tokio::task::yield_now().await;
    }
    None
}

#[tokio::test]
async fn messages_wait_for_the_delay_and_become_one_segment() {
    let mut rig = Rig::new();
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([
        send(&[1]),
        send(&[2, 3]),
        Step::Quiet,
        send(&[4]),
        Step::Quiet,
    ]);
    let e = run(lanes.remove(0), &broker).await.unwrap();
    assert!(e.to_string().contains("the broker closed"), "{e}");
    assert_eq!(rig.files(0).await, [0, 1, 2]);
    assert_eq!(rig.clock.slept(), rig.limits.max_delay * 2);
    assert_eq!(broker.lock().unwrap().confirmed, [1, 2, 3, 4]);
    // The query sees why there are no more rows.
    let seen = cut(&source, &Offsets::new(), &ReadLimit::All).await;
    assert!(seen.unwrap_err().to_string().contains("the broker closed"));
}

#[tokio::test]
async fn a_full_segment_does_not_wait() {
    let mut rig = Rig::new();
    rig.limits.max_bytes = 1;
    let (_source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([send(&[1]), send(&[2])]);
    run(lanes.remove(0), &broker).await.unwrap();
    assert_eq!(rig.files(0).await, [0, 1, 2]);
    assert_eq!(rig.clock.slept(), Duration::ZERO);
}

#[tokio::test]
async fn a_failed_write_confirms_nothing_and_fails_the_source() {
    let mut rig = Rig::new();
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([send(&[1]), Step::Quiet]);
    rig.store.set(Fault::Fail);
    assert!(run(lanes.remove(0), &broker).await.is_some());
    assert!(broker.lock().unwrap().confirmed.is_empty());
    assert!(
        cut(&source, &Offsets::new(), &ReadLimit::All)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_dropped_lane_fails_the_source() {
    let mut rig = Rig::new();
    let (source, lanes) = rig.open(&Offsets::new()).await.unwrap();
    cut(&source, &Offsets::new(), &ReadLimit::All)
        .await
        .unwrap();
    drop(lanes);
    let e = cut(&source, &Offsets::new(), &ReadLimit::All)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("does not run any more"), "{e}");
}

#[tokio::test]
async fn a_full_backlog_leaves_the_messages_at_the_broker() {
    let mut rig = Rig::new();
    rig.limits.max_bytes = 1;
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let mut lane = lanes.remove(0);
    // The first segment, which is empty, counts too.
    lane.limits.max_backlog_bytes = lane.stop.state.backlog() + 1;
    let broker = Broker::new([send(&[1]), send(&[2]), Step::Quiet]);
    let mut client = Client(Arc::clone(&broker));
    let mut run = pin!(lane.run(&mut client, memory(64 * MIB)));
    for _ in 0..100 {
        assert!(poll_immediate(&mut run).await.is_none());
        tokio::task::yield_now().await;
    }
    assert_eq!(broker.lock().unwrap().confirmed, [1]);
    // A durable manifest makes room.
    let (_, end) = cut(&source, &Offsets::new(), &ReadLimit::All)
        .await
        .unwrap();
    source.committed(&end).await.unwrap();
    for _ in 0..100 {
        if poll_immediate(&mut run).await.is_some() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(broker.lock().unwrap().confirmed, [1, 2]);
}

#[tokio::test]
async fn an_idle_lane_gives_up_its_last_rows() {
    let mut rig = Rig::new();
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([send(&[1]), Step::Quiet, Step::Quiet]);
    let mut lane = lanes.remove(0);
    // The manifest is past both segments by the time the lane is idle.
    lane.stop.state.commit(0, 2);
    lane.limits.idle_roll = Duration::from_secs(60);
    run(lane, &broker).await.unwrap();
    drop(source);
    assert_eq!(rig.files(0).await, [2]);
}

#[tokio::test]
async fn a_batch_larger_than_the_memory_stops_the_receiver() {
    let mut rig = Rig::new();
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([send(&[1]), Step::Quiet]);
    let mut client = Client(Arc::clone(&broker));
    lanes.remove(0).run(&mut client, memory(8)).await;
    assert!(broker.lock().unwrap().confirmed.is_empty());
    assert!(
        cut(&source, &Offsets::new(), &ReadLimit::All)
            .await
            .is_err()
    );
}

/// Stops a run at each PUT and each confirmation, before and after it took effect, and starts
/// again: every message is read, and none was confirmed that is not durable.
#[tokio::test]
async fn no_crash_loses_a_confirmed_message() {
    let steps = || {
        let ids = [[1_i64], [2], [3], [4]];
        ids.iter()
            .flat_map(|i| [send(i), Step::Quiet])
            .collect::<Vec<_>>()
    };
    for took_effect in [false, true] {
        for at in 0..4 {
            for in_store in [false, true] {
                let case = format!("{took_effect} {at} {in_store}");
                let mut rig = Rig::new();
                let broker = Broker::new(steps());
                let (_, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
                if in_store {
                    let land = took_effect;
                    rig.store.set(Fault::HangAfter { puts: at, land });
                } else {
                    broker.lock().unwrap().hang = Some((at, took_effect));
                }
                assert!(run(lanes.remove(0), &broker).await.is_none(), "{case}");
                rig.store.set(Fault::None);

                let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
                let (start, end) = cut(&source, &Offsets::new(), &ReadLimit::All)
                    .await
                    .unwrap();
                let durable = read(&source, &start, &end).await.unwrap();
                let confirmed = broker.lock().unwrap().confirmed.clone();
                assert!(confirmed.iter().all(|id| durable.contains(id)), "{case}");
                // The broker sends again what it has no confirmation for.
                let mut lost = durable.clone();
                lost.retain(|id| !confirmed.contains(id));
                lost.sort_unstable();

                broker.lock().unwrap().reconnect();
                run(lanes.remove(0), &broker).await.unwrap();
                let (source, _lanes) = rig.open(&Offsets::new()).await.unwrap();
                let (start, end) = cut(&source, &Offsets::new(), &ReadLimit::All)
                    .await
                    .unwrap();
                let mut ids = read(&source, &start, &end).await.unwrap();
                let twice = ids.len() - 4;
                ids.sort_unstable();
                let pairs = ids.windows(2).filter(|w| w[0] == w[1]);
                assert_eq!(pairs.map(|w| w[0]).collect::<Vec<_>>(), lost, "{case}");
                ids.dedup();
                assert_eq!(ids, [1, 2, 3, 4], "{case}");
                // Only the message whose confirmation was lost comes twice.
                assert_eq!(twice, usize::from(in_store == took_effect), "{case}");
                assert!(broker.lock().unwrap().open.is_empty(), "{case}");
            }
        }
    }
}

#[tokio::test]
async fn a_missing_first_segment_is_data_loss() {
    let mut rig = Rig::new();
    let (source, mut lanes) = rig.open(&Offsets::new()).await.unwrap();
    let broker = Broker::new([send(&[1]), Step::Quiet, Step::Quiet, Step::Quiet]);
    let lane = lanes.remove(0);
    let mut client = Client(Arc::clone(&broker));
    let mut run = pin!(lane.run(&mut client, memory(64 * MIB)));
    while broker.lock().unwrap().confirmed.is_empty() {
        assert!(poll_immediate(&mut run).await.is_none());
        tokio::task::yield_now().await;
    }
    object_store::ObjectStoreExt::delete(&rig.store.inner, &Rig::path(0, 0))
        .await
        .unwrap();
    let e = cut(&source, &Offsets::new(), &ReadLimit::All)
        .await
        .unwrap_err();
    assert_data_loss(&e, "is missing");
}
