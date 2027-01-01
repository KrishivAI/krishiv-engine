// SPDX-License-Identifier: Apache-2.0
//! Tests of the local stream channel: ordering, blocking, credit, oversized rows.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochId, WatermarkView};

use super::*;

const EDGE: EdgeId = EdgeId(7);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

#[expect(clippy::unwrap_used, reason = "test helper")]
fn batch(rows: i64) -> Batch {
    let col = Int64Array::from_iter_values(0..rows);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

fn memory(limit: usize) -> (Arc<dyn MemoryPool>, Reservation) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let query = root.child("q", None);
    let id = query.register("recv", None);
    (root, Reservation::new(query, id))
}

fn small() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 1024,
        receiver_bytes: 4096,
        max_frame_bytes: 2048,
    }
}

fn context() -> Arc<EpochContext> {
    Arc::new(EpochContext {
        epoch: EpochId(1),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    })
}

fn barrier(e: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind: BarrierKind::EpochOnly,
    })
}

fn watermark(us: i64) -> StreamFrame {
    StreamFrame::Watermark(WatermarkFrame {
        event_time_us: us,
        state: InputState::Active,
    })
}

#[expect(clippy::expect_used, reason = "test helper")]
async fn within<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("hung")
}

/// Rows of every data frame received until `End` of every input, per input.
#[expect(clippy::unwrap_used, reason = "test helper")]
async fn drain(rx: &mut Box<dyn StreamReceiver>) -> Vec<(u32, String)> {
    let mut out = Vec::new();
    while let Some((i, f)) = within(rx.recv()).await.unwrap() {
        out.push((i, kind(&f)));
    }
    out
}

fn kind(f: &StreamFrame) -> String {
    match f {
        StreamFrame::Data(b) => format!("data{}", b.num_rows()),
        StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
        StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
        StreamFrame::EpochStart(_) => "start".into(),
        StreamFrame::End => "end".into(),
    }
}

impl LocalStreamChannel {
    /// Per input `(floor_held, shared_held)` and the receiver's reservation.
    fn held(&self, edge: EdgeId, to: u32) -> (Vec<(usize, usize)>, usize) {
        let port = self.port(edge, to);
        let st = lock(&port.state);
        let mut ids: Vec<_> = st.inputs.keys().copied().collect();
        ids.sort_unstable();
        let held = ids
            .iter()
            .map(|i| (st.inputs[i].floor_held, st.inputs[i].shared_held))
            .collect();
        (held, st.memory.as_ref().map_or(0, Reservation::size))
    }

    /// Input `from`'s unspent credit and queued frames.
    fn credit_and_queue(&self, edge: EdgeId, to: u32, from: u32) -> (usize, usize) {
        let port = self.port(edge, to);
        let st = lock(&port.state);
        st.inputs
            .get(&from)
            .map_or((0, 0), |i| (i.grant(), i.queue.len()))
    }

    /// Waits until input `from` queued frames and kept less credit than a
    /// floor: a sender with at least a floor of rows left then waits for
    /// more (`next_slice`).
    async fn until_spent(&self, edge: EdgeId, to: u32, from: u32) {
        within(async {
            loop {
                let (credit, queued) = self.credit_and_queue(edge, to, from);
                if credit < self.config.min_input_bytes && queued > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    fn assert_within_reservation(&self, edge: EdgeId, to: u32) {
        let (held, _) = self.held(edge, to);
        let shared: usize = held.iter().map(|h| h.1).sum();
        for (floor, _) in &held {
            assert!(*floor <= self.config.min_input_bytes, "{held:?}");
        }
        assert!(shared <= self.config.receiver_bytes, "{held:?}");
    }
}

#[tokio::test]
async fn frames_arrive_in_order_and_end() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(StreamFrame::EpochStart(context())).await.unwrap();
    tx.send(StreamFrame::Data(batch(10))).await.unwrap();
    tx.send(barrier(0)).await.unwrap();
    tx.send(watermark(1000)).await.unwrap();
    tx.send(barrier(1)).await.unwrap();
    tx.send(StreamFrame::End).await.unwrap();
    let got: Vec<_> = drain(&mut rx).await.into_iter().map(|(_, k)| k).collect();
    assert_eq!(
        got,
        ["start", "data10", "barrier0", "wm1000", "barrier1", "end"]
    );
}

#[tokio::test]
async fn ordering_violations_are_internal_errors() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let _rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(barrier(3)).await.unwrap();
    let gap = tx.send(barrier(5)).await.unwrap_err();
    assert!(
        gap.to_string().contains("barrier 5 after barrier 3"),
        "{gap}"
    );
    tx.send(watermark(2000)).await.unwrap();
    let fell = tx.send(watermark(1000)).await.unwrap_err();
    assert!(fell.to_string().contains("watermark fell"), "{fell}");
    tx.send(StreamFrame::End).await.unwrap();
    let after = tx.send(barrier(4)).await.unwrap_err();
    assert!(after.to_string().contains("after End"), "{after}");
    let other = Arc::new(Schema::new(vec![Field::new("w", DataType::Int64, false)]));
    let mut tx2 = ch.sender(EdgeId(8), 0, 0, other).unwrap();
    let schema_err = tx2.send(StreamFrame::Data(batch(1))).await.unwrap_err();
    assert!(
        schema_err.to_string().contains("another schema"),
        "{schema_err}"
    );
}

#[tokio::test]
async fn queued_barriers_are_bounded_and_freed_as_they_are_read() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let cap = u64::try_from(MAX_QUEUED_BARRIERS).unwrap();
    for e in 0..cap {
        tx.send(watermark(i64::try_from(e).unwrap() * 1000))
            .await
            .unwrap();
        tx.send(barrier(e)).await.unwrap();
    }
    let over = tx.send(barrier(cap)).await.unwrap_err();
    assert!(over.to_string().contains("barriers queued"), "{over}");
    // The refused barrier changed nothing: once one is read, it goes.
    let (_, first) = within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(kind(&first), "wm0");
    let (_, first) = within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(kind(&first), "barrier0");
    tx.send(barrier(cap)).await.unwrap();
    let over = tx.send(barrier(cap + 1)).await.unwrap_err();
    assert!(over.to_string().contains("barriers queued"), "{over}");
}

#[tokio::test]
async fn senders_and_receivers_are_unique_and_in_range() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let _tx = ch.sender(EDGE, 5, 0, schema()).unwrap();
    assert!(ch.sender(EDGE, 5, 0, schema()).is_err());
    assert!(ch.receiver(EDGE, 0, 0..2, mem).is_err());
    let (_root, mem) = memory(64 << 20);
    let _rx = ch.receiver(EDGE, 1, 0..2, mem).unwrap();
    assert!(ch.sender(EDGE, 3, 1, schema()).is_err());
    let (_root, mem) = memory(64 << 20);
    assert!(ch.receiver(EDGE, 1, 0..2, mem).is_err());
}

#[tokio::test]
async fn the_floors_and_shared_part_are_reserved() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(1 << 20);
    // 3 * 256 KiB + 8 MiB does not fit 1 MiB: the task fails to start.
    assert!(ch.receiver(EDGE, 0, 0..3, mem).is_err());
}

#[tokio::test]
async fn a_newer_watermark_replaces_the_pending_one_never_across_a_barrier() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(watermark(1000)).await.unwrap();
    tx.send(barrier(0)).await.unwrap();
    tx.send(watermark(2000)).await.unwrap();
    tx.send(epoch_start(1)).await.unwrap();
    tx.send(StreamFrame::Data(batch(1))).await.unwrap();
    tx.send(watermark(3000)).await.unwrap();
    tx.send(StreamFrame::End).await.unwrap();
    let got: Vec<_> = drain(&mut rx).await.into_iter().map(|(_, k)| k).collect();
    // 2000 is delayed past the rows, never 3000 moved ahead of them.
    assert_eq!(
        got,
        ["wm1000", "barrier0", "start", "data1", "wm3000", "end"]
    );
}

#[tokio::test]
async fn a_blocked_input_is_held_back_until_unblocked() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut a = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let mut b = ch.sender(EDGE, 1, 0, schema()).unwrap();
    rx.block(0);
    a.send(barrier(0)).await.unwrap();
    a.send(StreamFrame::End).await.unwrap();
    b.send(barrier(0)).await.unwrap();
    assert_eq!(
        within(rx.recv()).await.unwrap().map(|(i, f)| (i, kind(&f))),
        Some((1, "barrier0".into()))
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), rx.recv())
            .await
            .is_err()
    );
    rx.unblock(0);
    b.send(StreamFrame::End).await.unwrap();
    let got = drain(&mut rx).await;
    assert!(
        got.contains(&(0, "barrier0".into())) && got.contains(&(0, "end".into())),
        "{got:?}"
    );
}

#[tokio::test]
async fn data_is_sliced_and_waits_for_credit() {
    let ch = Arc::new(LocalStreamChannel::new(small()));
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    // 1,000 rows of ~8 bytes: far over the 5 KiB this input can hold.
    let send = tokio::spawn(async move {
        tx.send(StreamFrame::Data(batch(1000))).await.unwrap();
        tx.send(StreamFrame::End).await.unwrap();
    });
    let mut rows = 0;
    let mut frames = 0;
    while let Some((_, f)) = within(rx.recv()).await.unwrap() {
        ch.assert_within_reservation(EDGE, 0);
        if let StreamFrame::Data(b) = f {
            assert!(b.num_rows() <= 2048 / 8, "{}", b.num_rows());
            rows += b.num_rows();
            frames += 1;
        }
    }
    send.await.unwrap();
    assert_eq!(rows, 1000);
    assert!(frames >= 4, "{frames}");
}

#[tokio::test]
async fn an_oversized_row_goes_alone_and_grows_the_reservation() {
    let config = StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let one = rows_bytes(&batch(3), 1);
    assert!(one > 32, "{one}");
    let before = ch.held(EDGE, 0).1;
    let send = async {
        tx.send(StreamFrame::Data(batch(3))).await.unwrap();
        tx.send(StreamFrame::End).await.unwrap();
    };
    let recv = async {
        let mut got = Vec::new();
        while let Some((_, f)) = rx.recv().await.unwrap() {
            got.push(kind(&f));
        }
        got
    };
    let ((), got) = within(async { tokio::join!(send, recv) }).await;
    assert_eq!(got, ["data1", "data1", "data1", "end"]);
    assert_eq!(ch.held(EDGE, 0).1, before, "the excess is returned");
}

#[tokio::test]
async fn an_oversized_row_fails_when_memory_is_refused() {
    let config = StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(1 << 20);
    let _rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    // One row whose estimate is a whole 8 MiB buffer (a slice keeps it): over the 1 MiB pool.
    let huge = batch(1 << 20);
    let err = within(tx.send(StreamFrame::Data(huge.slice(0, 1).unwrap())))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("MEMORY"), "{err}");
}

#[tokio::test]
async fn one_blocked_input_and_a_full_shared_part_do_not_hang() {
    let ch = Arc::new(LocalStreamChannel::new(small()));
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut a = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let mut b = ch.sender(EDGE, 1, 0, schema()).unwrap();
    // Input 0 fills what it can, then is blocked (aligning on its barrier).
    a.send(barrier(0)).await.unwrap();
    let fill = tokio::spawn(async move {
        a.send(epoch_start(1)).await.unwrap();
        a.send(StreamFrame::Data(batch(2000))).await.unwrap();
        a.send(StreamFrame::End).await.unwrap();
    });
    assert_eq!(
        within(rx.recv()).await.unwrap().map(|(i, f)| (i, kind(&f))),
        Some((0, "barrier0".into()))
    );
    rx.block(0);
    ch.until_spent(EDGE, 0, 0).await;
    ch.assert_within_reservation(EDGE, 0);
    // Input 1 still moves rows through its floor.
    let feed = tokio::spawn(async move {
        b.send(StreamFrame::Data(batch(1000))).await.unwrap();
        b.send(barrier(0)).await.unwrap();
        b.send(StreamFrame::End).await.unwrap();
    });
    let mut rows = 0;
    while rows < 1000 {
        let (i, f) = within(rx.recv()).await.unwrap().unwrap();
        assert_eq!(i, 1);
        if let StreamFrame::Data(d) = f {
            rows += d.num_rows();
        }
        ch.assert_within_reservation(EDGE, 0);
    }
    assert_eq!(
        within(rx.recv()).await.unwrap().map(|(i, f)| (i, kind(&f))),
        Some((1, "barrier0".into()))
    );
    within(feed).await.unwrap();
    rx.unblock(0);
    let mut rows0 = 0;
    loop {
        match within(rx.recv()).await.unwrap() {
            Some((0, StreamFrame::Data(d))) => rows0 += d.num_rows(),
            Some((0, StreamFrame::EpochStart(_)) | (0 | 1, StreamFrame::End)) => {}
            None => break,
            other => panic!("{:?}", other.map(|(i, f)| (i, kind(&f)))),
        }
    }
    assert_eq!(rows0, 2000);
    within(fill).await.unwrap();
}

#[tokio::test]
async fn a_blocked_input_may_spend_an_earlier_grant_on_the_next_epoch() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut a = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let _b = ch.sender(EDGE, 1, 0, schema()).unwrap();
    a.send(barrier(0)).await.unwrap();
    assert!(within(rx.recv()).await.unwrap().is_some());
    rx.block(0);
    let granted = {
        let port = ch.port(EDGE, 0);
        lock(&port.state).inputs[&0].grant()
    };
    assert!(granted > 0);
    // The rows of epoch 1 under the grant input 0 got before it was blocked.
    a.send(StreamFrame::EpochStart(context())).await.unwrap();
    let fits = (granted / rows_bytes(&batch(64), 1)).min(64) as i64;
    within(a.send(StreamFrame::Data(batch(fits))))
        .await
        .unwrap();
    ch.assert_within_reservation(EDGE, 0);
    let port = ch.port(EDGE, 0);
    assert!(lock(&port.state).inputs[&0].grant() < granted);
}

#[tokio::test]
async fn a_sender_dropped_without_end_fails_the_receiver() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(barrier(0)).await.unwrap();
    drop(tx);
    assert!(within(rx.recv()).await.unwrap().is_some());
    let err = within(rx.recv()).await.unwrap_err();
    assert!(err.to_string().contains("without End"), "{err}");
}

#[tokio::test]
async fn a_dropped_receiver_fails_its_senders() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (root, mem) = memory(64 << 20);
    let rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    assert!(root.reserved() > 0);
    drop(rx);
    assert_eq!(root.reserved(), 0, "the receiver's memory is released");
    assert!(tx.send(barrier(0)).await.is_err());
    assert!(within(tx.send(StreamFrame::Data(batch(1)))).await.is_err());
}

#[test]
fn defaults_match_the_design() {
    let c = StreamChannelConfig::default();
    assert_eq!(
        (c.min_input_bytes, c.receiver_bytes, c.max_frame_bytes),
        (256 << 10, 8 << 20, 4 << 20)
    );
    assert_eq!(FRAME_VERSION, 1);
}

#[tokio::test]
async fn an_oversized_row_of_a_blocked_input_goes_once_unblocked_without_new_credit() {
    let config = StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    // Blocked while holding its whole grant: the unblock's regrant adds nothing.
    rx.block(0);
    let send = async {
        tx.send(StreamFrame::Data(batch(1))).await.unwrap();
        tx.send(StreamFrame::End).await.unwrap();
    };
    let recv = async {
        tokio::task::yield_now().await;
        rx.unblock(0);
        let mut got = Vec::new();
        while let Some((_, f)) = rx.recv().await.unwrap() {
            got.push(kind(&f));
        }
        got
    };
    let ((), got) = within(async { tokio::join!(send, recv) }).await;
    assert_eq!(got, ["data1", "end"]);
}

/// Takes the grant to tell and records it told: its bytes and whether it
/// told an empty queue (`(0, false)` for none).
#[expect(clippy::unwrap_used, reason = "test helper")]
fn tell(input: &mut BridgedInput) -> (u64, bool) {
    match input.take_credit().unwrap() {
        Some(g) => {
            input.told(g);
            (g.bytes, g.empty)
        }
        None => (0, false),
    }
}

#[tokio::test]
async fn a_bridged_input_advertises_its_grant_once_and_refuses_an_overcharge() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    assert!(
        ch.sender(EDGE, 0, 0, schema()).is_err(),
        "one sender per input"
    );
    // Its floor plus its part of the shared bytes, capped at a quarter of
    // them (half the shared part over two inputs); the queue is empty.
    assert_eq!(tell(&mut input), (1024 + 1024, true));
    assert_eq!(tell(&mut input), (0, false), "told once");
    let b = batch(10);
    let charge = 1100;
    input.push_data(b.clone(), charge, charge, 0).unwrap();
    let err = input.push_data(b.clone(), 1 << 20, 1 << 20, 0).unwrap_err();
    assert!(err.to_string().contains("advertised"), "{err}");
    let err = input.push_data(b, 11, 10, 0).unwrap_err();
    assert!(err.to_string().contains("charged 10 + 0"), "{err}");
    assert!(input.push_control(StreamFrame::Data(batch(1))).is_err());
    let (_, f) = within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(kind(&f), "data10");
    // Reading the frame frees its bytes and empties the queue.
    assert_eq!(tell(&mut input), (charge as u64, true));
    input.push_control(StreamFrame::End).unwrap();
    assert!(input.take_credit().unwrap().is_none(), "nothing after End");
    drop(input);
    drop(rx);
}

#[tokio::test]
async fn a_bridged_input_merges_small_grants_while_its_sender_holds_the_floor() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    // The floor plus half the shared part (the cap of one input).
    assert_eq!(tell(&mut input), (1024 + 2048, true));
    for charge in [100, 600, 5] {
        input.push_data(batch(1), charge, charge, 0).unwrap();
    }
    // 100 bytes come free while the sender holds 2,367 and the queue is
    // not empty: not worth a message.
    within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(tell(&mut input), (0, false));
    // 600 more: 700 waiting, past half the floor.
    within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(tell(&mut input), (700, false));
    // The queue empties: told even for 5 bytes, once.
    within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(tell(&mut input), (5, true));
    assert_eq!(tell(&mut input), (0, false));
    input.push_control(StreamFrame::End).unwrap();
    drop(rx);

    // No shared part: the sender holds less than the floor after any frame,
    // so even 10 freed bytes are told, with the queue not empty.
    let ch = LocalStreamChannel::new(StreamChannelConfig {
        receiver_bytes: 0,
        ..small()
    });
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    assert_eq!(tell(&mut input), (1024, true));
    input.push_data(batch(1), 10, 10, 0).unwrap();
    input.push_data(batch(1), 10, 10, 0).unwrap();
    within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(tell(&mut input), (10, false));
    input.push_control(StreamFrame::End).unwrap();
}

#[tokio::test]
async fn a_bridged_oversized_row_is_accepted_only_right_after_an_empty_grant() {
    let config = StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    };
    let ch = LocalStreamChannel::new(config);
    let (root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let (grant, empty) = tell(&mut input);
    assert_eq!((grant, empty), (16 + 8, true));
    let grant = usize::try_from(grant).unwrap();
    let b = batch(1);
    let one = rows_bytes(&b, 1);
    assert!(one > grant && one > 16, "{one}");
    let refused = |e: KrishivError| {
        assert!(e.to_string().contains("empty-queue grant"), "{e}");
    };
    // The sender may not send what follows; the bridge says so.
    refused(input.push_data(b.clone(), one, 0, one).unwrap_err());
    refused(
        input
            .push_data(batch(2), one, grant, one - grant)
            .unwrap_err(),
    );
    refused(input.push_data(b.clone(), 16, 8, 8).unwrap_err());
    // A frame queued since the empty grant: the queue may not be empty.
    input.push_control(barrier(1)).unwrap();
    refused(
        input
            .push_data(b.clone(), one, grant, one - grant)
            .unwrap_err(),
    );
    assert_eq!(tell(&mut input), (0, false));
    // Read and blocked, as the reader blocks at a barrier: empty, but no
    // empty grant while blocked.
    let (_, f) = within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(kind(&f), "barrier1");
    rx.block(0);
    assert_eq!(tell(&mut input), (0, false));
    rx.unblock(0);
    assert_eq!(tell(&mut input), (0, true));
    input.push_control(epoch_start(2)).unwrap();
    refused(
        input
            .push_data(b.clone(), one, grant, one - grant)
            .unwrap_err(),
    );
    let (_, f) = within(rx.recv()).await.unwrap().unwrap();
    assert_eq!(kind(&f), "start");
    // Empty and unblocked again: told once, and the row may come.
    assert_eq!(tell(&mut input), (0, true));
    assert_eq!(tell(&mut input), (0, false));
    input.push_data(b, one, grant, one - grant).unwrap();
    // The pool reserves in steps: the excess is covered, not matched.
    assert!(root.reserved() >= 16 + 16 + one - grant);
    input.push_control(StreamFrame::End).unwrap();
    let mut got = Vec::new();
    while let Some((_, f)) = within(rx.recv()).await.unwrap() {
        got.push(kind(&f));
    }
    assert_eq!(got, ["data1", "end"]);
    drop(rx);
    assert_eq!(root.reserved(), 0);
}

#[tokio::test]
async fn a_dropped_bridged_input_fails_the_receiver_and_a_gone_receiver_fails_it() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    drop(input);
    assert!(within(rx.recv()).await.is_err());

    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let changed = input.changed();
    drop(rx);
    within(changed).await;
    assert!(input.take_credit().is_err());
    assert!(input.push_data(batch(1), 0, 0, 0).is_err());
}

fn stream_exchange(keys: Vec<usize>) -> crate::physical::StreamExchangePlan {
    crate::physical::StreamExchangePlan {
        edge: EDGE,
        input: Box::new(crate::physical::PhysNode::OneRow),
        keys,
        schema: schema(),
    }
}

/// Two writers (tasks 0 and 1 of a stage) into 3 tasks: each task gets the
/// rows of its key groups only, every control frame of both inputs, and
/// each input's barrier after its rows.
#[tokio::test]
async fn a_writer_routes_rows_by_key_group_and_sends_control_frames_to_every_task() {
    const TASKS: u32 = 3;
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let mut roots = Vec::new();
    let mut rxs = Vec::new();
    for to in 0..TASKS {
        let (root, mem) = memory(64 << 20);
        roots.push(root);
        rxs.push(ch.receiver(EDGE, to, 0..2, mem).unwrap());
    }
    let plan = stream_exchange(vec![0]);
    for from in 0..2 {
        let mut w = StreamExchangeWriter::open(&ch, &plan, from, TASKS).unwrap();
        w.send(StreamFrame::EpochStart(context())).await.unwrap();
        w.send(StreamFrame::Data(batch(100))).await.unwrap();
        w.send(barrier(0)).await.unwrap();
        w.send(watermark(1000)).await.unwrap();
        w.send(StreamFrame::End).await.unwrap();
    }
    let mut rows = 0;
    for (to, rx) in rxs.iter_mut().enumerate() {
        let mut per_input: [Vec<String>; 2] = [Vec::new(), Vec::new()];
        while let Some((i, f)) = within(rx.recv()).await.unwrap() {
            if let StreamFrame::Data(b) = &f {
                let mut targets = Vec::new();
                stream_targets(b, &[0], plan.scheme(), TASKS, &mut targets).unwrap();
                assert!(targets.iter().all(|&t| t as usize == to), "task {to}");
                rows += b.num_rows();
                per_input[i as usize].push("data".into());
            } else {
                per_input[i as usize].push(kind(&f));
            }
        }
        for got in &per_input {
            let got: Vec<_> = got.iter().filter(|k| *k != "data").collect();
            assert_eq!(got, ["start", "barrier0", "wm1000", "end"], "task {to}");
        }
    }
    assert_eq!(rows, 200);
}

/// With no key columns every row goes to the owner of the empty key's
/// group; the other tasks see the control frames only.
#[tokio::test]
async fn a_global_writer_sends_every_row_to_one_task() {
    const TASKS: u32 = 8;
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let mut roots = Vec::new();
    let mut rxs = Vec::new();
    for to in 0..TASKS {
        let (root, mem) = memory(64 << 20);
        roots.push(root);
        rxs.push(ch.receiver(EDGE, to, 0..1, mem).unwrap());
    }
    let mut w = StreamExchangeWriter::open(&ch, &stream_exchange(Vec::new()), 0, TASKS).unwrap();
    assert!(format!("{w:?}").contains("tasks: 8"));
    w.send(StreamFrame::Data(batch(5))).await.unwrap();
    w.send(StreamFrame::Data(batch(0))).await.unwrap();
    w.send(StreamFrame::End).await.unwrap();
    let owner = route(
        &batch(1),
        &[],
        crate::physical::HashScheme::KeyGroupV1,
        TASKS,
    )
    .unwrap()[0]
        .0;
    assert_ne!(owner, 0);
    for (to, rx) in rxs.iter_mut().enumerate() {
        let got: Vec<_> = drain(rx).await.into_iter().map(|(_, k)| k).collect();
        if to == owner as usize {
            assert_eq!(got, ["data5", "end"]);
        } else {
            assert_eq!(got, ["end"], "task {to}");
        }
    }
}

#[test]
fn a_writer_needs_a_task_and_a_channel_that_builds_its_senders() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    assert!(StreamExchangeWriter::open(&ch, &stream_exchange(vec![0]), 0, 0).is_err());
    StreamExchangeWriter::open(&ch, &stream_exchange(vec![0]), 0, 2).unwrap();
    // The same (edge, from, to) twice.
    assert!(StreamExchangeWriter::open(&ch, &stream_exchange(vec![0]), 0, 2).is_err());
}

fn wm_state(us: i64, state: InputState) -> StreamFrame {
    StreamFrame::Watermark(WatermarkFrame {
        event_time_us: us,
        state,
    })
}

fn epoch_start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

#[expect(clippy::unwrap_used, reason = "test helper")]
fn reader_over(
    ch: &LocalStreamChannel,
    inputs: u32,
) -> (
    StreamExchangeReader,
    Vec<Box<dyn StreamSender>>,
    Arc<dyn MemoryPool>,
) {
    let (root, mem) = memory(64 << 20);
    let reader = StreamExchangeReader::open(ch, EDGE, 0, 0..inputs, mem).unwrap();
    let senders = (0..inputs)
        .map(|from| ch.sender(EDGE, from, 0, schema()).unwrap())
        .collect();
    (reader, senders, root)
}

/// Every input sends `EpochStart(0)`; the reader forwards one.
#[expect(clippy::unwrap_used, reason = "test helper")]
async fn open_epoch(r: &mut StreamExchangeReader, tx: &mut [Box<dyn StreamSender>]) {
    for t in tx.iter_mut() {
        t.send(epoch_start(0)).await.unwrap();
    }
    assert_eq!(reader_next(r).await, "start");
}

#[expect(clippy::unwrap_used, reason = "test helper")]
async fn reader_next(r: &mut StreamExchangeReader) -> String {
    kind(&within(r.recv()).await.unwrap().unwrap())
}

#[expect(clippy::unwrap_used, reason = "test helper")]
async fn reader_drain(r: &mut StreamExchangeReader) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(f) = within(r.recv()).await.unwrap() {
        out.push(kind(&f));
    }
    out
}

/// Barrier alignment holds the early input's next-epoch rows back, dedups
/// `EpochStart`, and returns one barrier and one `End`.
#[tokio::test]
async fn a_reader_aligns_barriers_dedups_epoch_starts_and_ends_once() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    for t in &mut tx {
        t.send(epoch_start(0)).await.unwrap();
    }
    tx[0].send(StreamFrame::Data(batch(1))).await.unwrap();
    tx[0].send(barrier(0)).await.unwrap();
    tx[0].send(epoch_start(1)).await.unwrap();
    tx[0].send(StreamFrame::Data(batch(7))).await.unwrap();
    tx[1].send(StreamFrame::Data(batch(2))).await.unwrap();
    tx[1].send(barrier(0)).await.unwrap();
    tx[1].send(epoch_start(1)).await.unwrap();
    for t in &mut tx {
        t.send(StreamFrame::End).await.unwrap();
    }
    let got = reader_drain(&mut r).await;
    let b = got.iter().position(|k| k == "barrier0").unwrap();
    assert_eq!(got.iter().filter(|k| *k == "start").count(), 2, "{got:?}");
    assert_eq!(got.iter().filter(|k| *k == "barrier0").count(), 1);
    assert!(got[..b].contains(&"data1".to_owned()) && got[..b].contains(&"data2".to_owned()));
    // The early input's next-epoch rows come once, after the barrier.
    let d7: Vec<_> = got
        .iter()
        .enumerate()
        .filter(|(_, k)| *k == "data7")
        .map(|(p, _)| p)
        .collect();
    assert_eq!(d7.len(), 1, "{got:?}");
    assert!(b < d7[0] && d7[0] < got.len() - 1, "{got:?}");
    assert_eq!(got.last().unwrap(), "end");
    assert_eq!(got.iter().filter(|k| *k == "end").count(), 1);
}

/// The merged watermark is the min of counted inputs, never falls, and an
/// idle input does not hold it back.
#[tokio::test]
async fn a_reader_merges_watermarks() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    open_epoch(&mut r, &mut tx).await;
    // Each frame is read before the next is sent, so the channel's
    // latest-wins never folds one into another.
    tx[0].send(watermark(5000)).await.unwrap();
    // Input 1 has no value yet: it holds the merge at i64::MIN.
    assert_eq!(reader_next(&mut r).await, "wm-9223372036854775808");
    tx[1]
        .send(wm_state(i64::MIN, InputState::Idle))
        .await
        .unwrap();
    // Idle, input 1 no longer holds it back.
    assert_eq!(reader_next(&mut r).await, "wm5000");
    tx[0].send(watermark(7000)).await.unwrap();
    assert_eq!(reader_next(&mut r).await, "wm7000");
    // Active again at 9000: the min stays 7000, so nothing new is sent.
    tx[1]
        .send(wm_state(9000, InputState::Active))
        .await
        .unwrap();
    tx[0].send(StreamFrame::End).await.unwrap();
    // Input 0 ended: input 1 alone counts.
    assert_eq!(reader_next(&mut r).await, "wm9000");
    tx[1].send(StreamFrame::End).await.unwrap();
    assert_eq!(reader_drain(&mut r).await, ["end"]);
}

#[tokio::test]
async fn an_input_idle_from_the_start_adds_no_value_to_the_idle_max() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    open_epoch(&mut r, &mut tx).await;
    tx[0].send(wm_state(4000, InputState::Idle)).await.unwrap();
    tx[1]
        .send(wm_state(i64::MIN, InputState::Idle))
        .await
        .unwrap();
    for t in &mut tx {
        t.send(StreamFrame::End).await.unwrap();
    }
    let got = reader_drain(&mut r).await;
    // Input 0 alone is idle with 4000; input 1 (MIN, Idle) changes nothing.
    assert_eq!(got, ["wm-9223372036854775808", "wm4000", "end"], "{got:?}");
}

/// A paused counted input makes the frame `Paused`.
#[tokio::test]
async fn a_paused_input_makes_the_merged_frame_paused() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    open_epoch(&mut r, &mut tx).await;
    tx[0]
        .send(wm_state(3000, InputState::Paused))
        .await
        .unwrap();
    tx[1]
        .send(wm_state(4000, InputState::Active))
        .await
        .unwrap();
    let f = within(r.recv()).await.unwrap().unwrap();
    assert!(matches!(
        f,
        StreamFrame::Watermark(WatermarkFrame {
            event_time_us: i64::MIN,
            state: InputState::Paused
        })
    ));
    let f = within(r.recv()).await.unwrap().unwrap();
    assert!(matches!(
        f,
        StreamFrame::Watermark(WatermarkFrame {
            event_time_us: 3000,
            state: InputState::Paused
        })
    ));
}

/// Barriers with different epochs on two inputs are `INTERNAL_ERROR`; an
/// input that ended counts as aligned.
#[tokio::test]
async fn a_reader_refuses_mismatched_barriers_and_counts_ended_inputs_as_aligned() {
    async fn kinds(r: &mut StreamExchangeReader, n: usize) -> Vec<String> {
        let mut seen = Vec::new();
        for _ in 0..n {
            seen.push(kind(&within(r.recv()).await.unwrap().unwrap()));
        }
        seen
    }
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    for t in &mut tx {
        for f in [epoch_start(0), barrier(0), epoch_start(1), barrier(1)] {
            t.send(f).await.unwrap();
        }
    }
    assert_eq!(
        kinds(&mut r, 4).await,
        ["start", "barrier0", "start", "barrier1"]
    );

    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    tx[0].send(epoch_start(0)).await.unwrap();
    tx[0].send(barrier(0)).await.unwrap();
    tx[1].send(StreamFrame::End).await.unwrap();
    assert_eq!(kinds(&mut r, 2).await, ["start", "barrier0"]);

    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    for f in [epoch_start(0), barrier(0), epoch_start(1), barrier(1)] {
        tx[0].send(f).await.unwrap();
    }
    for f in [
        epoch_start(0),
        barrier(0),
        epoch_start(1),
        StreamFrame::Data(batch(1)),
        barrier(1),
    ] {
        tx[1].send(f).await.unwrap();
    }
    assert_eq!(kinds(&mut r, 2).await, ["start", "barrier0"]);
    assert_eq!(kinds(&mut r, 3).await, ["start", "data1", "barrier1"]);

    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 1);
    for f in [epoch_start(0), barrier(0), epoch_start(1), barrier(1)] {
        tx[0].send(f).await.unwrap();
    }
    assert_eq!(
        kinds(&mut r, 4).await,
        ["start", "barrier0", "start", "barrier1"]
    );
    assert!(StreamExchangeReader::open(&ch, EDGE, 1, 0..0, memory(1 << 20).1).is_err());
}

/// A receiver that could give an input no credit at all (no floor and a
/// shared part that rounds to zero per input) is refused up front instead of
/// hanging its senders.
#[test]
fn receiver_refuses_a_config_with_no_credit_for_an_input() {
    let ch = LocalStreamChannel::new(StreamChannelConfig {
        min_input_bytes: 0,
        receiver_bytes: 1,
        max_frame_bytes: 2048,
    });
    let (_pool, mem) = memory(1 << 20);
    let err = ch.receiver(EDGE, 0, 0..1, mem).err().map(|e| e.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|e| e.contains("cannot give its 1 inputs any credit")),
        "{err:?}"
    );
    // A floor alone, or a shared part of at least one byte per input, is enough.
    let ok = LocalStreamChannel::new(StreamChannelConfig {
        min_input_bytes: 0,
        receiver_bytes: 2,
        max_frame_bytes: 2048,
    });
    let (_pool, mem) = memory(1 << 20);
    assert!(ok.receiver(EDGE, 0, 0..1, mem).is_ok());
}

/// No rows left is never a frame (it used to clamp to `1..=0` and panic).
#[test]
fn next_slice_with_no_rows_left_is_none() {
    let b = batch(4);
    assert_eq!(next_slice(&b, 0, 4096, true, &small()), None);
    assert_eq!(next_slice(&b, 0, 0, true, &small()), None);
}

/// A sender that fails while its input is blocked is reported at once, not
/// after an unblock that may never come.
#[tokio::test]
async fn a_failed_sender_of_a_blocked_input_is_reported() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut a = ch.sender(EDGE, 0, 0, schema()).unwrap();
    let _b = ch.sender(EDGE, 1, 0, schema()).unwrap();
    rx.block(0);
    a.send(barrier(0)).await.unwrap();
    drop(a);
    let err = within(rx.recv()).await.err().map(|e| e.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|e| e.contains("stream input 0 ended without End")),
        "{err:?}"
    );
}

/// Dropping the receiver frees the batches still queued (the port outlives
/// it) and gives their memory back.
#[tokio::test]
async fn dropping_the_receiver_frees_queued_batches() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (root, mem) = memory(64 << 20);
    let rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(StreamFrame::EpochStart(context())).await.unwrap();
    let b = batch(10);
    let weak = Arc::downgrade(b.data().column(0));
    tx.send(StreamFrame::Data(b)).await.unwrap();
    drop(rx);
    assert_eq!(root.reserved(), 0);
    assert!(
        weak.upgrade().is_none(),
        "a queued batch outlived the receiver"
    );
}

/// A channel whose one receiver replays a fixed list of frames: it reaches
/// the reader's own checks with orders a real channel refuses at the sender.
#[derive(Debug)]
struct Scripted(std::sync::Mutex<Option<Vec<(u32, StreamFrame)>>>);

#[derive(Debug)]
struct ScriptedRx(std::collections::VecDeque<(u32, StreamFrame)>);

impl StreamReceiver for ScriptedRx {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<(u32, StreamFrame)>>> {
        Box::pin(async move { Ok(self.0.pop_front()) })
    }
    fn block(&mut self, _input: u32) {}
    fn unblock(&mut self, _input: u32) {}
}

impl StreamChannel for Scripted {
    fn sender(&self, _: EdgeId, _: u32, _: u32, _: SchemaRef) -> Result<Box<dyn StreamSender>> {
        Err(internal("scripted channel has no sender".into()))
    }
    fn receiver(
        &self,
        _: EdgeId,
        _: u32,
        _: Range<u32>,
        _: Reservation,
    ) -> Result<Box<dyn StreamReceiver>> {
        let frames = lock(&self.0).take().unwrap_or_default();
        Ok(Box::new(ScriptedRx(frames.into())))
    }
}

#[expect(clippy::unwrap_used, reason = "test helper")]
async fn scripted_error(inputs: u32, frames: Vec<(u32, StreamFrame)>) -> String {
    let ch = Scripted(std::sync::Mutex::new(Some(frames)));
    let mut r = StreamExchangeReader::open(&ch, EDGE, 0, 0..inputs, memory(1 << 20).1).unwrap();
    loop {
        match within(r.recv()).await {
            Ok(Some(_)) => {}
            Ok(None) => return "no error".into(),
            Err(e) => {
                assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
                return e.to_string();
            }
        }
    }
}

/// The reader's own barrier checks: barriers 0 and 1 on different inputs, inputs
/// that start different epochs after a barrier, and the epoch after `u64::MAX` (no wrap to 0).
#[tokio::test]
async fn a_scripted_reader_refuses_mismatched_epochs_and_rollover() {
    let e = scripted_error(
        2,
        vec![
            (0, epoch_start(0)),
            (1, epoch_start(0)),
            (0, barrier(0)),
            (1, barrier(1)),
        ],
    )
    .await;
    assert!(e.contains("barrier 1 of input 1 outside its epoch"), "{e}");
    let e = scripted_error(
        2,
        vec![
            (0, epoch_start(0)),
            (1, epoch_start(0)),
            (0, barrier(0)),
            (1, barrier(0)),
            (0, epoch_start(2)),
            (1, epoch_start(1)),
        ],
    )
    .await;
    assert!(
        e.contains("EpochStart 1 of input 1 where epoch 2 starts"),
        "{e}"
    );
    let e = scripted_error(
        1,
        vec![
            (0, epoch_start(u64::MAX)),
            (0, barrier(u64::MAX)),
            (0, epoch_start(0)),
        ],
    )
    .await;
    assert!(
        e.contains(&format!("EpochStart 0 of input 0 after epoch {}", u64::MAX)),
        "{e}"
    );
}

/// A replay planned past a damaged checkpoint skips epochs: the channel and the reader carry
/// `EpochStart(4)` after barrier 1, but not a barrier of another epoch than the one started.
#[tokio::test]
async fn the_exchange_carries_a_planned_epoch_gap() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    for frame in [
        epoch_start(1),
        barrier(1),
        epoch_start(4),
        StreamFrame::Data(batch(10)),
    ] {
        tx.send(frame).await.unwrap();
    }
    let e = tx.send(barrier(2)).await.unwrap_err();
    assert!(e.to_string().contains("barrier 2 after barrier 1"), "{e}");
    tx.send(barrier(4)).await.unwrap();
    let back = tx.send(epoch_start(3)).await.unwrap_err();
    assert!(
        back.to_string().contains("EpochStart(3) after barrier 4"),
        "{back}"
    );
    tx.send(StreamFrame::End).await.unwrap();
    let got: Vec<_> = drain(&mut rx).await.into_iter().map(|(_, k)| k).collect();
    assert_eq!(
        got,
        ["start", "barrier1", "start", "data10", "barrier4", "end"]
    );
}

/// The channel's sender refuses the epoch after `u64::MAX` too (no wrap to 0).
#[tokio::test]
async fn the_channel_refuses_an_epoch_rollover() {
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (_root, mem) = memory(64 << 20);
    let _rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let mut tx = ch.sender(EDGE, 0, 0, schema()).unwrap();
    tx.send(barrier(u64::MAX)).await.unwrap();
    let start = tx.send(epoch_start(0)).await.unwrap_err();
    assert!(
        start.to_string().contains("EpochStart(0) after barrier"),
        "{start}"
    );
    let wrap = tx.send(barrier(0)).await.unwrap_err();
    assert!(
        wrap.to_string().contains("barrier 0 after barrier"),
        "{wrap}"
    );
}

/// S2 R4: data or a watermark before the input's `EpochStart`, and a barrier kind that differs
/// between inputs, are `INTERNAL_ERROR` (rows after a barrier before the next `EpochStart` are
/// refused earlier, by the sender).
#[tokio::test]
async fn a_reader_refuses_frames_outside_an_epoch_and_mixed_barrier_kinds() {
    for early in [watermark(5), StreamFrame::Data(batch(1))] {
        let ch = LocalStreamChannel::new(StreamChannelConfig::default());
        let (mut r, mut tx, _root) = reader_over(&ch, 1);
        tx[0].send(early).await.unwrap();
        let e = within(r.recv()).await.unwrap_err();
        assert!(e.to_string().contains("before its EpochStart"), "{e}");
    }
    let ch = LocalStreamChannel::new(StreamChannelConfig::default());
    let (mut r, mut tx, _root) = reader_over(&ch, 2);
    open_epoch(&mut r, &mut tx).await;
    tx[0].send(barrier(0)).await.unwrap();
    tx[1]
        .send(StreamFrame::Barrier(BarrierFrame {
            epoch: EpochId(0),
            kind: BarrierKind::Checkpoint,
        }))
        .await
        .unwrap();
    let e = within(r.recv()).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::InternalError
    );
    assert!(e.to_string().contains("another input's"), "{e}");
}
