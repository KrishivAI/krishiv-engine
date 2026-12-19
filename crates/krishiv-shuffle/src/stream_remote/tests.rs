// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel over an in-memory connection: ordering, credit,
//! oversized rows and the failure cases of the module docs.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::StreamExt as _;
use futures::channel::mpsc;
use futures::executor::block_on;
use futures::future::{BoxFuture, join3};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, FRAME_VERSION, InputState, LocalStreamChannel, StreamChannel,
    StreamChannelConfig, StreamFrame, StreamReceiver, StreamSender, WatermarkFrame,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId, WatermarkView};

use super::{RemoteSender, Result, WireRx, WireTx, bridge};
use crate::stream_wire::{WireEvent, WireMessage, decode, encode, encode_data, hello};

const EDGE: EdgeId = EdgeId(3);

struct Tx(mpsc::UnboundedSender<WireMessage>);
struct Rx(mpsc::UnboundedReceiver<WireMessage>);

impl WireTx for Tx {
    fn send(&mut self, msg: WireMessage) -> BoxFuture<'_, Result<()>> {
        let sent = self
            .0
            .unbounded_send(msg)
            .map_err(|e| super::internal(format!("closed: {}", e.is_disconnected())));
        Box::pin(async move { sent })
    }
}

impl WireRx for Rx {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<WireMessage>>> {
        Box::pin(async move { Ok(self.0.next().await) })
    }
}

/// Two connected ends: (sender side, bridge side).
#[expect(clippy::type_complexity, reason = "test helper")]
fn wire() -> (
    (Box<dyn WireTx>, Box<dyn WireRx>),
    (Box<dyn WireTx>, Box<dyn WireRx>),
) {
    let (a_tx, b_rx) = mpsc::unbounded();
    let (b_tx, a_rx) = mpsc::unbounded();
    (
        (Box::new(Tx(a_tx)), Box::new(Rx(a_rx))),
        (Box::new(Tx(b_tx)), Box::new(Rx(b_rx))),
    )
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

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

fn tiny() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    }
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

/// Every frame until every input ended, as `kind` strings; data rows summed
/// per frame are checked against `max_rows`.
async fn drain(rx: &mut Box<dyn StreamReceiver>, max_rows: usize) -> Result<Vec<String>> {
    let mut out = Vec::new();
    while let Some((_, f)) = rx.recv().await? {
        if let StreamFrame::Data(b) = &f {
            assert!(b.num_rows() <= max_rows, "{} rows", b.num_rows());
        }
        out.push(kind(&f));
    }
    Ok(out)
}

/// [`drain`], plus the rows received, as one batch of `schema`.
async fn drain_rows(
    rx: &mut Box<dyn StreamReceiver>,
    max_rows: usize,
    schema: &SchemaRef,
) -> Result<(Vec<String>, RecordBatch)> {
    let (mut out, mut rows) = (Vec::new(), Vec::new());
    while let Some((_, f)) = rx.recv().await? {
        if let StreamFrame::Data(b) = &f {
            assert!(b.num_rows() <= max_rows, "{} rows", b.num_rows());
            rows.push(b.clone());
        }
        out.push(kind(&f));
    }
    Ok((out, Batch::concat(schema, &rows)?.data().clone()))
}

fn barrier(e: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind: BarrierKind::Checkpoint,
    })
}

#[test]
fn frames_cross_in_order_and_data_is_sliced_by_credit() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, small()).await?;
        tx.send(barrier(1)).await?;
        tx.send(epoch_start(2)).await?;
        tx.send(StreamFrame::Data(batch(1000))).await?;
        tx.send(StreamFrame::Watermark(WatermarkFrame {
            event_time_us: 5,
            state: InputState::Active,
        }))
        .await?;
        tx.send(barrier(2)).await?;
        tx.send(StreamFrame::End).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 2048 / 8),
    ));
    bridged.unwrap();
    sent.unwrap();
    let got = got.unwrap();
    let data: Vec<_> = got.iter().filter(|k| k.starts_with("data")).collect();
    assert!(data.len() >= 4, "{got:?}");
    let rows: usize = data.iter().map(|k| k[4..].parse::<usize>().unwrap()).sum();
    assert_eq!(rows, 1000);
    assert_eq!(got.first().map(String::as_str), Some("barrier1"));
    assert_eq!(&got[got.len() - 3..], ["wm5", "barrier2", "end"]);
}

#[test]
fn an_oversized_row_goes_alone() {
    let ch = LocalStreamChannel::new(tiny());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, tiny()).await?;
        tx.send(StreamFrame::Data(batch(3))).await?;
        tx.send(StreamFrame::End).await
    };
    let (sent, bridged, got) = block_on(join3(send, bridge(input, btx, brx, 0), drain(&mut rx, 1)));
    sent.unwrap();
    bridged.unwrap();
    // Each row waited for the one before it to be read (the receiver's
    // shrink of the excess is the local channel's, tested there).
    assert_eq!(got.unwrap(), ["data1", "data1", "data1", "end"]);
}

#[test]
fn a_sender_that_dies_without_end_fails_the_receiver() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, small()).await?;
        tx.send(StreamFrame::Data(batch(10))).await
        // `tx` dropped here: the connection closes without End.
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 1000),
    ));
    sent.unwrap();
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("closed before End"), "{err}");
    let err = got.unwrap_err().to_string();
    assert!(err.contains("without End"), "{err}");
}

#[test]
fn a_charge_above_the_advertised_credit_fails_the_input() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((mut stx, _srx), (btx, brx)) = wire();
    // A peer that ignores credit: 1 MiB charged against the 5 KiB granted.
    let send = async {
        stx.send(hello()).await?;
        stx.send(encode_data(&batch(10), 1 << 20, 0).unwrap())
            .await?;
        stx.send(encode(&StreamFrame::End).unwrap()).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 1000),
    ));
    sent.unwrap();
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("advertised"), "{err}");
    assert!(got.is_err());
}

#[test]
fn a_message_of_the_wrong_direction_fails_the_input() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((mut stx, _srx), (btx, brx)) = wire();
    let send = async {
        stx.send(hello()).await?;
        stx.send(crate::stream_wire::credit(5, 0, false)).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 1000),
    ));
    sent.unwrap();
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("sent to a receiver"), "{err}");
    assert!(got.is_err());
}

#[test]
fn an_ordering_violation_fails_the_input() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, small()).await?;
        tx.send(barrier(1)).await?;
        tx.send(barrier(3)).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 1000),
    ));
    sent.unwrap();
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("barrier 3 after barrier 1"), "{err}");
    assert!(got.is_err());
}

#[test]
fn a_gone_receiver_fails_the_sender() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, small()).await?;
        // Far more than the 5 KiB the receiver granted before it went away.
        tx.send(StreamFrame::Data(batch(100_000))).await
    };
    let recv = async move {
        drop(rx);
        Ok::<_, krishiv_common::error::KrishivError>(Vec::<String>::new())
    };
    let (sent, bridged, _) = block_on(join3(send, bridge(input, btx, brx, 0), recv));
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("receiver is gone"), "{err}");
    // The sender sees the closed connection (on a send or a credit wait).
    assert!(sent.is_err());
}

#[test]
fn a_bridge_with_several_remote_inputs_merges_them() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let mut runs = Vec::new();
    for from in 0..2 {
        let input = ch.bridged_input(EDGE, from, 0, schema()).unwrap();
        let ((stx, srx), (btx, brx)) = wire();
        let send = async move {
            let mut tx = RemoteSender::connect(stx, srx, from, small()).await?;
            tx.send(StreamFrame::Data(batch(500))).await?;
            tx.send(barrier(1)).await?;
            tx.send(StreamFrame::End).await
        };
        runs.push(Box::pin(async move {
            let (a, b) = futures::future::join(send, bridge(input, btx, brx, from)).await;
            a.and(b)
        }) as BoxFuture<'_, Result<()>>);
    }
    let (sent, got) = block_on(futures::future::join(
        futures::future::join_all(runs),
        async {
            let mut rows = [0_usize; 2];
            let mut ends = 0;
            while let Some((i, f)) = rx.recv().await? {
                match f {
                    StreamFrame::Data(b) => rows[i as usize] += b.num_rows(),
                    StreamFrame::End => ends += 1,
                    _ => {}
                }
            }
            Ok::<_, krishiv_common::error::KrishivError>((rows, ends))
        },
    ));
    for s in sent {
        s.unwrap();
    }
    assert_eq!(got.unwrap(), ([500, 500], 2));
}

/// What a [`Tap`] saw: every message, and each `Data` body's length,
/// charge and excess.
#[derive(Debug, Default)]
struct Log {
    messages: usize,
    data: Vec<(usize, u64, u64)>,
}

/// A `WireTx` that logs what it sends.
struct Tap(Box<dyn WireTx>, Arc<Mutex<Log>>);

impl WireTx for Tap {
    fn send(&mut self, msg: WireMessage) -> BoxFuture<'_, Result<()>> {
        {
            let mut log = self.1.lock().unwrap();
            log.messages += 1;
            if let Ok(WireEvent::Data { charge, excess, .. }) = decode(FRAME_VERSION, &msg) {
                log.data.push((msg.body.len(), charge, excess));
            }
        }
        self.0.send(msg)
    }
}

/// A `WireRx` that counts the messages read.
struct Counted(Box<dyn WireRx>, Arc<AtomicUsize>);

impl WireRx for Counted {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<WireMessage>>> {
        Box::pin(async move {
            let next = self.0.recv().await?;
            if next.is_some() {
                self.1.fetch_add(1, Ordering::SeqCst);
            }
            Ok(next)
        })
    }
}

fn view_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Utf8View,
        false,
    )]))
}

/// `rows` strings of `len` bytes in one view column (shared data buffers).
fn view_batch(rows: usize, len: usize) -> Batch {
    let col = StringViewArray::from_iter_values((0..rows).map(|i| format!("{i:0>len$}")));
    Batch::new(RecordBatch::try_new(view_schema(), vec![Arc::new(col)]).unwrap())
}

#[test]
fn a_slice_of_a_view_column_sends_and_is_charged_only_its_own_bytes() {
    let config = StreamChannelConfig {
        min_input_bytes: 8 << 10,
        receiver_bytes: 32 << 10,
        max_frame_bytes: 16 << 10,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, view_schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let log = Arc::new(Mutex::new(Log::default()));
    let stx: Box<dyn WireTx> = Box::new(Tap(stx, Arc::clone(&log)));
    // 64 KB of values: each frame used to carry, and be charged, all of it.
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, config).await?;
        tx.send(StreamFrame::Data(view_batch(64, 1000))).await?;
        tx.send(StreamFrame::End).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain_rows(&mut rx, 64, &view_schema()),
    ));
    sent.unwrap();
    bridged.unwrap();
    let (got, rows) = got.unwrap();
    assert_eq!(got.last().map(String::as_str), Some("end"));
    assert_eq!(
        &rows,
        view_batch(64, 1000).data(),
        "the values arrive as sent"
    );
    let log = log.lock().unwrap();
    assert!(log.data.len() >= 4, "{:?}", log.data);
    let total: usize = log.data.iter().map(|d| d.0).sum();
    // The values once, plus the views and the IPC framing of each frame.
    assert!(
        total <= 64_000 + log.data.len() * 2048,
        "{total} {:?}",
        log.data
    );
    for &(body, charge, excess) in &log.data {
        assert_eq!(body as u64, charge + excess, "{:?}", log.data);
        assert_eq!(excess, 0, "{:?}", log.data);
    }
}

#[test]
fn a_body_larger_than_its_charge_fails_the_input() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((mut stx, _srx), (btx, brx)) = wire();
    // Within the credit, but 8 bytes for a body of 100 rows.
    let send = async {
        stx.send(hello()).await?;
        stx.send(encode_data(&batch(100), 8, 0).unwrap()).await?;
        stx.send(encode(&StreamFrame::End).unwrap()).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain(&mut rx, 1000),
    ));
    sent.unwrap();
    let err = bridged.unwrap_err().to_string();
    assert!(err.contains("charged 8 + 0"), "{err}");
    assert!(got.is_err());
}

#[test]
fn max_frame_bytes_bounds_the_encoded_body_with_ample_credit() {
    // Credit far above the frame budget: only `max_frame_bytes` cuts.
    let config = StreamChannelConfig {
        min_input_bytes: 64 << 10,
        receiver_bytes: 1 << 20,
        max_frame_bytes: 2048,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let log = Arc::new(Mutex::new(Log::default()));
    let stx: Box<dyn WireTx> = Box::new(Tap(stx, Arc::clone(&log)));
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, config).await?;
        tx.send(StreamFrame::Data(batch(1000))).await?;
        tx.send(StreamFrame::End).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain_rows(&mut rx, 1000, &schema()),
    ));
    sent.unwrap();
    bridged.unwrap();
    assert_eq!(&got.unwrap().1, batch(1000).data());
    let log = log.lock().unwrap();
    assert!(log.data.len() >= 4, "{:?}", log.data);
    assert!(log.data.iter().all(|d| d.0 <= 2048), "{:?}", log.data);
}

#[test]
fn a_bigint_stream_never_sends_a_row_as_oversized() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let log = Arc::new(Mutex::new(Log::default()));
    let stx: Box<dyn WireTx> = Box::new(Tap(stx, Arc::clone(&log)));
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, small()).await?;
        for _ in 0..10 {
            tx.send(StreamFrame::Data(batch(1000))).await?;
        }
        tx.send(StreamFrame::End).await
    };
    let (sent, bridged, got) = block_on(join3(
        send,
        bridge(input, btx, brx, 0),
        drain_rows(&mut rx, 1000, &schema()),
    ));
    sent.unwrap();
    bridged.unwrap();
    let (_, rows) = got.unwrap();
    let sent = vec![batch(1000); 10];
    assert_eq!(&rows, Batch::concat(&schema(), &sent).unwrap().data());
    let log = log.lock().unwrap();
    assert!(log.data.len() >= 20, "{}", log.data.len());
    // A row smaller than the floor waits for credit, never goes oversized.
    assert!(log.data.iter().all(|d| d.2 == 0), "{:?}", log.data);
}

/// The two ends of one input with counters: messages the bridge sent to the
/// sender, and messages the sender read.
#[expect(clippy::type_complexity, reason = "test helper")]
fn counted_wire() -> (
    (Box<dyn WireTx>, Box<dyn WireRx>),
    (Box<dyn WireTx>, Box<dyn WireRx>),
    Arc<Mutex<Log>>,
    Arc<AtomicUsize>,
) {
    let ((stx, srx), (btx, brx)) = wire();
    let log = Arc::new(Mutex::new(Log::default()));
    let read = Arc::new(AtomicUsize::new(0));
    (
        (stx, Box::new(Counted(srx, Arc::clone(&read)))),
        (Box::new(Tap(btx, Arc::clone(&log))), brx),
        log,
        read,
    )
}

fn unread(log: &Mutex<Log>, read: &AtomicUsize) -> usize {
    log.lock().unwrap().messages - read.load(Ordering::SeqCst)
}

#[test]
fn busy_and_idle_senders_leave_few_credit_messages_unread() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let (busy_end, busy_bridge, busy_log, busy_read) = counted_wire();
    let (idle_end, idle_bridge, idle_log, idle_read) = counted_wire();
    let (done_tx, done_rx) = futures::channel::oneshot::channel::<()>();
    let max_busy = AtomicUsize::new(0);
    // 2,000 one-row frames: each read frees credit.
    let busy = async {
        let mut tx = RemoteSender::connect(busy_end.0, busy_end.1, 0, small()).await?;
        for i in 0..2000 {
            max_busy.fetch_max(unread(&busy_log, &busy_read), Ordering::SeqCst);
            tx.send(StreamFrame::Data(batch(1))).await?;
            if i % 500 == 0 {
                tx.send(barrier(i / 500 + 1)).await?;
                tx.send(epoch_start(i / 500 + 2)).await?;
            }
        }
        drop(done_tx);
        tx.send(StreamFrame::End).await
    };
    let idle_unread = AtomicUsize::new(0);
    let idle = async {
        let mut tx = RemoteSender::connect(idle_end.0, idle_end.1, 1, small()).await?;
        let _ = done_rx.await;
        idle_unread.store(unread(&idle_log, &idle_read), Ordering::SeqCst);
        tx.send(StreamFrame::End).await
    };
    let bridges = futures::future::join(
        bridge(
            ch.bridged_input(EDGE, 0, 0, schema()).unwrap(),
            busy_bridge.0,
            busy_bridge.1,
            0,
        ),
        bridge(
            ch.bridged_input(EDGE, 1, 0, schema()).unwrap(),
            idle_bridge.0,
            idle_bridge.1,
            1,
        ),
    );
    let ((busy, idle), (b0, b1), got) = block_on(join3(
        futures::future::join(busy, idle),
        bridges,
        drain(&mut rx, 1),
    ));
    busy.unwrap();
    idle.unwrap();
    b0.unwrap();
    b1.unwrap();
    got.unwrap();
    // The busy sender takes in its credit on every send.
    let max_busy = max_busy.load(Ordering::SeqCst);
    assert!(max_busy <= 16, "{max_busy} unread");
    // The idle one never reads: merged grants and the cap on unused shared
    // credit (a quarter of the shared part here) bound what waits for it.
    let idle_unread = idle_unread.load(Ordering::SeqCst);
    assert!(idle_unread <= 4, "{idle_unread} unread");
}

fn epoch_start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

/// Pending once, so the other futures of a `join` run between two reads.
fn yield_now() -> impl std::future::Future<Output = ()> {
    let mut yielded = false;
    futures::future::poll_fn(move |cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
}

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]))
}

fn text_row(len: usize) -> Batch {
    let col = arrow_array::StringArray::from(vec!["x".repeat(len)]);
    Batch::new(RecordBatch::try_new(text_schema(), vec![Arc::new(col)]).unwrap())
}

/// Fable's probe of #1263 at ab4cb0f5e: a backlog of small frames, then
/// rows above `min_input_bytes`, read slowly. Each frame the receiver read
/// used to admit one more large row, queued or not, and the reservation
/// grew past 1.5 GiB against a bound of 8 MiB. A large row now goes only to
/// an empty queue: at most one row past the budgets.
#[test]
fn large_rows_behind_a_backlog_keep_the_reservation_bounded() {
    let config = small();
    let ch = LocalStreamChannel::new(config);
    let (root, mem) = memory(256 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let input = ch.bridged_input(EDGE, 0, 0, text_schema()).unwrap();
    let ((stx, srx), (btx, brx)) = wire();
    let log = Arc::new(Mutex::new(Log::default()));
    let stx: Box<dyn WireTx> = Box::new(Tap(stx, Arc::clone(&log)));
    let big = 64 << 10;
    let send = async {
        let mut tx = RemoteSender::connect(stx, srx, 0, config).await?;
        for _ in 0..500 {
            tx.send(StreamFrame::Data(text_row(8))).await?;
        }
        for _ in 0..40 {
            tx.send(StreamFrame::Data(text_row(big))).await?;
        }
        tx.send(StreamFrame::End).await
    };
    let base = root.reserved();
    let peak = AtomicUsize::new(base);
    let read = async {
        let mut rows = 0;
        loop {
            peak.fetch_max(root.reserved(), Ordering::SeqCst);
            match rx.recv().await? {
                Some((_, StreamFrame::Data(b))) => rows += b.num_rows(),
                Some(_) => {}
                None => break,
            }
            for _ in 0..4 {
                yield_now().await;
            }
        }
        Ok::<_, krishiv_common::error::KrishivError>(rows)
    };
    let (sent, bridged, got) = block_on(join3(send, bridge(input, btx, brx, 0), read));
    sent.unwrap();
    bridged.unwrap();
    assert_eq!(got.unwrap(), 540);
    let log = log.lock().unwrap();
    let oversized = log.data.iter().filter(|d| d.2 > 0).count();
    assert_eq!(oversized, 40, "{:?}", &log.data[500..]);
    let peak = peak.load(Ordering::SeqCst);
    let row = log.data.iter().map(|d| d.0).max().unwrap();
    assert!(
        peak <= base + config.receiver_bytes + config.min_input_bytes + row,
        "peak {peak}, base {base}, row {row}"
    );
    drop(rx);
    assert_eq!(root.reserved(), 0);
}
