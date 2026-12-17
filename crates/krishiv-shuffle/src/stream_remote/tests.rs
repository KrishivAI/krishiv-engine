// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel over an in-memory connection: ordering, credit,
//! oversized rows and the failure cases of the module docs.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::StreamExt as _;
use futures::channel::mpsc;
use futures::executor::block_on;
use futures::future::{BoxFuture, join3};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, InputState, LocalStreamChannel, StreamChannel, StreamChannelConfig,
    StreamFrame, StreamReceiver, StreamSender, WatermarkFrame,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochId};

use super::{RemoteSender, Result, WireRx, WireTx, bridge};
use crate::stream_wire::{WireMessage, encode, encode_data, hello};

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
        stx.send(crate::stream_wire::credit(5)).await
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
