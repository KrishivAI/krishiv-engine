// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel over a real Flight server on loopback: order,
//! credit, large messages, routing by key and the failure cases.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::Ticket;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::join;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, LocalStreamChannel, StreamChannel, StreamChannelConfig,
    StreamExchangeReader, StreamFrame, StreamReceiver, StreamSender,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId, QueryId, WatermarkView};
use tonic::transport::Channel;

use crate::node_http::{HttpProfile, bind};

use super::{Result, StreamExchangeService, StreamInputKey, StreamInputs, connect};

const EDGE: EdgeId = EdgeId(3);

fn key(from: u32, to: u32) -> StreamInputKey {
    StreamInputKey {
        query: QueryId(0x0123_4567_89ab_cdef_0011_2233_4455_6677),
        generation: 2,
        edge: EDGE,
        from,
        to,
    }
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

fn barrier(e: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind: BarrierKind::Checkpoint,
    })
}

/// Every frame until every input ended: `(input, kind)`, data as its rows.
async fn drain(rx: &mut Box<dyn StreamReceiver>) -> Result<Vec<(u32, String)>> {
    let mut out = Vec::new();
    while let Some((from, f)) = rx.recv().await? {
        out.push((from, kind_of(&f)));
    }
    Ok(out)
}

fn kind_of(f: &StreamFrame) -> String {
    match f {
        StreamFrame::Data(b) => format!("data{}", b.num_rows()),
        StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
        StreamFrame::End => "end".into(),
        other => format!("{other:?}"),
    }
}

/// [`drain`], plus each data frame's encoded body length per input.
async fn drain_sized(
    rx: &mut Box<dyn StreamReceiver>,
) -> Result<(Vec<(u32, String)>, Vec<(u32, usize)>)> {
    let (mut out, mut sizes) = (Vec::new(), Vec::new());
    while let Some((from, f)) = rx.recv().await? {
        if let StreamFrame::Data(b) = &f {
            sizes.push((from, crate::stream_wire::DataBody::new(b).unwrap().len()));
        }
        out.push((from, kind_of(&f)));
    }
    Ok((out, sizes))
}

/// Serves `inputs` on a loopback port; a channel to it.
async fn serve(inputs: &StreamInputs) -> Channel {
    let config = Config::new();
    let profile = HttpProfile::from_config(&config).unwrap();
    let incoming = bind("127.0.0.1:0".parse().unwrap(), &config).await.unwrap();
    let addr = incoming.local_addr().unwrap();
    let svc = StreamExchangeService::new(inputs.clone()).into_server();
    tokio::spawn(
        profile
            .server()
            .add_service(svc)
            .serve_with_incoming(incoming),
    );
    profile
        .endpoint(&addr.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap()
}

fn rows(got: &[(u32, String)], from: u32) -> usize {
    got.iter()
        .filter(|(f, k)| *f == from && k.starts_with("data"))
        .map(|(_, k)| k[4..].parse::<usize>().unwrap())
        .sum()
}

#[test]
fn a_key_round_trips_and_other_bytes_do_not_decode() {
    let k = key(5, 9);
    let bytes = k.encode();
    assert_eq!(StreamInputKey::decode(&bytes), Some(k));
    assert_eq!(StreamInputKey::decode(&bytes[1..]), None);
    let mut v2 = bytes;
    v2[0] = 2;
    assert_eq!(StreamInputKey::decode(&v2), None);
    assert_eq!(StreamInputKey::from_descriptor(None), None);
    let path = arrow_flight::FlightDescriptor::new_path(vec!["x".into()]);
    assert_eq!(StreamInputKey::from_descriptor(Some(&path)), None);
    assert_eq!(
        StreamInputKey::from_descriptor(Some(&k.descriptor())),
        Some(k)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frames_cross_in_order_from_two_hosts_inputs() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..2, mem).unwrap();
    let inputs = StreamInputs::new();
    for from in 0..2 {
        let input = ch.bridged_input(EDGE, from, 0, schema()).unwrap();
        inputs.register(key(from, 0), input).unwrap();
    }
    let other = LocalStreamChannel::new(small());
    let dup = other.bridged_input(EDGE, 0, 0, schema()).unwrap();
    assert!(inputs.register(key(0, 0), dup).is_err());
    assert_eq!(inputs.len(), 2);
    let channel = serve(&inputs).await;
    let send = |from: u32| {
        let channel = channel.clone();
        tokio::spawn(async move {
            let mut tx = connect(channel, key(from, 0), small()).await?;
            tx.send(barrier(1)).await?;
            tx.send(epoch_start(2)).await?;
            tx.send(StreamFrame::Data(batch(1000))).await?;
            tx.send(barrier(2)).await?;
            tx.send(StreamFrame::End).await
        })
    };
    let (a, b) = (send(0), send(1));
    let (got, sizes) = drain_sized(&mut rx).await.unwrap();
    a.await.unwrap().unwrap();
    b.await.unwrap().unwrap();
    assert!(inputs.is_empty());
    for from in 0..2 {
        let mine: Vec<&str> = got
            .iter()
            .filter(|(f, _)| *f == from)
            .map(|(_, k)| k.as_str())
            .collect();
        assert_eq!(mine.first(), Some(&"barrier1"), "{got:?}");
        assert_eq!(&mine[mine.len() - 2..], ["barrier2", "end"], "{got:?}");
        // Sliced by credit: no frame above the frame budget (2048 bytes).
        assert!(mine.len() >= 6, "{mine:?}");
        for (f, size) in &sizes {
            if *f == from {
                assert!(*size <= small().max_frame_bytes, "{sizes:?}");
            }
        }
        assert_eq!(rows(&got, from), 1000);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_above_tonics_default_limit_crosses() {
    // 1M rows of i64 = 8 MiB in one oversized frame (tonic's default cap is 4 MiB).
    let config = StreamChannelConfig {
        min_input_bytes: 16 << 20,
        receiver_bytes: 16 << 20,
        max_frame_bytes: 16 << 20,
    };
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory(256 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let inputs = StreamInputs::new();
    inputs
        .register(key(0, 0), ch.bridged_input(EDGE, 0, 0, schema()).unwrap())
        .unwrap();
    let channel = serve(&inputs).await;
    let send = async {
        let mut tx = connect(channel, key(0, 0), config).await?;
        tx.send(StreamFrame::Data(batch(1 << 20))).await?;
        tx.send(StreamFrame::End).await
    };
    let (sent, got) = join(send, drain(&mut rx)).await;
    sent.unwrap();
    let got = got.unwrap();
    assert_eq!(rows(&got, 0), 1 << 20);
    assert_eq!(got.last().map(|(_, k)| k.as_str()), Some("end"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_for_an_unknown_or_taken_input_fails() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let inputs = StreamInputs::new();
    inputs
        .register(key(0, 0), ch.bridged_input(EDGE, 0, 0, schema()).unwrap())
        .unwrap();
    let channel = serve(&inputs).await;
    // Another generation's call finds no input.
    let mut old = key(0, 0);
    old.generation = 1;
    let err = connect(channel.clone(), old, small())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("no input"), "{err}");
    // The first call takes the input; a second for the same key fails.
    let first = connect(channel.clone(), key(0, 0), small()).await.unwrap();
    let err = connect(channel, key(0, 0), small())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("no input"), "{err}");
    let mut first = first;
    let (sent, got) = join(first.send(StreamFrame::End), drain(&mut rx)).await;
    sent.unwrap();
    assert_eq!(got.unwrap(), [(0, "end".to_owned())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sender_dropped_before_end_fails_the_receiver() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let inputs = StreamInputs::new();
    inputs
        .register(key(0, 0), ch.bridged_input(EDGE, 0, 0, schema()).unwrap())
        .unwrap();
    let channel = serve(&inputs).await;
    let send = async {
        let mut tx = connect(channel, key(0, 0), small()).await?;
        tx.send(StreamFrame::Data(batch(10))).await
        // `tx` dropped: the call's request stream ends without End.
    };
    let (sent, got) = join(send, drain(&mut rx)).await;
    sent.unwrap();
    let err = got.unwrap_err().to_string();
    assert!(err.contains("without End"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gone_receiver_fails_the_sender() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let inputs = StreamInputs::new();
    inputs
        .register(key(0, 0), ch.bridged_input(EDGE, 0, 0, schema()).unwrap())
        .unwrap();
    let channel = serve(&inputs).await;
    let mut tx = connect(channel, key(0, 0), small()).await.unwrap();
    drop(rx);
    let mut failed = false;
    for _ in 0..100 {
        if tx.send(StreamFrame::Data(batch(100))).await.is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed, "the sender never saw the receiver go");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_inputs_fail_their_receiver_and_later_calls() {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory(64 << 20);
    let mut rx = ch.receiver(EDGE, 0, 0..1, mem).unwrap();
    let inputs = StreamInputs::new();
    inputs
        .register(key(0, 0), ch.bridged_input(EDGE, 0, 0, schema()).unwrap())
        .unwrap();
    let mut next = key(0, 1);
    next.generation = 3;
    let ch2 = LocalStreamChannel::new(small());
    inputs
        .register(next, ch2.bridged_input(EDGE, 0, 1, schema()).unwrap())
        .unwrap();
    assert_eq!(inputs.drop_until(QueryId(7), 9), 0);
    assert_eq!(inputs.drop_until(key(0, 0).query, 2), 1);
    assert_eq!(inputs.len(), 1);
    let err = drain(&mut rx).await.unwrap_err().to_string();
    assert!(err.contains("without End"), "{err}");
    let channel = serve(&inputs).await;
    let err = connect(channel, key(0, 0), small())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("no input"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_methods_are_unimplemented() {
    let channel = serve(&StreamInputs::new()).await;
    let mut client = FlightServiceClient::new(channel);
    let status = client
        .do_get(Ticket::new(Vec::<u8>::new()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    let status = client
        .list_actions(arrow_flight::Empty {})
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
}

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]))
}

/// `rows` strings of 100 bytes.
fn text(rows: usize) -> Batch {
    let col = StringArray::from_iter_values((0..rows).map(|i| format!("{i:0>100}")));
    Batch::new(RecordBatch::try_new(text_schema(), vec![Arc::new(col)]).unwrap())
}

fn epoch_start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

/// Review finding 3: input 0 is blocked by its barrier while its sender
/// fills the shared connection with the next epoch's rows; input 1's
/// barrier must still get through. The hang was intermittent (6 of 50).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_inputs_on_one_connection_align_with_a_late_input() {
    for round in 0..10_u32 {
        let ch = LocalStreamChannel::new(StreamChannelConfig::default());
        let (_root, mem) = memory(1 << 30);
        let mut reader = StreamExchangeReader::open(&ch, EDGE, 0, 0..2, mem).unwrap();
        let inputs = StreamInputs::new();
        for from in 0..2 {
            let input = ch.bridged_input(EDGE, from, 0, text_schema()).unwrap();
            inputs.register(key(from, 0), input).unwrap();
        }
        // One channel: both calls share its HTTP/2 connection.
        let channel = serve(&inputs).await;
        let early = {
            let channel = channel.clone();
            tokio::spawn(async move {
                let mut tx = connect(channel, key(0, 0), StreamChannelConfig::default()).await?;
                tx.send(epoch_start(1)).await?;
                tx.send(StreamFrame::Data(text(1000))).await?;
                tx.send(barrier(1)).await?;
                tx.send(epoch_start(2)).await?;
                for _ in 0..30 {
                    tx.send(StreamFrame::Data(text(1000))).await?;
                }
                tx.send(barrier(2)).await?;
                tx.send(StreamFrame::End).await
            })
        };
        let late = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let mut tx = connect(channel, key(1, 0), StreamChannelConfig::default()).await?;
            tx.send(epoch_start(1)).await?;
            tx.send(StreamFrame::Data(text(1000))).await?;
            tx.send(barrier(1)).await?;
            tx.send(epoch_start(2)).await?;
            tx.send(barrier(2)).await?;
            tx.send(StreamFrame::End).await
        });
        let read = async {
            let mut rows = 0;
            let mut barriers = Vec::new();
            while let Some(f) = reader.recv().await? {
                match f {
                    StreamFrame::Data(b) => rows += b.num_rows(),
                    StreamFrame::Barrier(b) => barriers.push(b.epoch.0),
                    _ => {}
                }
            }
            Ok::<_, KrishivError>((rows, barriers))
        };
        let (rows, barriers) = tokio::time::timeout(std::time::Duration::from_secs(20), read)
            .await
            .unwrap_or_else(|_| panic!("round {round}: alignment hung"))
            .unwrap();
        early.await.unwrap().unwrap();
        late.await.unwrap().unwrap();
        assert_eq!(rows, 32_000, "round {round}");
        assert_eq!(barriers, [1, 2], "round {round}");
    }
}
