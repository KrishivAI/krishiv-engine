// SPDX-License-Identifier: Apache-2.0
//! Tests of [`TaskAligner`] (S2 R4 across edges; design `0.4-S2-epoch-coordinator` §6 T1).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, LocalStreamChannel, StreamChannel, StreamChannelConfig,
    StreamExchangeReader, StreamSender,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId, WatermarkView};

use super::*;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

/// One row holding `v`.
fn row(v: i64) -> StreamFrame {
    let col = Int64Array::from(vec![v]);
    StreamFrame::Data(Batch::new(
        RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap(),
    ))
}

fn start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

fn barrier(e: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind: BarrierKind::EpochOnly,
    })
}

fn reservation(root: &Arc<dyn MemoryPool>, name: &str) -> Reservation {
    let q = root.child(name, None);
    let id = q.register("recv", None);
    Reservation::new(q, id)
}

/// A short name of a frame: `e<edge>:<value>` for a row, else the frame kind and epoch.
fn name(edge: usize, frame: &StreamFrame) -> String {
    match frame {
        StreamFrame::Data(b) => {
            let col = b.data().column(0);
            let v = col.as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            format!("e{edge}:{v}")
        }
        StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
        StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
        StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
        StreamFrame::End => "end".to_owned(),
    }
}

/// Edge readers and their senders.
type Edges = (Vec<Box<dyn FrameInput>>, Vec<Box<dyn StreamSender>>);

/// `edges` exchange readers, one sender each, on their own edges of one channel.
fn edges(channel: &LocalStreamChannel, root: &Arc<dyn MemoryPool>, edges: u32) -> Edges {
    let mut readers: Vec<Box<dyn FrameInput>> = Vec::new();
    let mut senders = Vec::new();
    for e in 0..edges {
        let edge = EdgeId(e);
        let r = StreamExchangeReader::open(channel, edge, 0, 0..1, reservation(root, "r")).unwrap();
        readers.push(Box::new(r));
        senders.push(channel.sender(edge, 0, 0, schema()).unwrap());
    }
    (readers, senders)
}

async fn within<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .unwrap()
}

/// T1 across edges: edge 0 sends `Barrier(0)` and then its next epoch's rows at once, edge 1
/// sends many rows before its `Barrier(0)`. Edge 0's rows after its barrier come only after the
/// one `Barrier(0)`, which comes after every row of edge 1's epoch 0; `EpochStart(1)` passes once.
#[tokio::test]
async fn t1_two_edges_align_once_and_hold_the_early_edge() {
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    });
    let channel = LocalStreamChannel::new(StreamChannelConfig::default());
    let (readers, mut tx) = edges(&channel, &root, 2);
    let mut task = TaskAligner::new(readers).unwrap();
    for f in [start(0), barrier(0), start(1), row(100), row(101)] {
        tx[0].send(f).await.unwrap();
    }
    tx[1].send(start(0)).await.unwrap();
    for v in 0..20 {
        tx[1].send(row(v)).await.unwrap();
    }
    tx[1].send(barrier(0)).await.unwrap();
    tx[1].send(start(1)).await.unwrap();
    tx[1].send(row(200)).await.unwrap();
    for t in &mut tx {
        t.send(barrier(1)).await.unwrap();
        t.send(StreamFrame::End).await.unwrap();
    }
    let mut got = Vec::new();
    while let Some((edge, frame)) = within(task.next()).await.unwrap() {
        got.push(name(edge, &frame));
    }
    let at = |n: &str| got.iter().position(|g| g == n).unwrap();
    let count = |n: &str| got.iter().filter(|g| *g == n).count();
    assert_eq!(got[0], "start0", "{got:?}");
    assert_eq!(
        (
            count("barrier0"),
            count("start1"),
            count("barrier1"),
            count("end")
        ),
        (1, 1, 1, 1),
        "{got:?}"
    );
    for v in 0..20 {
        assert!(at(&format!("e1:{v}")) < at("barrier0"), "{got:?}");
    }
    assert!(at("barrier0") < at("start1"), "{got:?}");
    for r in ["e0:100", "e0:101", "e1:200"] {
        assert!(at("start1") < at(r) && at(r) < at("barrier1"), "{got:?}");
    }
    // Each epoch has exactly the rows sent in it: none lost, repeated or in the other epoch.
    let rows = |frames: &[String]| {
        let mut rows: Vec<String> = frames
            .iter()
            .filter(|f| f.starts_with('e') && f.contains(':'))
            .cloned()
            .collect();
        rows.sort();
        rows
    };
    let mut epoch0: Vec<String> = (0..20).map(|v| format!("e1:{v}")).collect();
    epoch0.sort();
    assert_eq!(rows(&got[..at("barrier0")]), epoch0);
    assert_eq!(rows(&got[at("barrier0")..]), ["e0:100", "e0:101", "e1:200"]);
    assert_eq!(got.last().map(String::as_str), Some("end"));
    assert!(within(task.next()).await.unwrap().is_none());
}

/// A scripted edge: its frames, then `None`.
struct Script(VecDeque<StreamFrame>);

impl FrameInput for Script {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        let f = self.0.pop_front().map(|f| (0, f));
        Box::pin(async move { Ok(f) })
    }
}

fn script(frames: impl IntoIterator<Item = StreamFrame>) -> Box<dyn FrameInput> {
    Box::new(Script(frames.into_iter().collect()))
}

/// An edge that ended counts as aligned; an edge that finishes without `End`, a protocol
/// violation across edges and no edge at all are `INTERNAL_ERROR`.
#[tokio::test]
async fn ended_edges_align_and_broken_edges_fail() {
    let mut task = TaskAligner::new(vec![
        script([start(0), StreamFrame::End]),
        script([start(0), row(1), barrier(0), StreamFrame::End]),
    ])
    .unwrap();
    let mut got = Vec::new();
    while let Some((edge, frame)) = task.next().await.unwrap() {
        got.push(name(edge, &frame));
    }
    assert_eq!(got, ["start0", "e1:1", "barrier0", "end"]);

    let mut task = TaskAligner::new(vec![script([start(0)]), script([start(0)])]).unwrap();
    let e = loop {
        match task.next().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("no error"),
            Err(e) => break e,
        }
    };
    assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
    assert!(e.to_string().contains("finished before its End"), "{e}");

    let mut task = TaskAligner::new(vec![
        script([start(0), barrier(0)]),
        script([start(0), barrier(1)]),
    ])
    .unwrap();
    let e = loop {
        match task.next().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("no error"),
            Err(e) => break e,
        }
    };
    assert!(
        e.to_string()
            .contains("barrier 1 of input 1 outside its epoch"),
        "{e}"
    );

    let e = TaskAligner::new(Vec::new()).unwrap_err();
    assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
    assert!(format!("{task:?}").contains("edges: 2"));
    assert_eq!(task.into_edges().len(), 2);
}
