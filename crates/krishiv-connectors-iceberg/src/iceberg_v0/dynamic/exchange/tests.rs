// SPDX-License-Identifier: Apache-2.0
//! Tests of the exchange by table, over the engine's local stream channel.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field};
use krishiv_exec::exchange::stream::{
    LocalStreamChannel, StreamChannelConfig, StreamExchangeReader, StreamExchangeWriter,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Weights;
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};

use super::super::route::Target;
use super::super::spread::Volume;
use super::*;

const EDGE: EdgeId = EdgeId(5);

fn router() -> Arc<Router> {
    Arc::new(Router::new(vec!["lake".into()], 4, None))
}

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("t", DataType::Utf8, true),
    ])
}

fn rows(from: i64, names: &[&str]) -> Batch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values((from..).take(names.len())));
    let names: ArrayRef = Arc::new(StringArray::from(names.to_vec()));
    Batch::new(RecordBatch::try_new(Arc::new(schema()), vec![ids, names]).unwrap())
}

fn epoch(number: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(number),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

/// `large` spread over `salts` salts.
fn spread(salts: u64, tasks: u32) -> Spread {
    let table: Target = router().resolve(Some("large")).unwrap();
    let volume = Volume {
        bytes: salts,
        target: 1,
    };
    Spread::after([(table, volume)], tasks)
}

/// An output that keeps what it is given.
#[derive(Debug, Default)]
struct Kept(Vec<StreamFrame>);

impl FrameOutput for Kept {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.0.push(frame);
        Box::pin(std::future::ready(Ok(())))
    }
}

fn salts(frame: &StreamFrame) -> Vec<i32> {
    let StreamFrame::Data(batch) = frame else {
        panic!("{frame:?}")
    };
    let last = batch.data().columns().last().unwrap();
    last.as_primitive::<Int32Type>().values().to_vec()
}

#[test]
fn the_keys_are_the_table_name_and_the_salt() {
    let plan = plan(EDGE, PhysNode::OneRow, &schema(), 1).unwrap();
    assert_eq!(plan.keys, [1, 2]);
    assert_eq!(plan.schema.fields().len(), 3);
    for &key in &plan.keys {
        let key = plan.schema.field(key).data_type();
        assert!(plan.scheme().routes(key), "{key}");
    }
}

#[test]
fn a_name_column_outside_the_input_is_refused() {
    // Column 2 would be the salt itself.
    assert!(plan(EDGE, PhysNode::OneRow, &schema(), 2).is_err());
}

#[tokio::test]
async fn a_new_spread_counts_from_the_next_epoch() {
    let spreads = Spreads::default();
    let mut output = Salted::new(Kept::default(), router(), spreads.clone(), 0, 1);
    output.send(epoch(1)).await.unwrap();
    spreads.put(spread(3, 8));
    let large = StreamFrame::Data(rows(0, &["large", "large"]));
    output.send(large.clone()).await.unwrap();
    output.send(epoch(2)).await.unwrap();
    output.send(large.clone()).await.unwrap();
    // The same spread again does not start the turns over.
    spreads.put(spread(3, 8));
    output.send(epoch(3)).await.unwrap();
    output.send(large).await.unwrap();
    output.send(StreamFrame::End).await.unwrap();
    let sent = output.output.0;
    assert_eq!(sent.len(), 7);
    assert_eq!(salts(&sent[1]), [0, 0]);
    assert_eq!(salts(&sent[3]), [0, 1]);
    assert_eq!(salts(&sent[5]), [2, 0]);
    assert!(matches!(&sent[4], StreamFrame::EpochStart(c) if c.epoch == EpochId(3)));
    assert!(matches!(sent[6], StreamFrame::End));
}

#[tokio::test]
async fn weights_and_split_stay_with_the_rows() {
    let mut output = Salted::new(Kept::default(), router(), Spreads::default(), 0, 1);
    let (data, _) = rows(0, &["a", "b"]).into_parts();
    let batch = Batch::with_weights(data, Weights::Const(-1))
        .unwrap()
        .with_split(Some(4));
    output.send(StreamFrame::Data(batch)).await.unwrap();
    let StreamFrame::Data(sent) = &output.output.0[0] else {
        panic!("no rows")
    };
    assert!(matches!(sent.weights(), Weights::Const(-1)));
    assert_eq!(sent.split(), Some(4));
}

/// Sends `batches` over a real exchange into `tasks` tasks; the row ids per task and table.
async fn exchanged(
    batches: Vec<Batch>,
    spreads: Spreads,
    tasks: u32,
) -> BTreeMap<String, BTreeMap<u32, Vec<i64>>> {
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    });
    let channel = LocalStreamChannel::new(StreamChannelConfig {
        min_input_bytes: 1 << 20,
        receiver_bytes: 1 << 20,
        max_frame_bytes: 1 << 20,
    });
    let mut readers: Vec<_> = (0..tasks)
        .map(|task| {
            let pool = root.child("task", None);
            let id = pool.register("recv", None);
            let held = Reservation::new(pool, id);
            StreamExchangeReader::open(&channel, EDGE, task, 0..1, held).unwrap()
        })
        .collect();
    let plan = plan(EDGE, PhysNode::OneRow, &schema(), 1).unwrap();
    let writer = StreamExchangeWriter::open(&channel, &plan, 0, tasks).unwrap();
    let mut output = Salted::new(writer, router(), spreads, 0, 1);
    output.send(epoch(1)).await.unwrap();
    for batch in batches {
        output.send(StreamFrame::Data(batch)).await.unwrap();
    }
    output.send(StreamFrame::End).await.unwrap();
    drop(output);
    let mut got: BTreeMap<String, BTreeMap<u32, Vec<i64>>> = BTreeMap::new();
    for (task, reader) in (0..).zip(&mut readers) {
        while let Some(frame) = reader.recv().await.unwrap() {
            let StreamFrame::Data(batch) = frame else {
                continue;
            };
            let ids = batch.data().column(0).as_primitive::<Int64Type>();
            let names = batch.data().column(1).as_string::<i32>();
            for (id, name) in ids.values().iter().zip(names) {
                let tasks = got.entry(name.unwrap().to_owned()).or_default();
                tasks.entry(task).or_default().push(*id);
            }
        }
    }
    got
}

#[tokio::test]
async fn each_table_meets_in_one_task_and_a_large_one_in_several() {
    let small: Vec<String> = (0..40).map(|at| format!("t{at}")).collect();
    let mut names: Vec<&str> = small.iter().map(String::as_str).collect();
    names.extend(["large"; 24]);
    let size = i64::try_from(names.len()).unwrap();
    let batches = || vec![rows(0, &names), rows(size, &names)];

    let got = exchanged(batches(), Spreads::default(), 4).await;
    assert_eq!(got.len(), 41);
    assert!(got.values().all(|tasks| tasks.len() == 1), "{got:?}");
    let used: BTreeSet<u32> = got.values().flat_map(BTreeMap::keys).copied().collect();
    assert_eq!(used.len(), 4, "the tables are dealt over all tasks");

    let spreads = Spreads::default();
    spreads.put(spread(8, 8));
    let got = exchanged(batches(), spreads, 4).await;
    assert!(got["large"].len() > 1, "{got:?}");
    let small = got.iter().filter(|(name, _)| *name != "large");
    assert!(small.clone().all(|(_, tasks)| tasks.len() == 1), "{got:?}");
    // Every row arrives once.
    let mut ids: Vec<i64> = got
        .values()
        .flat_map(BTreeMap::values)
        .flatten()
        .copied()
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..2 * size).collect::<Vec<_>>());
}
