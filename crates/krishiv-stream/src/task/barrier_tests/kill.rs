// SPDX-License-Identifier: Apache-2.0
//! A task killed between two checkpoints: the next generation reads the same epochs again, and the
//! late, future and dead-letter tables hold every row exactly once.

use std::collections::BTreeMap;

use arrow_array::{Array, BinaryViewArray};
use krishiv_types::bad_record::BadRecords;
use krishiv_types::stream::SinkId;

use super::bad::read_bad;
use super::future::{ID, S, YEAR_2099, guard, timed};
use super::late::dropper;
use super::*;
use crate::ack::BarrierAck;
use crate::bad_records::BadRecordsWriter;
use crate::future_rows::{FutureRowsAction, FutureRowsWriter};
use crate::late_rows::LateRowsWriter;
use crate::sink::{PreparedTxn, StreamSinkWriter, TxnPayload};

/// A transaction: its sink, generation and epoch.
type Txn = (String, u32, u64);

/// Tables whose rows become visible at a commit, as a lake table's do.
#[derive(Default)]
struct Store {
    staged: Mutex<BTreeMap<Txn, Vec<RecordBatch>>>,
    tables: Mutex<BTreeMap<String, Vec<RecordBatch>>>,
}

impl Store {
    fn writer(self: &Arc<Self>, sink: &str, generation: u32) -> Box<dyn StreamSinkWriter> {
        Box::new(TxnWriter {
            store: Arc::clone(self),
            sink: sink.to_owned(),
            generation,
            rows: Vec::new(),
        })
    }

    /// Commits what an ack names, and nothing else.
    fn commit(&self, ack: &BarrierAck) {
        for t in &ack.prepared {
            let sink = t.sink_id.to_string();
            let key = (sink.clone(), t.generation, t.epoch.0);
            let rows = self.staged.lock().unwrap().remove(&key).unwrap();
            let mut tables = self.tables.lock().unwrap();
            tables.entry(sink).or_default().extend(rows);
        }
    }

    /// The table's rows as `(epoch, value)`, the value read from column `name`.
    fn rows(&self, sink: &str, name: &str) -> Vec<(i64, String)> {
        let mut rows = Vec::new();
        for data in self.tables.lock().unwrap().get(sink).into_iter().flatten() {
            let epochs = data.column_by_name("_epoch").unwrap();
            let epochs = epochs.as_any().downcast_ref::<Int64Array>().unwrap();
            let column = data.column_by_name(name).unwrap().as_any();
            for i in 0..data.num_rows() {
                let text = if let Some(v) = column.downcast_ref::<Int64Array>() {
                    v.value(i).to_string()
                } else {
                    let raw = column.downcast_ref::<BinaryViewArray>().unwrap();
                    String::from_utf8(raw.value(i).to_vec()).unwrap()
                };
                rows.push((epochs.value(i), text));
            }
        }
        rows
    }
}

struct TxnWriter {
    store: Arc<Store>,
    sink: String,
    generation: u32,
    rows: Vec<RecordBatch>,
}

impl StreamSinkWriter for TxnWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.rows.push(batch.data().clone());
        Box::pin(async { Ok(()) })
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        let key = (self.sink.clone(), self.generation, epoch.0);
        let rows = std::mem::take(&mut self.rows);
        self.store.staged.lock().unwrap().insert(key, rows);
        let txn = PreparedTxn {
            sink_id: SinkId::parse(&self.sink).unwrap(),
            epoch,
            generation: self.generation,
            format_version: 0,
            has_file_actions: true,
            payload: TxnPayload::Inline(Arc::from([])),
        };
        Box::pin(async move { Ok(txn) })
    }
}

/// One generation of the task: a stateful stage that drops values below 2 as late, behind the
/// future-row guard, over a decoder that keeps its bad records.
struct Attempt {
    step: BarrierStep,
    bad: Arc<BadRecords>,
}

impl Attempt {
    fn start(store: &Arc<Store>, generation: u32) -> Self {
        let bad = Arc::new(BadRecords::default());
        let future = FutureRowsWriter::new(store.writer("future", generation));
        let step = step(vec![dropper(3, 2, &[])], WatermarkFrom::Record)
            .with_side_output(LateRowsWriter::new(store.writer("late", generation)))
            .with_bad_records(
                Arc::clone(&bad),
                Some(BadRecordsWriter::new(store.writer("bad", generation))),
            )
            .with_event_time(0, guard(FutureRowsAction::SideOutput), Some(future))
            .unwrap();
        Self { step, bad }
    }

    /// Reads the epoch's records: a good one, a late one, a future one and a bad one.
    async fn read(&mut self, epoch: u64) {
        feed(&mut self.step, start(epoch, 100 * S, 0))
            .await
            .unwrap();
        read_bad(&self.bad, &format!("bad{epoch}"));
        let v = i64::try_from(epoch).unwrap();
        let rows = [(10 + v, 100 * S), (0, 100 * S), (20 + v, YEAR_2099)];
        let out = feed(&mut self.step, timed(&rows)).await.unwrap();
        assert_eq!(describe(&out), [format!("data[{}]", 10 + v)]);
    }

    async fn end(&mut self, epoch: u64, kind: BarrierKind) -> BarrierAck {
        feed(&mut self.step, barrier(epoch, kind)).await.unwrap();
        let ack = self.step.take_ack().unwrap();
        assert_eq!(ack.late_rows, [(3, 1)], "epoch {epoch}");
        assert_eq!(ack.future_rows, [(ID, 1)], "epoch {epoch}");
        assert_eq!(ack.bad_records, 1, "epoch {epoch}");
        // The future row moves no watermark, in the first run or in the replay.
        assert_eq!(ack.event_time[0].1.max_us, 100 * S, "epoch {epoch}");
        ack
    }
}

#[tokio::test]
async fn a_killed_task_leaves_every_side_row_exactly_once() {
    // Killed while epoch 3 is open, and after its transactions were staged but not committed.
    for staged in [false, true] {
        let store = Arc::new(Store::default());
        let mut first = Attempt::start(&store, 0);
        first.read(1).await;
        store.commit(&first.end(1, BarrierKind::Checkpoint).await);
        // Acked, but only the next checkpoint would have made its rows durable.
        first.read(2).await;
        let ack = first.end(2, BarrierKind::EpochOnly).await;
        assert!(ack.prepared.is_empty());
        first.read(3).await;
        if staged {
            let lost = first.end(3, BarrierKind::Checkpoint).await;
            assert_eq!(lost.prepared.len(), 3);
        }
        drop(first);
        assert_eq!(store.rows("bad", "_record"), [(1, "bad1".to_owned())]);

        // The next generation starts after the last checkpoint, epoch 1.
        let mut second = Attempt::start(&store, 1);
        second.read(2).await;
        second.end(2, BarrierKind::EpochOnly).await;
        second.read(3).await;
        let ack = second.end(3, BarrierKind::Checkpoint).await;
        assert_eq!(ack.prepared.len(), 3);
        store.commit(&ack);

        let each = |text: fn(i64) -> String| [1, 2, 3].map(|e| (e, text(e)));
        let bad = store.rows("bad", "_record");
        assert_eq!(bad, each(|e| format!("bad{e}")), "staged: {staged}");
        let late = store.rows("late", "v");
        assert_eq!(late, each(|_| "0".to_owned()), "staged: {staged}");
        let future = store.rows("future", "v");
        assert_eq!(future, each(|e| (20 + e).to_string()), "staged: {staged}");
    }
}
