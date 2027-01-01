// SPDX-License-Identifier: Apache-2.0
//! Late rows: counted once in the ack, and staged for the side table in the same epoch.

use super::*;
use crate::late_rows::{LateRows, LateRowsWriter};
use crate::operator::PrefetchStep;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use krishiv_types::stream::SinkId;

/// Drops every value below `limit` as late. Its first `process` needs memory; at a watermark it
/// emits `emits`, one row at a time.
struct Dropper {
    operator: u32,
    limit: i64,
    emits: Vec<i64>,
}

#[derive(Default)]
struct DropperState {
    asked_memory: bool,
    /// Late values of the last batch taken.
    late: Vec<i64>,
    /// Whether the last `process` asked for memory instead of taking its input.
    refused: bool,
    emitted: usize,
}

fn column(values: Vec<i64>) -> Batch {
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values))]).unwrap())
}

impl StreamStateOp for Dropper {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state<'a>(&'a self, _ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async { Ok(Box::new(DropperState::default()) as LocalState) })
    }
    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }
    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let s = local.downcast_mut::<DropperState>().unwrap();
        s.refused = !s.asked_memory;
        if s.refused {
            s.asked_memory = true;
            return Ok(OperatorOutput::NeedMemory { bytes: 64 });
        }
        let (late, kept): (Vec<i64>, Vec<i64>) =
            values(batch).into_iter().partition(|v| *v < self.limit);
        s.late = late;
        Ok(OperatorOutput::NeedMoreInput(Some(column(kept))))
    }
    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let s = local.downcast_mut::<DropperState>().unwrap();
            if let (EmitTrigger::Watermark(_), Some(v)) = (trigger, self.emits.get(s.emitted)) {
                s.emitted += 1;
                return Ok(EmitStep::Batch(one(*v)));
            }
            Ok(EmitStep::Done(None))
        })
    }
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        let s = local.downcast_mut::<DropperState>().unwrap();
        assert!(!s.refused, "asked after a process that took nothing");
        let late = std::mem::take(&mut s.late);
        if late.is_empty() {
            return Vec::new();
        }
        vec![LateRows {
            operator: self.operator,
            rows: late.len() as u64,
            batch: Some(column(late)),
            watermark_us: self.limit,
        }]
    }
}

pub(super) fn dropper(operator: u32, limit: i64, emits: &[i64]) -> Stage {
    Stage::Stateful(Arc::new(Dropper {
        operator,
        limit,
        emits: emits.to_vec(),
    }))
}

fn side(tables: &Arc<MemoryTables>) -> LateRowsWriter {
    let id = SinkId::parse("late").unwrap();
    let sink = MemorySink::open(tables, "t__late", id, OutputMode::Append, None).unwrap();
    LateRowsWriter::new(sink.task_writer())
}

/// `(epoch, operator, value)` of every side-table row.
fn side_rows(tables: &MemoryTables) -> Vec<(i64, i64, i64)> {
    let mut rows = Vec::new();
    for data in tables.rows("t__late") {
        let ints = |name: &str| {
            let c = data.column_by_name(name).unwrap();
            c.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        let (epochs, operators, vs) = (ints("_epoch"), ints("_operator"), ints("v"));
        for i in 0..vs.len() {
            rows.push((epochs[i], operators[i], vs[i]));
        }
    }
    rows
}

#[tokio::test]
async fn late_rows_are_counted_once_per_epoch_also_after_a_request_for_memory() {
    let mut s = step(vec![dropper(3, 2, &[])], WatermarkFrom::Record);
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let out = feed(&mut s, StreamFrame::Data(batch(5))).await.unwrap();
    assert_eq!(describe(&out), ["data[2, 3, 4]"]);
    feed(&mut s, StreamFrame::Data(batch(1))).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::Checkpoint))
        .await
        .unwrap();
    let ack = s.take_ack().unwrap();
    assert_eq!(ack.late_rows, [(3, 3)]);
    assert!(ack.prepared.is_empty(), "no side table, no transaction");

    feed(&mut s, start(2, 0, 0)).await.unwrap();
    feed(&mut s, barrier(2, BarrierKind::Checkpoint))
        .await
        .unwrap();
    assert!(
        s.take_ack().unwrap().late_rows.is_empty(),
        "the count restarts"
    );
}

#[tokio::test]
async fn the_side_table_holds_the_counted_rows_and_commits_at_checkpoints_only() {
    let tables = MemoryTables::new();
    let mut s =
        step(vec![dropper(3, 2, &[])], WatermarkFrom::Record).with_side_output(side(&tables));
    let mut counted = 0;
    for (epoch, rows, kind, prepared) in [
        (1, 5, BarrierKind::EpochOnly, 0),
        (2, 1, BarrierKind::Checkpoint, 1),
        // An epoch without late rows still has a transaction, as the main sink does.
        (3, 0, BarrierKind::Checkpoint, 1),
    ] {
        feed(&mut s, start(epoch, 0, 0)).await.unwrap();
        feed(&mut s, StreamFrame::Data(batch(rows))).await.unwrap();
        feed(&mut s, barrier(epoch, kind)).await.unwrap();
        let ack = s.take_ack().unwrap();
        assert_eq!(ack.prepared.len(), prepared, "epoch {epoch}");
        assert!(ack.prepared.iter().all(|t| t.epoch == EpochId(epoch)));
        counted += ack.late_rows.iter().map(|(_, n)| *n).sum::<u64>();
    }
    let rows = side_rows(&tables);
    assert_eq!(rows, [(1, 3, 0), (1, 3, 1), (2, 3, 0)]);
    assert_eq!(counted, rows.len() as u64);
}

#[tokio::test]
async fn rows_a_later_stage_drops_during_the_barrier_belong_to_that_epoch() {
    let tables = MemoryTables::new();
    // The first stage emits 1 and 50 when the epoch's watermark is applied, at the barrier.
    let stages = vec![dropper(3, 0, &[1, 50]), dropper(4, 10, &[])];
    let mut s = step(stages, WatermarkFrom::Record).with_side_output(side(&tables));
    feed(&mut s, start(6, 0, 0)).await.unwrap();
    feed(&mut s, barrier(6, BarrierKind::Checkpoint))
        .await
        .unwrap();
    let ack = s.take_ack().unwrap();
    assert_eq!(ack.late_rows, [(4, 1)]);
    assert_eq!(ack.prepared.len(), 1);
    assert_eq!(side_rows(&tables), [(6, 4, 1)]);
}
