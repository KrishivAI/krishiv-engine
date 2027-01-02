// SPDX-License-Identifier: Apache-2.0
//! Future rows: judged once per batch against the epoch's timestamp, counted in the ack, and
//! staged for the side table in the same epoch.

use std::time::Duration;

use arrow_array::TimestampMicrosecondArray;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use krishiv_types::stream::{SinkId, WatermarkId};

use super::late::dropper;
use super::*;
use crate::future_rows::{EventTimeGuard, FutureRowsAction, FutureRowsPolicy, FutureRowsWriter};
use crate::late::EventTimeColumn;
use crate::operator::PrefetchStep;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};

pub(super) const S: i64 = 1_000_000;
pub(super) const ID: WatermarkId = WatermarkId(0);
/// 2099-01-01T00:00:00Z.
pub(super) const YEAR_2099: i64 = 4_070_908_800 * S;

/// `(v, event time)` rows.
fn timed_schema() -> arrow_schema::SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]))
}

pub(super) fn timed(rows: &[(i64, i64)]) -> StreamFrame {
    let v: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let ts: Vec<i64> = rows.iter().map(|r| r.1).collect();
    StreamFrame::Data(Batch::new(
        RecordBatch::try_new(
            timed_schema(),
            vec![
                Arc::new(Int64Array::from(v)),
                Arc::new(TimestampMicrosecondArray::from(ts)),
            ],
        )
        .unwrap(),
    ))
}

pub(super) fn guard(action: FutureRowsAction) -> EventTimeGuard {
    EventTimeGuard {
        watermark: ID,
        column: EventTimeColumn::Timestamp(1),
        policy: Some(FutureRowsPolicy {
            max_ahead: Duration::from_secs(60),
            action,
        }),
    }
}

fn side(tables: &Arc<MemoryTables>) -> FutureRowsWriter {
    let id = SinkId::parse("future").unwrap();
    let sink = MemorySink::open(tables, "t__future", id, OutputMode::Append, None).unwrap();
    FutureRowsWriter::new(sink.task_writer())
}

/// One stateful stage that keeps every row (and asks for memory once), its input judged.
fn judged(action: FutureRowsAction, side: Option<FutureRowsWriter>) -> BarrierStep {
    step(vec![dropper(3, i64::MIN, &[])], WatermarkFrom::Record)
        .with_event_time(0, guard(action), side)
        .unwrap()
}

/// `(epoch, watermark, limit, value)` of every side-table row.
fn side_rows(tables: &MemoryTables) -> Vec<(i64, i64, i64, i64)> {
    let mut rows = Vec::new();
    for data in tables.rows("t__future") {
        let ints = |name: &str| {
            let c = data.column_by_name(name).unwrap();
            c.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        let (epochs, ids) = (ints("_epoch"), ints("_watermark"));
        let (limits, vs) = (ints("_limit_us"), ints("v"));
        for i in 0..vs.len() {
            rows.push((epochs[i], ids[i], limits[i], vs[i]));
        }
    }
    rows
}

/// A replayed epoch whose record has no limit is judged without one; the run's limit holds after it.
#[tokio::test]
async fn a_replayed_epoch_is_judged_as_its_record_says() {
    let replayed = [(EpochId(1), None)].into();
    let mut s = judged(FutureRowsAction::Ignore, None).with_replayed_policies(replayed);
    for (epoch, max_us, future) in [(1, YEAR_2099, vec![]), (2, 100 * S, vec![(ID, 1)])] {
        feed(&mut s, start(epoch, 100 * S, 0)).await.unwrap();
        feed(&mut s, timed(&[(1, 100 * S), (2, YEAR_2099)]))
            .await
            .unwrap();
        feed(&mut s, barrier(epoch, BarrierKind::Checkpoint))
            .await
            .unwrap();
        let ack = s.take_ack().unwrap();
        assert_eq!(ack.future_rows, future, "epoch {epoch}");
        assert_eq!(ack.event_time[0].1.max_us, max_us, "epoch {epoch}");
    }
}

#[tokio::test]
async fn a_2099_row_is_counted_once_and_stays_out_of_the_event_times() {
    for (action, max_us, count) in [
        (FutureRowsAction::Ignore, 100 * S, 1),
        (FutureRowsAction::Cap, 160 * S, 2),
    ] {
        let mut s = judged(action, None);
        feed(&mut s, start(1, 100 * S, 0)).await.unwrap();
        let out = feed(&mut s, timed(&[(1, 100 * S), (2, YEAR_2099)]))
            .await
            .unwrap();
        assert_eq!(describe(&out), ["data[1, 2]"], "the row stays in the query");
        feed(&mut s, barrier(1, BarrierKind::Checkpoint))
            .await
            .unwrap();
        let ack = s.take_ack().unwrap();
        assert_eq!(ack.future_rows, [(ID, 1)], "{action:?}");
        let (id, stats) = ack.event_time[0];
        assert_eq!((id, stats.max_us, stats.count), (ID, max_us, count));
        assert!(ack.prepared.is_empty(), "no side table, no transaction");
    }
}

#[tokio::test]
async fn the_limit_moves_with_the_epoch_and_the_count_starts_again() {
    let mut s = judged(FutureRowsAction::Ignore, None);
    feed(&mut s, start(1, 100 * S, 0)).await.unwrap();
    feed(&mut s, timed(&[(1, 170 * S)])).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    assert_eq!(s.take_ack().unwrap().future_rows, [(ID, 1)]);

    feed(&mut s, start(2, 110 * S, 0)).await.unwrap();
    feed(&mut s, timed(&[(1, 170 * S)])).await.unwrap();
    feed(&mut s, barrier(2, BarrierKind::EpochOnly))
        .await
        .unwrap();
    let ack = s.take_ack().unwrap();
    assert!(ack.future_rows.is_empty(), "{:?}", ack.future_rows);
    assert_eq!(ack.event_time[0].1.max_us, 170 * S);
}

#[tokio::test]
async fn side_output_stages_the_rows_with_the_epoch() {
    let tables = MemoryTables::new();
    let mut s = judged(FutureRowsAction::SideOutput, Some(side(&tables)));
    feed(&mut s, start(1, 100 * S, 0)).await.unwrap();
    let out = feed(&mut s, timed(&[(1, 100 * S), (2, YEAR_2099)]))
        .await
        .unwrap();
    assert_eq!(describe(&out), ["data[1]"]);
    feed(&mut s, barrier(1, BarrierKind::Checkpoint))
        .await
        .unwrap();
    let ack = s.take_ack().unwrap();
    assert_eq!(ack.future_rows, [(ID, 1)]);
    assert_eq!(ack.event_time[0].1.max_us, 100 * S);
    assert_eq!(ack.prepared.len(), 1);
    assert_eq!(ack.prepared[0].epoch, EpochId(1));
    assert_eq!(side_rows(&tables), [(1, 0, 160 * S, 2)]);
}

#[test]
fn a_guard_in_the_wrong_place_is_refused() {
    let chain = || {
        step(
            vec![dropper(3, 0, &[]), dropper(4, 0, &[])],
            WatermarkFrom::Record,
        )
    };
    let refused = |s: BarrierStep, stage, action, side| {
        s.with_event_time(stage, guard(action), side)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default()
    };
    let tables = MemoryTables::new();
    let text = refused(chain(), 2, FutureRowsAction::Ignore, None);
    assert!(text.contains("a chain of 2"), "{text}");
    let text = refused(chain(), 0, FutureRowsAction::SideOutput, None);
    assert!(text.contains("without a table"), "{text}");
    let text = refused(
        chain(),
        1,
        FutureRowsAction::SideOutput,
        Some(side(&tables)),
    );
    assert!(text.contains("after a stateful stage"), "{text}");
}

/// Hands every batch on as it came, so the stage after it still sees the event time.
struct Passes;

impl StreamStateOp for Passes {
    fn schema(&self) -> arrow_schema::SchemaRef {
        timed_schema()
    }
    fn local_state<'a>(&'a self, _ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async { Ok(Box::new(()) as LocalState) })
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
    fn process(&self, _: u32, batch: &Batch, _: &mut LocalState) -> Result<OperatorOutput> {
        Ok(OperatorOutput::NeedMoreInput(Some(batch.clone())))
    }
    fn emit<'a>(
        &'a self,
        _trigger: &'a EmitTrigger,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async { Ok(EmitStep::Done(None)) })
    }
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

/// Two watermarks of one chain are read on their own stages and both reach the ack.
#[tokio::test]
async fn every_watermark_of_a_chain_is_in_the_ack() {
    let second = EventTimeGuard {
        watermark: WatermarkId(1),
        policy: None,
        ..guard(FutureRowsAction::Ignore)
    };
    let stages = vec![Stage::Stateful(Arc::new(Passes)), dropper(4, i64::MIN, &[])];
    let mut s = step(stages, WatermarkFrom::Record)
        .with_event_time(0, guard(FutureRowsAction::Ignore), None)
        .unwrap()
        .with_event_time(1, second, None)
        .unwrap();
    feed(&mut s, start(1, 100 * S, 0)).await.unwrap();
    feed(&mut s, timed(&[(1, 100 * S), (2, YEAR_2099)]))
        .await
        .unwrap();
    feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    let ack = s.take_ack().unwrap();
    let seen: Vec<_> = (ack.event_time.iter())
        .map(|(id, stats)| (id.0, stats.max_us))
        .collect();
    assert_eq!(seen, [(0, 100 * S), (1, YEAR_2099)]);
    assert_eq!(ack.future_rows, [(ID, 1)]);

    let twice = s.with_event_time(1, second, None).err().unwrap();
    assert!(twice.to_string().contains("two watermarks on stage 1"));
}
