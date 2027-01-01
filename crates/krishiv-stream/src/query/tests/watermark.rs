// SPDX-License-Identifier: Apache-2.0
//! The watermark in the epoch records of a run, and across a restart.

use arrow_array::TimestampMicrosecondArray;
use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_types::stream::WatermarkView;

use super::*;
use crate::lower::tests::watermark;

pub(super) const SECOND_US: i64 = 1_000_000;

/// A query over one event-time column.
pub(super) fn timed() -> Query {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, None);
    let schema = Arc::new(Schema::new(vec![Field::new("t", time, true)]));
    Query {
        source: Arc::new(MemorySource::new(SourceId(0), schema)),
        ..Query::new()
    }
}

impl Query {
    pub(super) fn add_seconds(&self, seconds: &[i64]) {
        let times: TimestampMicrosecondArray =
            seconds.iter().map(|s| Some(s * SECOND_US)).collect();
        let batch = RecordBatch::try_new(self.source.schema(), vec![Arc::new(times)]).unwrap();
        self.source.add(batch).unwrap();
    }

    /// Reads what there is with a watermark `delay_ms` behind.
    pub(super) async fn run_watermark(&self, delay_ms: i64) {
        let mut run = self.run(any_sink(), StreamTrigger::AvailableNow);
        let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&self.source);
        run.lowered = lowered(watermark(0, leaf(), delay_ms), source, vec![0]).unwrap();
        let end = run_query(run, &Checks, &Env::default(), |_| {}).await;
        assert_eq!(end.unwrap(), DriveEnd::Terminated);
    }

    /// The watermark of every epoch record, oldest first.
    pub(super) async fn views(&self) -> Vec<WatermarkView> {
        let log = CheckpointLog::new(self.root.clone(), WriterId::random());
        let mut views = Vec::new();
        for epoch in 0.. {
            let Some(record) = log.record(EpochId(epoch)).await.unwrap() else {
                break;
            };
            views.push(record.unwrap().record.context.watermark);
        }
        views
    }
}

/// A sink that takes rows of any type.
fn any_sink() -> Arc<dyn StreamSink> {
    Arc::new(ForeachBatchSink::new(
        sink_id(),
        Arc::new(|_: u64, _: &[RecordBatch]| Ok(())),
    ))
}

/// The record of an epoch is written before its rows are read, so the last rows' watermark is
/// only in the manifest; the restart starts from it (Spark keeps it in the offset log's next
/// entry). The late-row value is the previous record's eviction value.
#[tokio::test]
async fn a_restart_continues_at_the_watermark_of_the_last_rows() {
    let query = timed();
    query.add_seconds(&[100, 40]);
    query.run_watermark(10_000).await;
    let first = query.views().await;
    assert_eq!(first[0], WatermarkView::both(0));
    assert!(first.iter().all(|v| v.for_eviction_us <= 90 * SECOND_US));

    query.add_seconds(&[50]);
    query.run_watermark(10_000).await;
    let all = query.views().await;
    let next = all[first.len()];
    assert_eq!(next.for_eviction_us, 90 * SECOND_US);
    assert_eq!(
        next.for_late_events_us,
        first[first.len() - 1].for_eviction_us
    );
}
