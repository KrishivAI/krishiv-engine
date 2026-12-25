// SPDX-License-Identifier: Apache-2.0
//! Bad records: counted once per epoch, and the kept ones staged for the dead-letter table in the
//! epoch that read them.

use arrow_array::BinaryViewArray;
use krishiv_common::error::InternalError;
use krishiv_types::bad_record::{BadRecord, BadRecords};
use krishiv_types::stream::SinkId;

use super::late::dropper;
use super::*;
use crate::bad_records::{BadRecordsWriter, check_bad_records};
use crate::sink::Delivery;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};

/// What a decoder does with a record it cannot parse: counts it, and keeps it when asked to.
pub(super) fn read_bad(bad: &BadRecords, raw: &str) {
    bad.count(1);
    if bad.keeps() {
        let error = KrishivError::from(InternalError {
            message: "not a number".to_owned(),
        });
        bad.push(BadRecord::new(raw, &error)).unwrap();
    }
}

fn side(tables: &Arc<MemoryTables>) -> BadRecordsWriter {
    let id = SinkId::parse("bad").unwrap();
    let sink = MemorySink::open(tables, "t__bad", id, OutputMode::Append, None).unwrap();
    BadRecordsWriter::new(sink.task_writer())
}

/// The dead-letter table's rows as `(epoch, record)`.
fn side_rows(tables: &MemoryTables) -> Vec<(i64, String)> {
    let mut rows = Vec::new();
    for data in tables.rows("t__bad") {
        let epochs = data.column_by_name("_epoch").unwrap();
        let epochs = epochs.as_any().downcast_ref::<Int64Array>().unwrap();
        let raw = data.column_by_name("_record").unwrap();
        let raw = raw.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for i in 0..data.num_rows() {
            let text = String::from_utf8(raw.value(i).to_vec()).unwrap();
            rows.push((epochs.value(i), text));
        }
    }
    rows
}

/// A step over one stateful stage that keeps every row.
fn reading(bad: &Arc<BadRecords>, side: Option<BadRecordsWriter>) -> BarrierStep {
    step(vec![dropper(3, i64::MIN, &[])], WatermarkFrom::Record)
        .with_bad_records(Arc::clone(bad), side)
}

#[tokio::test]
async fn skipped_records_are_counted_per_epoch_and_need_no_table() {
    let bad = Arc::new(BadRecords::counting_only());
    let mut s = reading(&bad, None);
    for (epoch, before, after) in [(1, 2, 1), (2, 0, 0), (3, 0, 1)] {
        feed(&mut s, start(epoch, 0, 0)).await.unwrap();
        (0..before).for_each(|_| read_bad(&bad, "x"));
        let out = feed(&mut s, StreamFrame::Data(one(7))).await.unwrap();
        assert_eq!(describe(&out), ["data[7]"]);
        // Read after the epoch's last batch: found at the barrier.
        (0..after).for_each(|_| read_bad(&bad, "y"));
        feed(&mut s, barrier(epoch, BarrierKind::Checkpoint))
            .await
            .unwrap();
        let ack = s.take_ack().unwrap();
        assert_eq!(ack.bad_records, before + after, "epoch {epoch}");
        assert!(ack.prepared.is_empty(), "no table, no transaction");
    }
}

#[tokio::test]
async fn the_dead_letter_table_holds_the_counted_records_and_commits_at_checkpoints_only() {
    let tables = MemoryTables::new();
    let bad = Arc::new(BadRecords::default());
    let mut s = reading(&bad, Some(side(&tables)));
    let mut counted = 0;
    for (epoch, first, last, kind, prepared) in [
        (1, Some("a"), Some("b"), BarrierKind::EpochOnly, 0),
        (2, None, Some("c"), BarrierKind::Checkpoint, 1),
        // An epoch without bad records still has a transaction, as the main sink does.
        (3, None, None, BarrierKind::Checkpoint, 1),
    ] {
        feed(&mut s, start(epoch, 0, 0)).await.unwrap();
        first.into_iter().for_each(|r| read_bad(&bad, r));
        feed(&mut s, StreamFrame::Data(one(7))).await.unwrap();
        last.into_iter().for_each(|r| read_bad(&bad, r));
        feed(&mut s, barrier(epoch, kind)).await.unwrap();
        let ack = s.take_ack().unwrap();
        assert_eq!(ack.prepared.len(), prepared, "epoch {epoch}");
        assert!(ack.prepared.iter().all(|t| t.epoch == EpochId(epoch)));
        counted += ack.bad_records;
    }
    let rows = side_rows(&tables);
    let expected = [(1, "a"), (1, "b"), (2, "c")].map(|(e, r)| (e, r.to_owned()));
    assert_eq!(rows, expected);
    assert_eq!(counted, rows.len() as u64);
}

#[test]
fn the_dead_letter_table_needs_two_exactly_once_sinks() {
    let exact = Delivery::ExactlyOnce;
    check_bad_records("t", exact, Some(exact)).unwrap();
    for (main, side) in [
        (exact, None),
        (exact, Some(Delivery::AtLeastOnceBatch)),
        (Delivery::AtLeastOnceBatch, Some(exact)),
        (Delivery::Idempotent, Some(exact)),
    ] {
        let e = check_bad_records("t", main, side).unwrap_err();
        let name = e.error_class().name();
        assert_eq!(name, "KRISHIV_INVALID_FORMAT_OPTION_VALUE", "{main:?}");
        let text = e.to_string();
        assert!(
            text.contains("onBadRecord") && text.contains("t__bad"),
            "{text}"
        );
    }
}
