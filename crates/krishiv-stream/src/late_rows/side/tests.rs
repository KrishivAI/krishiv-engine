// SPDX-License-Identifier: Apache-2.0
//! The side table's writer, and the pairs of sinks a query may start with.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_types::batch::Weights;
use krishiv_types::stream::SinkId;

use super::super::tests::{conf, ints, ts_batch};
use super::*;
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};

fn schema(name: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]))
}

#[tokio::test]
async fn the_writer_stages_the_late_rows_with_their_epoch_operator_and_watermark() {
    let tables = MemoryTables::new();
    let sink = MemorySink::open(
        &tables,
        "t__late",
        SinkId::parse("late").unwrap(),
        OutputMode::Append,
        None,
    )
    .unwrap();
    let mut writer = LateRowsWriter::new(sink.task_writer());
    let late = |operator, times: &[Option<i64>], watermark_us| LateRows {
        operator,
        rows: times.len() as u64,
        batch: Some(ts_batch(times, Weights::Const(1))),
        watermark_us,
    };
    writer
        .write(late(3, &[Some(1), Some(2)], 10), EpochId(4))
        .await
        .unwrap();
    // Rows that were only counted, and an empty batch, write nothing.
    let counted = LateRows {
        batch: None,
        ..late(3, &[Some(1)], 10)
    };
    writer.write(counted, EpochId(4)).await.unwrap();
    writer.write(late(3, &[], 10), EpochId(4)).await.unwrap();
    writer
        .write(late(5, &[Some(7)], 20), EpochId(5))
        .await
        .unwrap();
    assert!(
        tables.rows("t__late").is_empty(),
        "nothing before the barrier"
    );
    let txn = writer.prepare(EpochId(5)).await.unwrap();
    assert_eq!(
        (txn.epoch, txn.sink_id),
        (EpochId(5), SinkId::parse("late").unwrap())
    );
    let rows: Vec<(Vec<i64>, Vec<i64>, Vec<i64>)> = tables
        .rows("t__late")
        .into_iter()
        .map(|data| {
            let b = Batch::with_weights(data, Weights::Const(1)).unwrap();
            (
                ints(&b, "_epoch"),
                ints(&b, "_operator"),
                ints(&b, "_watermark_us"),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (vec![4, 4], vec![3, 3], vec![10, 10]),
            (vec![5], vec![5], vec![20]),
        ]
    );
}

#[test]
fn a_query_keeps_late_rows_only_when_both_tables_commit_together() {
    use Delivery::{AtLeastOnceBatch, ExactlyOnce, Idempotent};
    use LateRowsPolicy::{Drop, SideOutput};
    use QuerySurface::{Pipeline, SparkApi};
    let one = vec![schema("a"), schema("a")];
    let two = vec![schema("a"), schema("b")];
    let cases = [
        // (main, side, inputs, what stops it)
        (ExactlyOnce, Some(ExactlyOnce), &one, None),
        (
            AtLeastOnceBatch,
            Some(ExactlyOnce),
            &one,
            Some("the sink of db.t is not exactly-once"),
        ),
        (
            Idempotent,
            Some(ExactlyOnce),
            &one,
            Some("the sink of db.t is not exactly-once"),
        ),
        (
            ExactlyOnce,
            Some(Idempotent),
            &one,
            Some("db.t__late has no exactly-once sink"),
        ),
        (
            ExactlyOnce,
            None,
            &one,
            Some("db.t__late has no exactly-once sink"),
        ),
        (
            ExactlyOnce,
            Some(ExactlyOnce),
            &two,
            Some("read different columns"),
        ),
    ];
    for (main, side, inputs, refused) in cases {
        let resolve =
            |value, surface| resolve_side_output(&conf(value), surface, "db.t", main, side, inputs);
        let what = format!("{main:?} {side:?} {refused:?}");
        // `auto` keeps a pipeline's late rows where it can, and only counts them elsewhere.
        let auto = if refused.is_some() { Drop } else { SideOutput };
        assert_eq!(resolve(None, Pipeline).unwrap(), auto, "{what}");
        assert_eq!(resolve(Some("auto"), Pipeline).unwrap(), auto, "{what}");
        assert_eq!(resolve(None, SparkApi).unwrap(), Drop, "{what}");
        assert_eq!(resolve(Some("drop"), Pipeline).unwrap(), Drop, "{what}");
        // Asked for by name, it is kept or the query does not start.
        match (resolve(Some("Side_Output"), SparkApi), refused) {
            (Ok(policy), None) => assert_eq!(policy, SideOutput),
            (Err(e), Some(reason)) => {
                assert_eq!(e.error_class(), ErrorClass::KrishivInvalidConfigValue);
                let text = e.to_string();
                assert!(
                    text.contains(reason) && text.contains("krishiv.stream.lateRows"),
                    "{text}"
                );
            }
            (got, _) => panic!("{what}: {got:?}"),
        }
    }
}
