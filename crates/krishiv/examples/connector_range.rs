// SPDX-License-Identifier: Apache-2.0
//! The reference connector: `range` serves `id = 0..n` and `twice = 2 * id` in two partitions.
//!
//! Run it with `cargo run -p krishiv --example connector_range`. It is the example the
//! connector SDK page (`docs/connectors/sdk.md`) walks through.
#![expect(clippy::print_stdout, reason = "an example prints its result")]

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv::Session;
use krishiv::connector::{
    BoxFuture, BoxStream, Connector, ConnectorError, ConnectorVersion, OpenRequest, Partition,
    PlanContext, ReadContext, ReadTask, ScanPlan, ScanRequest, Table,
};

struct Range;

#[derive(Debug)]
struct RangeTable(i64);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("twice", DataType::Int64, false),
    ]))
}

impl Connector for Range {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("range")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async move {
            let n = req
                .options
                .require("n")?
                .parse::<i64>()
                .map_err(|e| ConnectorError::invalid_option("n", e.to_string()))?;
            Ok(Arc::new(RangeTable(n)) as Arc<dyn Table>)
        })
    }
}

impl Table for RangeTable {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn plan_scan<'a>(
        &'a self,
        _req: &'a ScanRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        // Two partitions: [0, n/2) and [n/2, n). A partition is opaque bytes to the engine; each
        // carries both of its bounds (with n = 1 both partitions start at 0).
        let half = self.0 / 2;
        let parts = vec![
            Partition::new(bounds(0, half)),
            Partition::new(bounds(half, self.0)),
        ];
        Box::pin(async move { Ok(ScanPlan::new(parts, true)) })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    > {
        let bytes = task.partition.bytes.clone();
        Box::pin(async move {
            let (from, to) = from_bounds(&bytes)?;
            // One batch per BATCH_ROWS ids, built as the stream is read: memory stays bounded
            // however large `n` is.
            let batches = (from..to).step_by(BATCH_ROWS).map(move |start| {
                let end = (start + BATCH_ROWS as i64).min(to);
                let ids: Vec<i64> = (start..end).collect();
                let twice: Vec<i64> = ids.iter().map(|i| i * 2).collect();
                RecordBatch::try_new(
                    schema(),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(Int64Array::from(twice)),
                    ],
                )
                .map_err(|e| ConnectorError::io(e.to_string()))
            });
            let stream: BoxStream<'static, _> = Box::pin(futures::stream::iter(batches));
            Ok(stream)
        })
    }
}

/// Rows in one batch of a range partition.
const BATCH_ROWS: usize = 8192;

/// A partition's bytes: its first id and its end, little-endian.
fn bounds(from: i64, to: i64) -> Vec<u8> {
    [from.to_le_bytes(), to.to_le_bytes()].concat()
}

/// The bounds [`bounds`] wrote.
fn from_bounds(bytes: &[u8]) -> Result<(i64, i64), ConnectorError> {
    let bad = || ConnectorError::io("a range partition is sixteen bytes");
    let (from, to) = bytes.split_at_checked(8).ok_or_else(bad)?;
    Ok((
        i64::from_le_bytes(from.try_into().map_err(|_| bad())?),
        i64::from_le_bytes(to.try_into().map_err(|_| bad())?),
    ))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = Session::new()?;
    session
        .conf()
        .set("krishiv.experimental.connectorSdk", "true")?;
    session.with_connector(Range)?;
    let df = session
        .read()
        .format("range")
        .option("n", "10")
        .load(Vec::<String>::new());
    let rows: usize = futures::executor::block_on(df.collect())?
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    println!("range(10) returned {rows} rows");
    assert_eq!(rows, 10);
    // One row: both partitions start at 0, and only their ends tell them apart.
    let one = session
        .read()
        .format("range")
        .option("n", "1")
        .load(Vec::<String>::new());
    let rows: usize = futures::executor::block_on(one.collect())?
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    println!("range(1) returned {rows} rows");
    assert_eq!(rows, 1);
    Ok(())
}
