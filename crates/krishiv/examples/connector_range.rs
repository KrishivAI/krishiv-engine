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
        ConnectorVersion { major: 0, minor: 1 }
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
        // Two partitions: [0, n/2) and [n/2, n). A partition is opaque bytes to the engine.
        let half = self.0 / 2;
        let parts = vec![
            Partition::new(0_i64.to_le_bytes().to_vec()),
            Partition::new(half.to_le_bytes().to_vec()),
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
        let n = self.0;
        Box::pin(async move {
            let bytes: [u8; 8] = task
                .partition
                .bytes
                .clone()
                .try_into()
                .map_err(|_| ConnectorError::io("a range partition is eight bytes"))?;
            let from = i64::from_le_bytes(bytes);
            let to = if from == 0 { n / 2 } else { n };
            let ids: Vec<i64> = (from..to).collect();
            let twice: Vec<i64> = ids.iter().map(|i| i * 2).collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(twice)),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let stream: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(stream)
        })
    }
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
    Ok(())
}
