// SPDX-License-Identifier: Apache-2.0
//! A connector written against `krishiv-connector-sdk` read through a session (IE-11d, E-3b):
//! the gate, the schema, the rows of every partition, a projection, a filter and a limit above it.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, Connector, ConnectorError, ConnectorVersion, OpenRequest, Partition,
    PlanContext, ReadContext, ReadTask, ScanPlan, ScanRequest, Table,
};
use krishiv_session::Session;

const KEY: &str = "krishiv.experimental.connectorSdk";

/// `n` rows `id = 0..n` and `twice = 2 id`, in two partitions.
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
        let half = self.0 / 2;
        let parts = vec![
            Partition::new(0_i64.to_le_bytes().to_vec()).with_estimated_rows(half.cast_unsigned()),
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
        let from = i64::from_le_bytes(task.partition.bytes.clone().try_into().unwrap());
        let to = if from == 0 { n / 2 } else { n };
        Box::pin(async move {
            let ids: Vec<i64> = (from..to).collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(
                        ids.iter().map(|i| i * 2).collect::<Vec<_>>(),
                    )),
                ],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            Ok(s)
        })
    }
}

fn session(on: bool) -> Session {
    let s = Session::new().unwrap();
    s.with_connector(Range).unwrap();
    s.conf()
        .set(KEY, if on { "true" } else { "false" })
        .unwrap();
    s
}

fn scalar(s: &Session, sql: &str) -> i64 {
    let df = block_on(s.sql(sql)).unwrap();
    let batches = block_on(df.collect()).unwrap();
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[test]
fn a_registered_connector_reads_every_partition() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "10")
        .load(Vec::<String>::new());
    let batches = block_on(df.collect()).unwrap();
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..c.len()).map(|i| c.value(i)).collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..10).collect::<Vec<_>>());
}

#[test]
fn projection_filter_and_aggregate_run_above_the_scan() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "100")
        .load(Vec::<String>::new());
    block_on(df.create_or_replace_temp_view("r")).unwrap();
    assert_eq!(
        scalar(&s, "SELECT sum(twice) FROM r WHERE id >= 90"),
        2 * (90..100).sum::<i64>()
    );
    assert_eq!(scalar(&s, "SELECT count(*) FROM r"), 100);
    assert_eq!(
        scalar(&s, "SELECT count(*) FROM (SELECT id FROM r LIMIT 7)"),
        7
    );
}

#[test]
fn the_key_gates_the_read() {
    let s = session(false);
    let df = s
        .read()
        .format("range")
        .option("n", "4")
        .load(Vec::<String>::new());
    let err = block_on(df.collect()).unwrap_err();
    assert!(err.to_string().contains("connectorSdk"), "{err}");
}

#[test]
fn a_connector_error_keeps_its_class() {
    let s = session(true);
    let df = s
        .read()
        .format("range")
        .option("n", "many")
        .load(Vec::<String>::new());
    let err = block_on(df.collect()).unwrap_err();
    assert!(
        err.to_string().contains("KRISHIV_CONNECTOR_INVALID_OPTION"),
        "{err}"
    );
}

#[test]
fn a_connector_may_not_shadow_a_builtin_format() {
    struct Parquet;
    impl Connector for Parquet {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed("parquet")
        }
        fn version(&self) -> ConnectorVersion {
            ConnectorVersion { major: 0, minor: 1 }
        }
        fn open<'a>(
            &'a self,
            _req: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("never")) })
        }
    }
    let s = Session::new().unwrap();
    assert!(s.with_connector(Parquet).is_err());
}
