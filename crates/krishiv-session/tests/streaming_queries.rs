// SPDX-License-Identifier: Apache-2.0
//! Streaming queries started through `writeStream` (feature `streaming`, DS-2b), from the source to
//! the rows a batch query then reads.
#![cfg(test)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    BoxFuture, Connector, ConnectorError, ConnectorVersion, OpenRequest, ReadLimit, ReadUnit,
    SourceOffset, SplitEvent, SplitId, SplitReader, StreamContext, StreamSource, Table,
};
use krishiv_session::{DataFrame, EngineRuntime, ForeachWriter, Session};

/// Five rows an epoch: `value` 0, 1, 2 and so on, one timestamp for each epoch.
fn ticks(s: &Session) -> DataFrame {
    s.read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "5")
        .load()
        .unwrap()
}

/// The table `name` once it has at least `rows` rows.
async fn filled(s: &Session, name: &str, rows: u64) -> Result<(), KrishivError> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while s
        .sql(&format!("SELECT * FROM {name}"))
        .await?
        .count()
        .await?
        < rows
    {
        assert!(std::time::Instant::now() < deadline, "no {rows} rows");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

#[test]
fn a_memory_query_filters_projects_and_can_be_read_while_it_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let query = ticks(&s)
            .select_expr(["value", "value * 10 AS ten"])?
            .filter_expr("value % 2 = 0")?
            .write_stream()
            .format("memory")
            .query_name("evens")
            .start()
            .await?;
        assert_eq!(query.name(), Some("evens"));
        assert_eq!(s.streams().active().len(), 1);
        filled(&s, "evens", 6).await?;
        query.stop().await?;
        assert!(!query.is_active());
        assert!(query.exception().is_none());
        // Every even value once and in no gap: nothing is lost or written twice.
        let wrong = s
            .sql(
                "SELECT count(*) = count(DISTINCT value) AND max(value) = 2 * (count(*) - 1) \
                  AND min(value) = 0 AND bool_and(ten = value * 10) AS good FROM evens",
            )
            .await?
            .filter_expr("NOT good")?
            .count()
            .await?;
        assert_eq!(wrong, 0);
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

#[test]
fn a_query_without_filter_or_projection_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().format("memory");
        let query = writer.query_name("all_ticks").start().await?;
        filled(&s, "all_ticks", 5).await?;
        query.stop().await
    })
    .unwrap();
}

#[test]
fn a_filter_that_is_always_false_runs_as_a_stream_without_rows() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).filter_expr("false")?.write_stream();
        let query = writer
            .format("memory")
            .query_name("no_rows")
            .start()
            .await?;
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while query.last_progress().is_none_or(|p| p.batch_id < 2) {
            assert!(query.is_active(), "{:?}", query.exception());
            assert!(std::time::Instant::now() < deadline, "no third epoch");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(s.sql("SELECT * FROM no_rows").await?.count().await?, 0);
        query.stop().await
    })
    .unwrap();
}

#[test]
fn two_queries_of_a_session_run_at_once_and_stop_alone() {
    let s = Session::new().unwrap();
    block_on(async {
        let start = |name: &str| {
            let writer = ticks(&s).write_stream().format("memory");
            writer.query_name(name).start()
        };
        let (first, second) = (start("one").await?, start("two").await?);
        assert_eq!(s.streams().active().len(), 2);
        filled(&s, "one", 5).await?;
        filled(&s, "two", 5).await?;
        first.stop().await?;
        assert!(second.is_active());
        // The other query still writes.
        let rows = s.sql("SELECT * FROM two").await?.count().await?;
        filled(&s, "two", rows + 5).await?;
        second.stop().await
    })
    .unwrap();
}

#[test]
fn a_name_in_use_is_refused_and_the_first_query_goes_on() {
    let s = Session::new().unwrap();
    block_on(async {
        let start = || {
            let writer = ticks(&s).write_stream().format("memory");
            writer.query_name("twice").start()
        };
        let first = start().await?;
        let e = start().await.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_STREAM_QUERY_NAME_ACTIVE");
        assert!(first.is_active());
        filled(&s, "twice", 5).await?;
        first.stop().await
    })
    .unwrap();
}

#[test]
fn a_checkpoint_location_is_refused_and_starts_nothing() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().format("noop");
        let started = writer
            .option("checkpointLocation", "/nonexistent/c")
            .start();
        let e = started.await.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(s.streams().active().is_empty());
    });
}

#[test]
fn foreach_batch_gets_each_batch_once_as_a_frame_of_the_session() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    block_on(async {
        let query = ticks(&s)
            .write_stream()
            .foreach_batch(move |batch, id| {
                // A batch query on the engine's executor, from inside the function.
                let rows = block_on(batch.filter_expr("value % 5 = 0")?.count())?;
                let _ = tell.send((id, rows, block_on(batch.count())?));
                Ok(())
            })
            .start()
            .await?;
        for id in 0..3 {
            let got = told.recv_timeout(Duration::from_secs(60)).unwrap();
            assert_eq!(got, (id, 1, 5));
        }
        query.stop().await
    })
    .unwrap();
}

#[test]
fn an_error_of_the_batch_function_ends_the_query() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().foreach_batch(|batch, _| {
            batch.filter_expr("no_such_column = 1").map(drop)?;
            block_on(batch.select_expr(["no_such_column"])?.collect()).map(drop)
        });
        let query = writer.start().await?;
        let e = query.await_termination().await.unwrap_err();
        assert_eq!(e.error_class().name(), "STREAM_FAILED");
        assert!(e.to_string().contains("no_such_column"), "{e}");
        assert!(!query.is_active());
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

#[test]
fn a_foreach_batch_query_does_not_keep_its_session() {
    let s = Session::new().unwrap();
    let query = block_on(
        ticks(&s)
            .write_stream()
            .foreach_batch(|_, _| Ok(()))
            .start(),
    )
    .unwrap();
    assert!(query.is_active());
    drop(s);
    assert!(!query.is_active());
}

struct Rows(std::sync::mpsc::Sender<u64>);

impl ForeachWriter for Rows {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &arrow_array::RecordBatch, row: usize) -> Result<(), String> {
        self.0.send(row as u64).map_err(|e| e.to_string())
    }

    fn close(&mut self, _error: Option<&str>) {}
}

#[test]
fn foreach_gets_every_row() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    block_on(async {
        let writer = ticks(&s).write_stream();
        let query = writer.foreach(move || Rows(tell.clone())).start().await?;
        for row in 0..5 {
            assert_eq!(told.recv_timeout(Duration::from_secs(60)).unwrap(), row);
        }
        query.stop().await
    })
    .unwrap();
}

#[test]
fn a_rate_query_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let ticks = s.read_stream().format("rate").option("rowsPerSecond", "50");
        let writer = ticks.load()?.write_stream().format("memory");
        let query = writer.query_name("rated").start().await?;
        filled(&s, "rated", 5).await?;
        query.stop().await
    })
    .unwrap();
}

/// A socket stream of `port` on this machine.
fn lines(s: &Session, port: u16) -> DataFrame {
    s.read_stream()
        .format("socket")
        .option("host", "127.0.0.1")
        .option("port", &port.to_string())
        .load()
        .unwrap()
}

#[test]
fn a_socket_query_reads_the_lines_of_a_server() {
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = server.local_addr().unwrap().port();
    // The connection stays open until the test ends: a closed one is the end of the source.
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let served = std::thread::spawn(move || {
        let (mut client, _) = server.accept().unwrap();
        std::io::Write::write_all(&mut client, b"a\nb\nc\n").unwrap();
        let _ = wait.recv();
    });
    let s = Session::new().unwrap();
    block_on(async {
        let writer = lines(&s, port).write_stream().format("memory");
        let query = writer.query_name("heard").start().await?;
        filled(&s, "heard", 3).await?;
        let abc = "SELECT * FROM heard WHERE value IN ('a', 'b', 'c')";
        assert_eq!(s.sql(abc).await?.count().await?, 3);
        query.stop().await
    })
    .unwrap();
    drop(done);
    served.join().unwrap();
}

#[test]
fn a_socket_query_is_refused_where_an_egress_policy_is_enforced() {
    let runtime = EngineRuntime::builder()
        .config("krishiv.io.egress.privateAddresses", "deny")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    let writer = lines(&s, 1).write_stream().format("noop");
    let refused = block_on(writer.start()).unwrap_err();
    assert_eq!(refused.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        refused.to_string().contains("krishiv.io.egress"),
        "{refused}"
    );
    assert!(s.streams().active().is_empty());
}

#[test]
fn a_socket_stream_checks_its_options_and_schema_at_load() {
    let s = Session::new().unwrap();
    let class = |reader: krishiv_session::DataStreamReader| {
        reader.load().unwrap_err().error_class().name().to_owned()
    };
    let socket = || s.read_stream().format("socket");
    assert_eq!(class(socket()), "_LEGACY_ERROR_TEMP_1295");
    let hosted = || socket().option("host", "localhost");
    assert_eq!(class(hosted()), "_LEGACY_ERROR_TEMP_1296");
    let full = || hosted().option("port", "9999");
    let bad = full().option("includeTimestamp", "maybe");
    assert_eq!(class(bad), "_LEGACY_ERROR_TEMP_1297");
    // The schema is refused before the options are looked at.
    let schema = socket().schema_ddl("a INT").unwrap();
    assert_eq!(class(schema), "_LEGACY_ERROR_TEMP_2242");
    let stamped = full().option("includeTimestamp", "true").load().unwrap();
    let schema = block_on(stamped.schema()).unwrap();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, ["value", "timestamp"]);
}

/// An outside connector that streams `id = 0, 1, 2` from one split.
#[derive(Debug)]
struct Three;

#[derive(Debug)]
struct ThreeReader(Option<RecordBatch>, SourceOffset);

fn id_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn at(rows: u8) -> SourceOffset {
    SourceOffset::new(1, &[rows])
}

impl Connector for Three {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("three")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("batch reads")) })
    }
    fn open_stream<'a>(
        &'a self,
        _: &'a OpenRequest,
        _: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>, ConnectorError>> {
        Box::pin(async { Ok(Arc::new(Three) as Arc<dyn StreamSource>) })
    }
}

impl StreamSource for Three {
    fn schema(&self) -> SchemaRef {
        id_schema()
    }
    fn replayable(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, ConnectorError>> {
        Box::pin(async { Ok(vec![SplitId::new("s")]) })
    }
    fn initial_offset(
        &self,
        _: SplitId,
        _: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, ConnectorError>> {
        Box::pin(async { Ok(at(0)) })
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>> {
        Box::pin(async { Ok(start.keys().map(|s| (s.clone(), at(3))).collect()) })
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        _: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, ConnectorError>> {
        Box::pin(async move { Ok(vec![ReadUnit::new(split, 0, 1, &from.bytes)]) })
    }
    fn reader(
        &self,
        unit: ReadUnit,
    ) -> BoxFuture<'_, Result<Box<dyn SplitReader>, ConnectorError>> {
        Box::pin(async move {
            let from = i64::from(unit.descriptor.first().copied().unwrap_or(0));
            let ids = Int64Array::from_iter_values(from..3);
            let rows = RecordBatch::try_new(id_schema(), vec![Arc::new(ids)])
                .map_err(|e| ConnectorError::unsupported(&e.to_string()))?;
            let rows = (rows.num_rows() > 0).then_some(rows);
            Ok(Box::new(ThreeReader(rows, at(3))) as Box<dyn SplitReader>)
        })
    }
    fn combine_positions(
        &self,
        _: &SplitId,
        positions: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, ConnectorError> {
        Ok(positions.last().map_or_else(|| at(0), |(_, p)| p.clone()))
    }
    fn committed<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn committed_is_destructive(&self) -> bool {
        false
    }
}

impl SplitReader for ThreeReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent, ConnectorError>> {
        let event = self.0.take().map_or(SplitEvent::End, SplitEvent::Data);
        Box::pin(async { Ok(event) })
    }
    fn position(&self) -> SourceOffset {
        self.1.clone()
    }
}

#[test]
fn an_sdk_connector_is_a_stream_source_behind_the_sdk_key() {
    let s = Session::new().unwrap();
    s.with_connector(Three).unwrap();
    block_on(async {
        let off = s.read_stream().format("three").load().unwrap_err();
        assert!(off.to_string().contains("connectorSdk"), "{off}");
        s.conf().set("krishiv.experimental.connectorSdk", "true")?;
        let query = s
            .read_stream()
            .format("three")
            .load()?
            .write_stream()
            .format("memory")
            .query_name("three")
            .start()
            .await?;
        filled(&s, "three", 3).await?;
        query.stop().await
    })
    .unwrap();
}
