// SPDX-License-Identifier: Apache-2.0
//! Two tasks and a real loopback connection between them.

use arrow_array::{Int64Array, cast::AsArray as _, types::Int64Type};
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_shuffle::stream_flight::StreamExchangeService;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Endpoint, Server};

use super::*;

const EXCHANGE: ExchangeId = ExchangeId(7);
const SCOPE: PipeScope = PipeScope {
    query: 1,
    generation: 0,
};
const LIMITS: PipeLimits = PipeLimits {
    pair: 64 << 10,
    connect: Duration::from_secs(5),
};
const SOON: Duration = Duration::from_secs(20);

/// Any use of the blocking exchange is a mistake here.
#[derive(Debug)]
struct NoExchange;

impl Exchange for NoExchange {
    fn writer(&self, _: MapOutputId, _: u32, _: SchemaRef) -> Result<Box<dyn ExchangeWriter>> {
        Err(internal("a blocking write".to_owned()))
    }

    fn reader(&self, _: ExchangeId, _: u32, _: u32, _: u32) -> Result<Box<dyn ExchangeReader>> {
        Err(internal("a blocking read".to_owned()))
    }
}

struct Host {
    inputs: StreamInputs,
    channel: Channel,
    memory: Arc<dyn MemoryPool>,
}

impl Host {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let inputs = StreamInputs::new();
        let service = FlightServiceServer::new(StreamExchangeService::new(inputs.clone()));
        tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        let root = TreePool::new(&MemoryConfig {
            limit: Some(64 << 20),
            ..Default::default()
        });
        Self {
            inputs,
            channel: Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect_lazy(),
            memory: root.child("q", None),
        }
    }

    fn task(
        &self,
        limits: PipeLimits,
        output: Option<PipeOutput>,
        inputs: &[PipeInput],
    ) -> PipeExchange {
        PipeExchange::new(
            Arc::new(NoExchange),
            SCOPE,
            limits,
            Handle::current(),
            Arc::clone(&self.memory),
            &self.inputs,
            output,
            inputs,
        )
        .unwrap()
    }

    /// The task of `reduce`, reading `maps` producers.
    fn consumer(&self, maps: u32, reduce: u32) -> PipeExchange {
        let input = PipeInput {
            exchange: EXCHANGE,
            maps,
            reduce,
            schema: schema(),
        };
        self.task(LIMITS, None, &[input])
    }

    fn writer(&self, limits: PipeLimits, map: u32, reduces: u32) -> Box<dyn ExchangeWriter> {
        let output = PipeOutput {
            exchange: EXCHANGE,
            targets: vec![self.channel.clone(); reduces as usize],
        };
        let id = MapOutputId {
            exchange: EXCHANGE,
            stage_attempt: 0,
            map,
            attempt: 0,
        };
        self.task(limits, Some(output), &[])
            .writer(id, reduces, schema())
            .unwrap()
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
}

fn rows(range: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from_iter_values(range))],
    )
    .unwrap()
}

/// Every value the task reads, sorted; opens a reader per map partition as the operator does.
async fn read_all(task: &PipeExchange, maps: u32, reduce: u32) -> Result<Vec<i64>> {
    let mut values = Vec::new();
    for map in 0..maps {
        let mut reader = task.reader(EXCHANGE, 0, map, reduce)?;
        while let ExchangeFrame::Data(batch) = reader.next().await? {
            values.extend(batch.column(0).as_primitive::<Int64Type>().values());
        }
    }
    values.sort_unstable();
    Ok(values)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_row_arrives_once() {
    let host = Host::start().await;
    let consumers = [host.consumer(3, 0), host.consumer(3, 1)];
    let writes = async {
        for map in 0..3 {
            let mut writer = host.writer(LIMITS, map, 2);
            let base = i64::from(map) * 1000;
            writer.write(0, &rows(base..base + 500)).unwrap();
            writer.write(1, &rows(base + 500..base + 1000)).unwrap();
            writer.finish().await.unwrap();
        }
    };
    let (a, b) = (read_all(&consumers[0], 3, 0), read_all(&consumers[1], 3, 1));
    let ((), a, b) = timeout(SOON, async { tokio::join!(writes, a, b) })
        .await
        .unwrap();
    let mut all = [a.unwrap(), b.unwrap()].concat();
    all.sort_unstable();
    assert_eq!(all, (0..3000).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_producer_waits_for_its_receiver() {
    let host = Host::start().await;
    let mut writer = host.writer(LIMITS, 0, 1);
    writer.write(0, &rows(0..10)).unwrap();
    let finish = tokio::spawn(writer.finish());
    tokio::time::sleep(CONNECT_PAUSE * 5).await;
    assert!(!finish.is_finished());
    let consumer = host.consumer(1, 0);
    let read = timeout(SOON, read_all(&consumer, 1, 0)).await.unwrap();
    assert_eq!(read.unwrap(), (0..10).collect::<Vec<_>>());
    finish.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receiver_that_never_comes_is_an_error() {
    let host = Host::start().await;
    let limits = PipeLimits {
        connect: Duration::from_millis(100),
        ..LIMITS
    };
    let writer = host.writer(limits, 0, 1);
    let error = timeout(SOON, writer.finish()).await.unwrap().unwrap_err();
    assert!(no_such_input(&error), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_writer_waits_for_its_reader() {
    let host = Host::start().await;
    let consumer = host.consumer(1, 0);
    let mut writer = host.writer(LIMITS, 0, 1);
    let mut sent = 0;
    // Nobody reads, so the credit and then the queue run out.
    let full = timeout(SOON, async {
        loop {
            if let WriterStatus::Full(room) = writer.status()
                && timeout(Duration::from_millis(200), room).await.is_err()
            {
                break;
            }
            writer.write(0, &rows(sent..sent + 1000)).unwrap();
            sent += 1000;
        }
    });
    full.await.unwrap();
    // Two pairs' worth of rows is more than both ends may hold.
    assert!(sent * 8 <= 2 * (64 << 10), "{sent} rows sent unread");
    let WriterStatus::Full(room) = writer.status() else {
        panic!("still full");
    };
    let (read, ()) = timeout(SOON, async {
        tokio::join!(read_all(&consumer, 1, 0), async {
            room.await;
            writer.finish().await.unwrap();
        })
    })
    .await
    .unwrap();
    assert_eq!(read.unwrap(), (0..sent).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_stops_early_closes_its_writer() {
    let host = Host::start().await;
    let consumer = host.consumer(1, 0);
    let mut writer = host.writer(LIMITS, 0, 1);
    writer.write(0, &rows(0..10)).unwrap();
    let mut reader = consumer.reader(EXCHANGE, 0, 0, 0).unwrap();
    let first = timeout(SOON, reader.next()).await.unwrap().unwrap();
    assert!(matches!(first, ExchangeFrame::Data(_)));
    drop((reader, consumer));
    timeout(SOON, async {
        while !matches!(writer.status(), WriterStatus::Closed) {
            writer.write(0, &rows(0..10)).unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        writer.write(0, &rows(0..10)).unwrap();
        writer.finish().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_gone_before_its_producer_connects_is_no_error() {
    let host = Host::start().await;
    drop(host.consumer(1, 0));
    let mut writer = host.writer(LIMITS, 0, 1);
    writer.write(0, &rows(0..10)).unwrap();
    timeout(SOON, writer.finish()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_writer_fails_its_reader() {
    let host = Host::start().await;
    let consumer = host.consumer(1, 0);
    let mut writer = host.writer(LIMITS, 0, 1);
    writer.write(0, &rows(0..10)).unwrap();
    let mut reader = consumer.reader(EXCHANGE, 0, 0, 0).unwrap();
    timeout(SOON, reader.next()).await.unwrap().unwrap();
    drop(writer);
    assert!(timeout(SOON, reader.next()).await.unwrap().is_err());
}
